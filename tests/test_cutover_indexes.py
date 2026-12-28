# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cut over's own check of the UNIQUE indexes on Aurora DSQL.

A UNIQUE index is a constraint of the source, and neither Validation (it compares rows) nor
the Cut over step said when its build had failed, still ran or never started. Cut over now
reads the catalog in the background when it opens, once per verdict, and names the ones that
are not in place: a warning, never a hold, and never an error for one that is not there.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    ColumnDef,
    IndexDef,
    SourceInventory,
    TableDef,
    TableValidationResult,
)
from dsql_migrator.core.target_introspector import target_unique_indexes
from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.cutover_indexes import CutoverIndexCheck, read_cutover_index_check
from dsql_migrator.ui.validation import ValidationState

from tests.test_cutover_objects_ui import _ack, _screen, _tone_of, _Ui

NOW = datetime(2026, 12, 28, 10, 2, tzinfo=timezone.utc)
A, B = "shop.orders", "shop.users"
UX_A = 'CREATE UNIQUE INDEX ASYNC "ux_code" ON "shop"."orders" ("code")'
UX_B = 'CREATE UNIQUE INDEX ASYNC "ux_email" ON "shop"."users" ("email");'
IX_B = 'CREATE INDEX ASYNC "ix_name" ON "shop"."users" ("name")'


class _Conflict(Exception):
    sqlstate = "40001"


class _Catalog:
    """Aurora DSQL's catalog: ``indexes`` rows (schema, table, index, valid), the index builds
    ``running`` ("schema.index"), and errors raised once each before a statement answers."""

    def __init__(self, indexes=(), running=(), *, errors=(), connect_error=None):
        self.indexes, self.running = list(indexes), list(running)
        self.errors, self.connect_error = list(errors), connect_error
        self.connects = self.closed = 0
        self.executed: list = []

    def __call__(self):
        self.connects += 1
        if self.connect_error is not None:
            raise self.connect_error
        catalog = self

        class _Cursor:
            def execute(self, statement, params=None):
                catalog.executed.append((statement, params))
                if catalog.errors:
                    raise catalog.errors.pop(0)
                self.rows = (
                    [(name,) for name in catalog.running]
                    if "sys.jobs" in statement
                    else [r for r in catalog.indexes if r[0] in params["schemas"]]
                )

            def fetchall(self):
                return self.rows

            def close(self):
                pass

        class _Connection:
            def cursor(self):
                return _Cursor()

            def rollback(self):
                pass

            def close(self):
                catalog.closed += 1

        return _Connection()


def _read(catalog, ddls=None, tables=(A, B)) -> CutoverIndexCheck:
    ddls = {A: [UX_A], B: [UX_B, IX_B]} if ddls is None else ddls
    return read_cutover_index_check(
        lambda: (list(tables), ddls), connection_factory=catalog, now=NOW)


# ---------------------------------------------------------------------------
# 1. The read
# ---------------------------------------------------------------------------


def test_the_catalog_read_tells_valid_building_and_not_valid_apart() -> None:
    long_name = "ü" * 40  # 80 bytes: the catalog stores 31 of them
    catalog = _Catalog(
        [("shop", "orders", "ux_ok", True), ("shop", "orders", "ux_run", False),
         ("shop", "orders", "ux_bad", False), ("shop", "other", "ux_x", False),
         ("shop", long_name[:31], "ux_long", True)],
        running=['shop."ux_run"', "shop.ix_plain", "crm.ux_bad"])
    found = target_unique_indexes([A, f"shop.{long_name}", "bare"], connection_factory=catalog)
    # A table not asked for is left out, and a build of the same name in another schema is
    # not this one's.
    assert found == {
        A: {"ux_ok": "valid", "ux_run": "building", "ux_bad": "not valid"},
        f"shop.{long_name}": {"ux_long": "valid"},
    }
    # The running builds first: read after the indexes, one that finished in between would
    # be neither running nor valid.
    (jobs, _), (indexes, params) = catalog.executed
    assert "sys.jobs" in jobs and "INDEX_BUILD" in jobs
    assert "indisunique AND NOT ix.indisprimary" in indexes and params == {"schemas": ["shop"]}
    assert (catalog.connects, catalog.closed) == (1, 1)


def test_a_conflict_is_read_again_and_another_error_is_raised() -> None:
    catalog = _Catalog([("shop", "orders", "ux", True)], errors=[_Conflict("OC001")])
    assert target_unique_indexes(
        [A], connection_factory=catalog, sleep=lambda _s: None) == {A: {"ux": "valid"}}
    broken = _Catalog(errors=[RuntimeError("permission denied")])
    with pytest.raises(RuntimeError):
        target_unique_indexes([A], connection_factory=broken)
    assert broken.closed == 1
    assert target_unique_indexes(["bare"], connection_factory=broken) == {}
    assert broken.connects == 1  # nothing to read: no connection


def test_the_check_names_what_is_not_in_place_with_its_statements() -> None:
    check = _read(_Catalog([("shop", "users", "ux_email", False)]))
    assert (check.valid, check.building, check.not_valid, check.missing) == (
        0, (), ("shop.users.ux_email",), ("shop.orders.ux_code",))
    assert check.statements == (
        UX_A + ";", 'DROP INDEX "shop"."ux_email";', UX_B)
    # The plain index is no constraint: never named.
    assert check.total == 2 and check.settled


def test_the_check_matches_a_name_as_the_catalog_stores_it() -> None:
    folded = "CREATE UNIQUE INDEX ASYNC UX_Code ON shop.orders (code)"
    unnamed = "CREATE UNIQUE INDEX ASYNC ON shop.orders (code)"
    check = _read(_Catalog([("shop", "orders", "ux_code", True)]), {A: [folded, unnamed]})
    assert (check.valid, check.missing) == (1, ())  # and nothing is claimed of an unnamed one


def test_an_index_no_conversion_holds_is_still_read() -> None:
    # Without the schema inputs a missing one goes unnamed; one that is not valid does not.
    check = _read(_Catalog([("shop", "orders", "by_hand", False)]), {})
    assert check.not_valid == ("shop.orders.by_hand",) and check.missing == ()
    assert check.statements == ('DROP INDEX "shop"."by_hand";',)


def test_a_failed_read_is_a_result_never_an_exception() -> None:
    check = _read(_Catalog(connect_error=RuntimeError("no route\nsecond line")))
    assert check.error == "no route" and check.total == 0 and not check.settled

    def _broken():
        raise KeyError("x")

    assert read_cutover_index_check(_broken, connection_factory=_Catalog()).error


# ---------------------------------------------------------------------------
# 2. The state
# ---------------------------------------------------------------------------


def test_a_read_a_reset_overtook_is_dropped() -> None:
    state = ValidationState()
    state.begin_cutover_index_check("j1")
    state.clear_cutover_outcomes()  # a REPLACE drops the tables' indexes
    assert not state.finish_cutover_index_check(CutoverIndexCheck(NOW), "j1")
    assert state.cutover_index_check is None


def test_a_recheck_of_a_reloaded_table_forgets_the_read(monkeypatch) -> None:
    _render, _runner, state = _screen(monkeypatch)
    state.begin_cutover_index_check("j1")
    assert state.finish_cutover_index_check(CutoverIndexCheck(NOW, valid=1), "j1")
    (item,) = state.result.items
    assert state.merge_recheck_result([TableValidationResult(**item.model_dump())])
    assert state.cutover_index_check is None and state.cutover_index_check_job_id is None


def test_the_inputs_are_the_selected_tables_and_their_applied_statements() -> None:
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore

    def _table(name):
        return TableDef(
            name=name, primary_key=["id"],
            columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                     ColumnDef(name="code", mysql_type="varchar(20)", nullable=False)],
            indexes=[IndexDef(name="ux_code", columns=["code"], unique=True)])

    inventory = SourceInventory(tables=[_table(A), _table(B)])
    evals = EvaluationStore()
    evals.get_or_create("s1")._result = SimpleNamespace(inventory=inventory, assessment=None)
    conversions = SchemaConversionStore()
    conversions.get_or_create("s1")
    session = SessionStore().get_or_create("s1")
    selected = SimpleNamespace(selection=SimpleNamespace(selected_tables=[A]))
    tables, ddls = uic._cutover_index_inputs(
        session, evals, conversions, "s1", migration_state=selected)
    assert tables == [A]
    check = read_cutover_index_check(
        lambda: (tables, ddls), connection_factory=_Catalog(), now=NOW)
    (name,) = check.missing
    assert name.startswith("shop.orders.") and "ux_code" in name
    # Without the schema inputs: the tables alone.
    assert uic._cutover_index_inputs(session, evals, None, "s1") == ([A, B], {})


# ---------------------------------------------------------------------------
# 3. The Cut over screen
# ---------------------------------------------------------------------------


class _Jobs:
    """A job manager double whose jobs run when the test says."""

    def __init__(self):
        self.works: dict = {}
        self.done: set = set()

    def submit(self, work, *, job_id=None, durable=True, **_k):
        assert durable is False  # a read nothing resumes after a restart
        self.works[job_id] = work
        return job_id

    def get_status(self, job_id):
        return SimpleNamespace(status="DONE" if job_id in self.done else "RUNNING")

    def run(self):
        for job_id, work in list(self.works.items()):
            if job_id not in self.done:
                work(None)
                self.done.add(job_id)


def _open(monkeypatch, catalog, *, ddls=(UX_A,), **kw):
    jobs = _Jobs()
    monkeypatch.setattr(uic, "_cutover_index_inputs", lambda *_a, **_k: ([A], {A: ddls}))
    render, runner, state = _screen(monkeypatch, job_manager=jobs, catalog=catalog, **kw)
    return SimpleNamespace(render=render, runner=runner, state=state, jobs=jobs)


_HEADER = "Before you repoint: unique indexes"


def test_opening_cut_over_reads_the_indexes_once_without_a_click(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: Cut over said nothing of a UNIQUE index that is not there.
    catalog = _Catalog([("shop", "orders", "ux_code", False)])
    s = _open(monkeypatch, catalog)
    ui = s.render()
    assert catalog.connects == 0  # the render reads nothing: the job does
    assert "Checking the unique indexes on Aurora DSQL" in ui.texts
    assert [t[0] for t in ui.timers] == [uic._OBJECTS_CHECK_POLL_SECONDS]
    s.render()  # a second render while it reads starts no second one
    assert len(s.jobs.works) == 1
    s.jobs.run()
    ui = s.render()
    assert _HEADER in ui.texts
    assert "1 of 1 unique index is not in place on Aurora DSQL" in ui.texts
    assert any("Not valid: shop.orders.ux_code." in t for t in ui.texts)
    assert 'DROP INDEX "shop"."ux_code";' in ui.texts and UX_A + ";" in ui.texts
    # It never holds the acknowledgement, and it is not read again by itself.
    (finish,) = [b for b in ui.kinds("button") if "cut over to DSQL" in b.text]
    assert not finish.disabled
    assert len(s.jobs.works) == 1 and catalog.connects == 1 and ui.timers == []
    # A new verdict reads again.
    s.state.set_result(s.state.result)
    s.render()
    assert len(s.jobs.works) == 2


def test_indexes_in_place_are_one_passed_line_and_none_is_nothing(monkeypatch) -> None:
    s = _open(monkeypatch, _Catalog([("shop", "orders", "ux_code", True)]))
    s.render()
    s.jobs.run()
    ui = s.render()
    assert "Unique indexes on Aurora DSQL: 1 of 1 valid" in ui.texts
    assert _HEADER not in ui.texts and not ui.buttons("Check again")
    s = _open(monkeypatch, _Catalog(), ddls=[IX_B])
    s.render()
    s.jobs.run()
    assert not [t for t in s.render().texts if "nique indexes" in t]


def test_check_again_reads_again(monkeypatch) -> None:
    catalog = _Catalog()
    s = _open(monkeypatch, catalog)
    s.render()
    s.jobs.run()
    ui = s.render()
    (body,) = [t for t in ui.texts if "Not on Aurora DSQL: shop.orders.ux_code." in t]
    # A missing one may have been dropped on purpose: no error, no order to create it.
    assert "unless you dropped it on purpose" in body
    catalog.indexes = [("shop", "orders", "ux_code", True)]
    (button,) = ui.buttons("Check again")
    button.kwargs["on_click"]()
    s.jobs.run()
    assert "Unique indexes on Aurora DSQL: 1 of 1 valid" in s.render().texts


def test_a_building_index_is_read_again_by_the_screen(monkeypatch) -> None:
    catalog = _Catalog([("shop", "orders", "ux_code", False)], running=["shop.ux_code"])
    s = _open(monkeypatch, catalog)
    s.render()
    s.jobs.run()
    ui = s.render()
    assert "Aurora DSQL is still building 1 of 1 unique index" in ui.texts
    assert not [t for t in ui.texts if t.startswith("DROP INDEX")]
    assert [t[0] for t in ui.timers] == [uic._INDEX_CHECK_REFRESH_SECONDS]
    assert len(s.jobs.works) == 1  # not before a minute
    old = s.state.cutover_index_check
    s.state._cutover_index_check = CutoverIndexCheck(
        old.checked_at - timedelta(seconds=61), building=old.building)
    s.render()
    assert len(s.jobs.works) == 2


def test_no_target_and_no_job_manager_check_nothing(monkeypatch) -> None:
    s = _open(monkeypatch, _Catalog(), target=False)
    assert _HEADER not in s.render().texts and s.jobs.works == {}


@pytest.mark.parametrize("check, clause", [
    (None, "; unique indexes not checked on Aurora DSQL"),
    (CutoverIndexCheck(NOW), ""),
    (CutoverIndexCheck(NOW, error="boom"),
     "; unique indexes not confirmed (Aurora DSQL could not be read at 10:02 UTC)"),
    (CutoverIndexCheck(NOW, valid=3),
     "; unique indexes on Aurora DSQL: 3 of 3 valid (checked 10:02 UTC)"),
    (CutoverIndexCheck(NOW, valid=1, building=("a",), not_valid=("b",), missing=("c", "d")),
     "; unique indexes on Aurora DSQL: 1 of 5 valid, 1 still building, 1 not valid, 2 not "
     "there (checked 10:02 UTC)"),
])
def test_the_acknowledgement_line_says_what_was_in_place(check, clause) -> None:
    assert uic._cutover_index_ack_clause(check) == clause


def test_the_acknowledgement_logs_the_clause(monkeypatch) -> None:
    logged: list = []
    s = _open(monkeypatch, _Catalog(), logged=logged)
    s.render()
    s.jobs.run()
    s.runner()
    assert "unique indexes on Aurora DSQL: 0 of 1 valid, 1 not there (checked " in _ack(logged)


def test_a_failed_read_is_a_warning_line_with_check_again() -> None:
    ui = _Ui()
    uic._render_cutover_indexes_block(
        ui, CutoverIndexCheck(NOW, error="no route"), on_check=lambda: None)
    line = ui.label_el("Could not read the unique indexes on Aurora DSQL (10:02 UTC): no route")
    assert _tone_of(line) == "warning" and ui.buttons("Check again")


def test_the_block_names_a_bounded_number_of_statements() -> None:
    ui = _Ui()
    names = tuple(f"shop.t{i:03d}.ux" for i in range(80))
    uic._render_cutover_indexes_block(ui, CutoverIndexCheck(
        NOW, missing=names, statements=tuple(f"CREATE {n};" for n in names)))
    assert len([t for t in ui.texts if t.startswith("CREATE ")]) == uic._INDEX_STATEMENTS_SHOWN
    assert "(+30 more)" in ui.texts
