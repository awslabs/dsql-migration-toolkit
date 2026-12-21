# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 5 (K6): Validation names the Aurora DSQL triggers on a table whose CHECKSUM
differs.

A trigger enabled while the load or CDC wrote changes the copied rows, so the CHECKSUM of
that table differs while its row counts match. After a run, and after a re-check, ONE
catalog read over exactly the tables whose CHECKSUM differs (none without one) names the
triggers in that table's "Tables needing attention" block, with what to do: for a CDC
migration stop CDC first, reload the table with Drop & reload, re-run Validation, and
re-create the trigger after the load (Full load only) or at cut over, after CDC's final
drain (CDC). The read is kept in memory only, and one that fails names nothing and leaves
the verdict as it is.

Everything here runs the real screen, job and render on doubles: the default read is
driven through the real wiring with ``DsqlConnector`` and ``target_triggers`` replaced.
"""

from __future__ import annotations

import sys
import types
from types import SimpleNamespace

import pytest

from dsql_migrator.core import target_connection, target_introspector
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    TableDef,
    TableValidationResult,
    TargetConnectionConfig,
    TargetInventory,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.secrets import SecretValue
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui.data_migration import DataMigrationStore, MigrationType
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.validation import ValidationStore, build_validation_screen

from tests.test_ui_validation import _ScreenUi, _recheck_closure

ORDERS, ITEMS, USERS = "app.orders", "app.items", "app.users"
_TABLES = (ORDERS, ITEMS, USERS)

_FULL_LOAD_LINE = (
    "Triggers on Aurora DSQL: audit on app.orders and legacy on app.orders (disabled). A "
    "trigger enabled while the load wrote may have changed the copied rows: reload this "
    "table on the Full Load step (Reload specific tables, choosing Drop & reload), re-run "
    "Validation, then re-create the triggers after the load (the reload drops them)."
)
_CDC_LINE = (
    "Trigger on Aurora DSQL: audit on app.orders. A trigger enabled while the load or CDC "
    "wrote may have changed the copied rows: stop CDC first, reload this table on the Full "
    "Load step (Reload specific tables, choosing Drop & reload) and start CDC again, re-run "
    "Validation, then re-create the trigger at cut over, after CDC's final drain (the "
    "reload drops it)."
)


def _trigger(name: str, *, table: str = "orders", enabled: str = "O") -> TargetTrigger:
    return TargetTrigger(
        schema="app", table=table, name=name, enabled=enabled, tgtype=1 | 4,
        definition=f"CREATE TRIGGER {name} AFTER INSERT ON app.{table} FOR EACH ROW "
        "EXECUTE FUNCTION app.f()",
    )


def _checksum_differs(name: str) -> TableValidationResult:
    return TableValidationResult(
        table=name, source_row_count=3, target_row_count=3, row_count_match=True,
        source_checksum="a", target_checksum="b", checksum_match=False, matched=False,
    )


def _count_differs(name: str) -> TableValidationResult:
    return TableValidationResult(
        table=name, source_row_count=3, target_row_count=2, row_count_match=False,
        matched=False,
    )


def _match(name: str) -> TableValidationResult:
    return TableValidationResult(
        table=name, source_row_count=3, target_row_count=3, row_count_match=True,
        source_checksum="a", target_checksum="a", checksum_match=True, matched=True,
    )


class _Validator:
    """Answers each table it is asked for from ``items`` (a test changes them between a
    run and a re-check); ``during`` runs inside the comparison."""

    def __init__(self, items) -> None:
        self.items = {item.table: item for item in items}
        self.during = None

    def validate(self, _source, _target, tables, mode=ValidationMode.ROW_COUNT, **_kw):
        if self.during is not None:
            self.during()
        return ValidationReport.build(mode=mode, items=[self.items[t.name] for t in tables])


def _inventory() -> SourceInventory:
    return SourceInventory(tables=[
        TableDef(name=name, primary_key=["id"],
                 columns=[ColumnDef(name="id", mysql_type="int", nullable=False)])
        for name in _TABLES
    ])


def _screen(monkeypatch, *, items, triggers=None, mtype=MigrationType.FULL_LOAD_ONLY,
            read_error=None, reader=None):
    """The real Validation screen over doubles. Its default trigger read runs through the
    real wiring, with ``DsqlConnector`` and ``target_triggers`` replaced; ``reader`` is
    given as the ``target_trigger_reader`` seam instead."""
    reads: list = []

    class _Connector:
        def __init__(self, config, *, aws_profile=None, **_kw):
            self.config, self.aws_profile = config, aws_profile

        def connect(self):  # the replaced read never connects
            raise AssertionError("no test connects")

    def _target_triggers(names, *, connection_factory):
        reads.append((list(names), connection_factory.__self__))
        if read_error is not None:
            raise read_error
        return {name: tuple(found) for name, found in (triggers or {}).items() if name in names}

    monkeypatch.setattr(target_connection, "DsqlConnector", _Connector)
    monkeypatch.setattr(target_introspector, "target_triggers", _target_triggers)
    ui = _ScreenUi()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)

    store, eval_store, migration_store, validation_store = (
        SessionStore(), EvaluationStore(), DataMigrationStore(), ValidationStore())
    manager = JobManager()
    session = store.get_or_create("k6")
    session.set_source(SourceConnectionConfig(host="db", database="app"), SecretValue("pw"))
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    session.set_aws_profile("migration")
    eval_store.get_or_create("k6").set_result(EvaluationResult(
        inventory=_inventory(), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(), target_conflicts=[]))
    session.set_migration_type(mtype)
    migration_store.get_or_create("k6").set_migration_type(mtype)
    validator = _Validator(items)
    extra = {} if reader is None else {"target_trigger_reader": reader}
    content, runner = build_validation_screen(
        store, "k6", job_manager=manager, eval_store=eval_store,
        migration_store=migration_store, validation_store=validation_store,
        validator_factory=lambda _inputs: validator, sync_sequences=lambda *a, **k: {},
        **extra,
    )
    state = validation_store.get_or_create("k6")
    state.mode = ValidationMode.CHECKSUM

    def run():
        runner()
        assert state.job_id is not None
        assert manager.wait(state.job_id, timeout=5.0) is True

    def recheck(tables):
        _recheck_closure(content)(tables)
        assert manager.wait(state.job_id, timeout=5.0) is True

    def block(table):
        """The texts of ``table``'s block under "Tables needing attention"."""
        ui.texts.clear()
        ui.clicks.clear()
        content(lambda: None)
        buttons = {label for label, _click in ui.clicks}
        texts = [text for text in ui.texts if text not in buttons]
        (title,) = [i for i, t in enumerate(texts) if t.startswith("Tables needing attention")]
        start = texts.index(table, title)
        out = []
        for text in texts[start + 1:]:
            if text in _TABLES or text == "Per-table results":
                break
            out.append(text)
        return out

    return SimpleNamespace(run=run, recheck=recheck, block=block, reads=reads, state=state,
                           validator=validator, session=session, ui=ui)


_CHECKSUM_REASON = "Checksum differs (row counts equal, but data is not)."


# ---------------------------------------------------------------------------
# FAILS WITHOUT THE FIX
# ---------------------------------------------------------------------------


def test_a_checksum_mismatch_names_the_triggers_and_their_state_full_load_only(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _count_differs(ITEMS),
                                    _match(USERS)],
                triggers={ORDERS: [_trigger("audit"), _trigger("legacy", enabled="D")],
                          ITEMS: [_trigger("items_audit", table="items")]})
    s.run()
    assert s.block(ORDERS) == [_CHECKSUM_REASON, _FULL_LOAD_LINE]
    # A count-only mismatch names none, whatever its target holds.
    assert not any("Aurora DSQL" in text for text in s.block(ITEMS))
    assert "at cut over" not in _FULL_LOAD_LINE and "stop CDC" not in _FULL_LOAD_LINE


@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY])
def test_a_cdc_migration_says_stop_cdc_first_and_re_create_at_cut_over(monkeypatch, mtype):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]}, mtype=mtype)
    s.run()
    assert s.block(ORDERS) == [_CHECKSUM_REASON, _CDC_LINE]
    assert "after the load" not in _CDC_LINE


def test_one_read_over_the_checksum_mismatched_tables_through_the_session_target(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _count_differs(ITEMS),
                                    _checksum_differs(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    s.run()
    ((names, connector),) = s.reads
    assert names == [ORDERS, USERS]  # not the count-only mismatch, not a matched table
    assert connector.config is s.session.target_config
    assert connector.aws_profile == "migration"
    # Kept in memory only, in the state, never on the report.
    assert set(s.state.checksum_triggers) == {ORDERS}
    assert not any("Aurora DSQL" in text for text in s.block(USERS))


def test_a_recheck_reads_again_and_one_that_matches_drops_the_line(monkeypatch):
    found = {ORDERS: [_trigger("audit")]}
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _checksum_differs(ITEMS),
                                    _match(USERS)],
                triggers=found)
    s.run()
    assert len(s.reads) == 1
    # The trigger was disabled since: the re-check reads again and the line says so.
    found[ORDERS] = [_trigger("audit", enabled="D")]
    s.recheck([ORDERS])
    assert [names for names, _c in s.reads] == [[ORDERS, ITEMS], [ORDERS]]
    (line,) = [t for t in s.block(ORDERS) if t.startswith("Trigger on Aurora DSQL")]
    assert line.startswith("Trigger on Aurora DSQL: audit on app.orders (disabled). ")
    # A re-check that now matches takes the table out of the block and the line with it;
    # the table it did not re-check keeps its own.
    found[ITEMS] = [_trigger("items_audit", table="items")]
    s.recheck([ITEMS])
    assert set(s.state.checksum_triggers) == {ORDERS, ITEMS}
    s.validator.items[ORDERS] = _match(ORDERS)
    s.recheck([ORDERS])
    assert [names for names, _c in s.reads][-1:] == [[ITEMS]]  # the match reads nothing
    assert ORDERS not in s.state.checksum_triggers
    assert any(t.startswith("Trigger on Aurora DSQL: items_audit") for t in s.block(ITEMS))


def test_the_injected_reader_is_the_seam(monkeypatch):
    seen: list = []

    def _reader(names):
        seen.append(list(names))
        return {ORDERS: (_trigger("audit"),)}

    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                reader=_reader)
    s.run()
    assert seen == [[ORDERS]] and s.reads == []
    assert any(t.startswith("Trigger on Aurora DSQL: audit") for t in s.block(ORDERS))


# ---------------------------------------------------------------------------
# Guards
# ---------------------------------------------------------------------------


def test_a_read_that_fails_names_nothing_and_keeps_the_verdict(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                read_error=RuntimeError("connect failed"))
    s.run()
    assert len(s.reads) == 1
    assert s.block(ORDERS) == [_CHECKSUM_REASON]
    report = s.state.result
    assert report is not None and report.is_match is False
    assert [item.matched for item in report.items] == [False, True, True]


def test_no_checksum_mismatch_makes_no_read(monkeypatch):
    s = _screen(monkeypatch, items=[_count_differs(ORDERS), _match(ITEMS), _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    s.run()
    assert s.reads == []
    assert not any("Aurora DSQL" in text for text in s.block(ORDERS))


def test_a_session_without_a_target_makes_no_read(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    # The target is disconnected while the comparison runs (a run needs one to start).
    s.validator.during = lambda: setattr(s.session, "target_config", None)
    s.run()
    assert s.reads == []
    assert s.state.result is not None and s.state.checksum_triggers == {}


def test_a_re_run_a_replace_or_a_restored_report_names_none_until_read(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    s.run()
    assert set(s.state.checksum_triggers) == {ORDERS}
    s.state.clear_outputs()  # a re-run starts
    assert s.state.checksum_triggers == {}
    s.run()
    s.state.clear_cutover_outcomes()  # a Schema Conversion REPLACE drops the triggers
    assert s.state.checksum_triggers == {}
    s.run()
    s.state.restore(s.state.result, None)  # a saved report: the read is not saved
    assert s.state.checksum_triggers == {}
    assert not any("Aurora DSQL" in text for text in s.block(ORDERS))
