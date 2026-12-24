# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.601 follow-up: a retry's job also names the target's triggers in the activity log.

``_log_full_load_triggers`` (v0.1.596) says "Every run logs it", but only ``run_full_load``
called it. Retry unfinished tables, the per-table Reload, Reload specific tables… and Change
& reload all run ``run_full_load_retry``, which drops the tables it reloads and the views over
them (and their triggers) with no trigger line at all -- seen in a live run of Reload specific
tables with Drop & reload.

The retry now reads them at the point ``run_full_load`` does: after its ledger read and after
the Full load + CDC additions guard (a refused or stopped addition leaves the run, so it is
not named), before the foreign-key and view pre-drops. It names the tables it reads and
writes rows of: not an index-only table (P4a), not an addition the guard took out. The
helper's contract holds: it never refuses the run, a failed read logs nothing, and a run with
no target reads nothing.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    ChunkState,
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    TableDef,
    TargetConnectionConfig,
    Watermark,
)
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod
from dsql_migrator.ui.data_migration._full_load_engine import (
    CDC_GUARD_STOPPED,
    FULL_LOAD_TRIGGERS_ACTION,
    BatchedTableMigrator,
    DataMigrationInputs,
)
from dsql_migrator.ui.trigger_notices import trigger_log_detail

from tests.test_v596_full_load_trigger_notice import _trigger
from tests.test_v601_k1_view_triggers import _view_trigger

A, B, C = "app.a", "app.b", "app.c"
V_A, V_C = "app.v_a", "app.v_c"
_REFUSED = "Not loaded: a fixed reason."


def _tbl(name: str) -> TableDef:
    return TableDef(name=name, columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                    primary_key=["id"])


def _view(view: str, table: str) -> dict:
    return {view: f"CREATE VIEW {view} AS SELECT id FROM {table}"}


def _inputs(**kw) -> DataMigrationInputs:
    return DataMigrationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=None,
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                             region="us-east-1"),
        inventory=SourceInventory(tables=[]),
        aws_profile="migration-profile",
        **kw,
    )


def _watermark() -> Watermark:
    return Watermark(snapshot_timestamp=datetime(2026, 12, 1, tzinfo=timezone.utc),
                     table_row_counts={A: 1, B: 1})


class _Migrator:
    """A fake migrator bound to real inputs. Which views a reload drops is the real
    migrator's rule (``_dependent_view_ddls_for_replace``, over the inputs bound now); the
    run-level pre-drops, the G17 guard and each table's load are recorded in ``order``."""

    _dependent_view_ddls_for_replace = BatchedTableMigrator._dependent_view_ddls_for_replace

    def __init__(self, inputs, *, verdicts=None) -> None:
        self._inputs = inputs
        self.verdicts = dict(verdicts or {})
        self.order: list = []
        self.migrated: list = []

    def bind_run_inputs(self, run_inputs) -> None:
        self._inputs = run_inputs

    def capture_watermark(self, tables=None):  # pragma: no cover - a retry takes none
        raise AssertionError("a retry takes no new watermark")

    def guard_cdc_additions(self, names, *, watermark, replace_tables, heartbeat, cancelled):
        self.order.append("guard")
        return {name: self.verdicts.get(name) for name in names}

    def predrop_blocking_foreign_keys(self) -> None:
        self.order.append("foreign keys")

    def predrop_dependent_views(self) -> None:
        self.order.append("views")

    def recreate_dependent_views(self) -> None:
        self.order.append("views re-created")

    def migrate_table(self, table, *, on_rows=None, should_cancel=None):
        self.order.append(f"migrate {table.name}")
        self.migrated.append(table.name)
        if on_rows is not None:
            on_rows(1, 0)
        return 1


def _retry(monkeypatch, migrator, *, retry=(A,), prior=None, read=(), inputs=None,
           watermark=None, index_only=(), cdc_additions=()):
    """Run the REAL ``run_full_load_retry`` of ``retry`` over ``migrator`` on a real
    JobManager. The engine's trigger read (``target_triggers``) returns ``read`` on the
    relations asked for (or raises ``read``, an exception)."""
    events: list = []
    reads: list = []
    real_log = engine_mod.log_activity

    def _log(category, action, **kw):
        events.append((action, kw))
        return real_log(category, action, **kw)

    def _target_triggers(names, *, connection_factory):
        reads.append((list(names), connection_factory))
        migrator.order.append("trigger read")
        if isinstance(read, Exception):
            raise read
        return {t.qualified_table: (t,) for t in read if t.qualified_table in names}

    monkeypatch.setattr(engine_mod, "log_activity", _log)
    monkeypatch.setattr(engine_mod, "target_triggers", _target_triggers)
    monkeypatch.setattr(engine_mod, "pending_foreign_key_count", lambda *_a, **_k: 0)
    monkeypatch.setattr(engine_mod, "_log_identity_sequence_sync", lambda *_a, **_k: {})
    monkeypatch.setenv("DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM", "1")
    prior = prior if prior is not None else [
        ChunkState(chunk_id=A, status="DONE", rows_loaded=1),
        ChunkState(chunk_id=B, status="DONE", rows_loaded=1),
    ]
    manager = JobManager()
    job_id = manager.submit(lambda handle: engine_mod.run_full_load_retry(
        handle, prior, [_tbl(name) for name in retry], migrator=migrator,
        error_log=ErrorLogStore(), watermark=watermark or _watermark(), inputs=inputs,
        index_only=index_only, cdc_additions=cdc_additions,
        cdc_coverage_open=(lambda: True) if cdc_additions else None,
    ))
    assert manager.wait(job_id, timeout=10.0)
    return SimpleNamespace(
        job=manager.get_status(job_id), error=manager.get_error(job_id), events=events,
        reads=reads, actions=[action for action, _kw in events],
        lines=[kw for action, kw in events if action == FULL_LOAD_TRIGGERS_ACTION],
    )


def _first_table_line(run) -> int:
    return min(i for i, (action, kw) in enumerate(run.events)
               if action == "load table" or kw.get("target") in (A, B, C))


def test_a_drop_and_reload_retry_names_the_table_s_and_its_view_s_triggers_as_dropped(
    monkeypatch,
):
    # FAILS WITHOUT THE FIX: Reload specific tables… with Drop & reload dropped app.a and the
    # view over it, with both their triggers, and the activity log said nothing about them.
    inputs = _inputs(replace_tables=frozenset({A}), dependent_view_ddls=_view(V_A, A))
    migrator = _Migrator(inputs)
    run = _retry(monkeypatch, migrator, read=[_trigger(A), _view_trigger(V_A)],
                 inputs=inputs)
    assert run.job.status == "DONE", run.error
    assert migrator.migrated == [A]
    # One read, of the table and the view its drop takes, over a connector to the target.
    ((names, factory),) = run.reads
    assert names == [A, V_A]
    assert isinstance(factory.__self__, DsqlConnector)
    assert factory.__self__._config == inputs.target_config
    (line,) = run.lines
    assert line["status"] == "warning"
    assert line["detail"] == trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[_trigger(A)],
        dropped_on_views=[_view_trigger(V_A)],
    )
    assert "audit on app.a" in line["detail"] and "v_ii on app.v_a" in line["detail"]
    # After the retry's start line, before any table's.
    at = run.actions.index(FULL_LOAD_TRIGGERS_ACTION)
    assert run.actions.index("retry started") < at < _first_table_line(run)
    # Read before the pre-drops take the view (and its trigger).
    assert migrator.order[:3] == ["trigger read", "foreign keys", "views"]


def test_an_append_retry_names_an_enabled_trigger_as_firing(monkeypatch):
    # FAILS WITHOUT THE FIX: Retry unfinished tables appended to app.a, firing its trigger on
    # every copied row, and nothing in the activity log said so.
    inputs = _inputs(dependent_view_ddls=_view(V_A, A))
    migrator = _Migrator(inputs)
    run = _retry(
        monkeypatch, migrator, retry=(A, B),
        prior=[ChunkState(chunk_id=A, status="FAILED"), ChunkState(chunk_id=B)],
        read=[_trigger(A), _trigger(B, enabled="D")], inputs=inputs,
    )
    assert run.job.status == "DONE", run.error
    assert sorted(migrator.migrated) == [A, B]
    # An append drops no view, so none is read.
    assert [names for names, _f in run.reads] == [[A, B]]
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail([_trigger(A)], writer="load",
                                                cdc_migration=False)
    assert "app.b" not in line["detail"]


def test_the_inputs_the_migrator_is_bound_to_are_read_when_the_retry_is_given_none(
    monkeypatch,
):
    # FAILS WITHOUT THE FIX. ``inputs or migrator._inputs``, as the retry reads them
    # elsewhere: the target is the bound inputs' and so is what is dropped.
    migrator = _Migrator(_inputs(replace_tables=frozenset({A})))
    run = _retry(monkeypatch, migrator, read=[_trigger(A)])
    assert run.job.status == "DONE", run.error
    ((names, factory),) = run.reads
    assert names == [A] and factory.__self__._config.cluster_endpoint == "c.dsql.example"
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail([], writer="load", cdc_migration=False,
                                                dropped=[_trigger(A)])


def test_an_index_only_retry_reads_nothing(monkeypatch):
    # P4a: an index-only table's rows are neither read nor written, and it is never dropped
    # (the retry takes it out of replace_tables), so it reads no trigger -- nor the views of
    # a Drop & reload the choice no longer applies to.
    inputs = _inputs(replace_tables=frozenset({A}), dependent_view_ddls=_view(V_A, A))
    migrator = _Migrator(inputs)
    run = _retry(
        monkeypatch, migrator,
        prior=[ChunkState(chunk_id=A, status="DONE", rows_loaded=1, indexes_pending=True),
               ChunkState(chunk_id=B, status="DONE", rows_loaded=1)],
        read=[_trigger(A), _view_trigger(V_A)], inputs=inputs, index_only=[A],
    )
    assert migrator.migrated == []
    assert run.reads == [] and run.lines == []


def test_a_retry_with_an_index_only_table_names_only_the_tables_it_reloads(monkeypatch):
    # FAILS WITHOUT THE FIX (no line at all). app.a only owes its indexes; app.b is dropped
    # and reloaded. Read after the index-only adjustment: app.a is appended to by nothing, so
    # neither its trigger nor its view is read.
    inputs = _inputs(replace_tables=frozenset({A, B}), dependent_view_ddls=_view(V_A, A))
    migrator = _Migrator(inputs)
    run = _retry(
        monkeypatch, migrator, retry=(A, B),
        prior=[ChunkState(chunk_id=A, status="DONE", rows_loaded=1, indexes_pending=True),
               ChunkState(chunk_id=B, status="FAILED")],
        read=[_trigger(A), _trigger(B), _view_trigger(V_A)], inputs=inputs, index_only=[A],
    )
    assert migrator.migrated == [B]
    assert [names for names, _f in run.reads] == [[B]]
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail([], writer="load", cdc_migration=False,
                                                dropped=[_trigger(B)])


def _cdc_retry(monkeypatch, verdict, **kw):
    """A Full load + CDC retry of app.a (Drop & reload) and app.c, an addition forced to Drop
    & reload, whose guard answers ``verdict``."""
    inputs = _inputs(replace_tables=frozenset({A, C}), is_cdc_migration=True, **kw)
    migrator = _Migrator(inputs, verdicts={C: verdict})
    run = _retry(
        monkeypatch, migrator, retry=(A, C),
        prior=[ChunkState(chunk_id=A, status="FAILED"), ChunkState(chunk_id=B, status="DONE")],
        read=[_trigger(A), _trigger(C), _view_trigger(V_C)], inputs=inputs,
        cdc_additions=[C],
    )
    return migrator, run


def test_a_refused_cdc_addition_is_not_named(monkeypatch):
    # FAILS WITHOUT THE FIX (no line at all). The guard refuses app.c: it leaves the run and
    # replace_tables, never dropped nor loaded, so neither its trigger nor the view over it
    # is named -- only app.a's, dropped with app.a.
    migrator, run = _cdc_retry(monkeypatch, _REFUSED, dependent_view_ddls=_view(V_C, C))
    assert migrator.migrated == [A]
    assert run.job.status == "FAILED"  # the refusal counts as a failed table
    assert [names for names, _f in run.reads] == [[A]]
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail([], writer="load", cdc_migration=True,
                                                dropped=[_trigger(A)])
    assert "app.c" not in line["detail"] and "app.v_c" not in line["detail"]


def test_a_cdc_addition_the_guard_stopped_is_not_named(monkeypatch):
    # A Stop reached the guard: app.c stays PENDING and is not loaded, so its trigger is not
    # named.
    migrator, run = _cdc_retry(monkeypatch, CDC_GUARD_STOPPED)
    assert C not in migrator.migrated
    assert [names for names, _f in run.reads] == [[A]]
    (line,) = run.lines
    assert "app.c" not in line["detail"]


def test_the_retry_reads_after_the_ledger_and_the_guard_and_before_the_pre_drops(
    monkeypatch,
):
    # FAILS WITHOUT THE FIX (no read). A guarded addition is named with the run's tables.
    order: list = []
    real_ledger = engine_mod._open_run_ledger_view

    def _ledger(*args, **kwargs):
        order.append("ledger")
        return real_ledger(*args, **kwargs)

    monkeypatch.setattr(engine_mod, "_open_run_ledger_view", _ledger)
    migrator, run = _cdc_retry(monkeypatch, None, dependent_view_ddls=_view(V_A, A))
    assert run.job.status == "DONE", run.error
    assert order == ["ledger"]
    assert migrator.order[:4] == ["guard", "trigger read", "foreign keys", "views"]
    assert [names for names, _f in run.reads] == [[A, C, V_A]]
    (line,) = run.lines
    assert line["detail"] == trigger_log_detail(
        [], writer="load", cdc_migration=True, dropped=[_trigger(A), _trigger(C)],
    )


@pytest.mark.parametrize("failure", [RuntimeError("could not connect"), OSError("timed out")])
def test_a_failing_read_logs_nothing_and_the_retry_still_runs(monkeypatch, failure):
    inputs = _inputs(replace_tables=frozenset({A}), dependent_view_ddls=_view(V_A, A))
    migrator = _Migrator(inputs)
    run = _retry(monkeypatch, migrator, read=failure, inputs=inputs)
    assert len(run.reads) == 1 and run.lines == []
    assert run.job.status == "DONE", run.error
    assert migrator.migrated == [A] and "retry failed" not in run.actions
    assert migrator.order[1:3] == ["foreign keys", "views"]


def test_a_retry_with_no_target_reads_nothing(monkeypatch):
    migrator = _Migrator(None)
    run = _retry(monkeypatch, migrator, read=[_trigger(A)])
    assert run.job.status == "DONE", run.error
    assert migrator.migrated == [A] and run.reads == [] and run.lines == []
