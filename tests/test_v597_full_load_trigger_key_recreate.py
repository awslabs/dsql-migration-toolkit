# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 4: the Full Load job's trigger line names a trigger on an empty table the
load recreates for its new key as dropped, as the Start dialog does.

The table loop drops and recreates an appended table whose applied key (Schema Conversion's
DDL) differs from its source key when the target is empty and not already keyed the applied
way (``_needs_empty_target_promotion``). The job's one WARNING line is logged before that
loop, so it named such a table's trigger as one that fires on every copied row, though the
recreate drops it. For those tables only, the line now makes the Start dialog's two reads
(rows, live key) and applies the dialog's rule (``schema_recreate_tables``).

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.converter import TableConversion
from dsql_migrator.core.models import (
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    TableDef,
    TargetConnectionConfig,
)
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod
from dsql_migrator.ui.data_migration._full_load_engine import (
    FULL_LOAD_TRIGGERS_ACTION,
    DataMigrationInputs,
    _log_full_load_triggers,
)
from dsql_migrator.ui.trigger_notices import trigger_log_detail

from tests.test_v596_full_load_trigger_notice import _trigger, header_run  # noqa: F401

A, B = "app.a", "app.b"


def _ddl(name: str, key: str) -> str:
    return (f"CREATE TABLE {name} (tenant_id bigint NOT NULL, id bigint NOT NULL, "
            f"PRIMARY KEY ({key}))")


def _inputs(**kw) -> DataMigrationInputs:
    """app.a's applied key (tenant_id, id) differs from its source key (id); app.b's not."""
    tables = [
        TableDef(name=name, columns=[ColumnDef(name="tenant_id", mysql_type="bigint"),
                                     ColumnDef(name="id", mysql_type="bigint")],
                 primary_key=["id"])
        for name in (A, B)
    ]
    return DataMigrationInputs(
        source_config=SourceConnectionConfig(host="db", database="app"),
        source_password=None,
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                             region="us-east-1"),
        inventory=SourceInventory(tables=tables),
        aws_profile="migration-profile",
        table_conversions={
            A: TableConversion(table=A, target_ddl=_ddl(A, "tenant_id, id")),
            B: TableConversion(table=B, target_ddl=_ddl(B, "id")),
        },
        **kw,
    )


class _Connection:
    """One open connection to an EMPTY target table already keyed (tenant_id, id)."""

    def __init__(self) -> None:
        self.closes = 0

    def cursor(self):
        return SimpleNamespace(execute=lambda *_a, **_k: None, fetchone=lambda: None,
                               fetchall=lambda: [("tenant_id",), ("id",)],
                               close=lambda: None)

    def close(self) -> None:
        self.closes += 1


def _fake_connector(monkeypatch, *, fail_at=None) -> list:
    """The run's connector, faked: each connect opens a :class:`_Connection` (connect
    number ``fail_at`` raises). Returns ``(connector, connection)`` per connect made."""
    opened: list = []

    class _Connector(DsqlConnector):
        def connect(self):
            if len(opened) + 1 == fail_at:
                opened.append((self, None))
                raise OSError("could not connect")
            opened.append((self, _Connection()))
            return opened[-1][1]

    monkeypatch.setattr(engine_mod, "DsqlConnector", _Connector)
    return opened


def _fake_probes(monkeypatch, *, rows=(), keys=None, error=None) -> list:
    """The dialog's two reads, faked: ``rows`` hold rows, ``keys`` are the live keys (the old
    key ``id`` by default); ``error`` makes the first read raise. Returns what was asked.
    The run's connector is faked too, so no connection is ever opened for real."""
    asked: list = []
    _fake_connector(monkeypatch)

    def _rows(names, *, connection_factory):
        asked.append(("rows", list(names), connection_factory))
        if error is not None:
            raise error
        return {name for name in names if name in rows}

    def _keys(names, *, connection_factory):
        asked.append(("keys", list(names), connection_factory))
        return {name: (keys or {}).get(name, ["id"]) for name in names}

    monkeypatch.setattr(engine_mod, "tables_with_rows", _rows, raising=False)
    monkeypatch.setattr(engine_mod, "target_primary_keys", _keys, raising=False)
    return asked


def _line(monkeypatch, inputs, found) -> list:
    """The job's trigger line(s) over a faked trigger read."""
    events: list = []
    monkeypatch.setattr(engine_mod, "log_activity",
                        lambda _category, action, **kw: events.append((action, kw)))
    monkeypatch.setattr(
        engine_mod, "target_triggers",
        lambda names, *, connection_factory: {
            t.qualified_table: (t,) for t in found if t.qualified_table in names
        },
    )
    _log_full_load_triggers(inputs, SimpleNamespace(), [A, B])
    return [kw["detail"] for action, kw in events if action == FULL_LOAD_TRIGGERS_ACTION]


@pytest.mark.parametrize("cdc_migration", [False, True])
def test_an_empty_table_recreated_for_its_new_key_names_its_trigger_as_dropped(
    monkeypatch, cdc_migration
):
    # FAILS WITHOUT THE FIX: app.a is empty and still keyed (id), so the table loop drops and
    # recreates it for (tenant_id, id), but the line named its trigger as one that fires.
    asked = _fake_probes(monkeypatch)
    opened = _fake_connector(monkeypatch)  # the run's connector, watched

    lines = _line(monkeypatch, _inputs(is_cdc_migration=cdc_migration),
                  [_trigger(A), _trigger(B)])

    assert lines == [trigger_log_detail([_trigger(B)], writer="load",
                                        cdc_migration=cdc_migration, dropped=[_trigger(A)])]
    # The dialog's two reads, over the one appended table whose key changed, over ONE
    # connection to the run's target, closed once both are done.
    assert [(kind, names) for kind, names, _f in asked] == [("rows", [A]), ("keys", [A])]
    ((connector, connection),) = opened
    assert connector._config.cluster_endpoint == "c.dsql.example"
    for _kind, _names, factory in asked:
        assert factory()._connection is connection
    assert connection.closes == 1


def test_a_key_that_cannot_be_read_counts_as_dropped(monkeypatch):
    # The dialog's rule: unknown is not "already keyed" (the table loop recreates it too).
    _fake_probes(monkeypatch, keys={A: None})
    assert _line(monkeypatch, _inputs(), [_trigger(A)]) == [
        trigger_log_detail([], writer="load", cdc_migration=False, dropped=[_trigger(A)])
    ]


@pytest.mark.parametrize(
    "probes",
    [
        {"keys": {A: ["tenant_id", "id"]}},  # the target already carries the applied key
        {"rows": {A}},  # a populated table is appended to, never recreated for its key
        {"error": RuntimeError("could not connect")},  # a failed read keeps the line
    ],
    ids=["already-keyed", "populated", "read-failed"],
)
def test_a_table_the_load_appends_to_keeps_its_firing_trigger(monkeypatch, probes):
    asked = _fake_probes(monkeypatch, **probes)
    assert _line(monkeypatch, _inputs(), [_trigger(A)]) == [
        trigger_log_detail([_trigger(A)], writer="load", cdc_migration=False)
    ]
    assert asked  # read, and decided appended


@pytest.mark.parametrize("fail_at", [None, 1, 2], ids=["connects", "first-fails",
                                                         "second-fails"])
def test_a_connect_that_fails_never_makes_the_live_key_unknown(monkeypatch, fail_at):
    # FAILS WITHOUT THE FIX ("second-fails"): the rows read and the key read each opened a
    # connection, and the key read answers a connect that fails with "key unknown" rather
    # than raising, so app.a -- empty, already keyed (tenant_id, id), and appended to by the
    # load -- had its trigger named as dropped. One connection now serves both reads: a
    # connect that fails fails before either, and keeps the line (the real reads here).
    opened = _fake_connector(monkeypatch, fail_at=fail_at)

    assert _line(monkeypatch, _inputs(), [_trigger(A)]) == [
        trigger_log_detail([_trigger(A)], writer="load", cdc_migration=False)
    ]
    assert len(opened) == 1
    ((_connector, connection),) = opened
    assert connection is None or connection.closes == 1


@pytest.mark.parametrize(
    ("kw", "found", "appended", "dropped"),
    [
        # Nothing is recreated while CDC streams into the target.
        ({"cdc_coexisting": True}, [A], [A], []),
        # No trigger on the table whose key changed: nothing to move.
        ({}, [B], [B], []),
        # A table the run already drops is named as dropped with no read.
        ({"replace_tables": frozenset({A})}, [A], [], [A]),
    ],
    ids=["cdc-coexisting", "no-trigger-on-it", "already-replaced"],
)
def test_no_read_when_no_appended_table_with_a_trigger_has_a_new_key(
    monkeypatch, kw, found, appended, dropped
):
    asked = _fake_probes(monkeypatch)
    lines = _line(monkeypatch, _inputs(**kw), [_trigger(name) for name in found])
    assert lines == [trigger_log_detail([_trigger(n) for n in appended], writer="load",
                                        cdc_migration=False,
                                        dropped=[_trigger(n) for n in dropped])]
    assert asked == []


def test_the_page_header_run_names_the_trigger_of_a_table_recreated_for_its_key(
    header_run, monkeypatch
):
    # FAILS WITHOUT THE FIX, end to end on the real engine and JobManager: Schema Conversion
    # gave app.a a new key, its target is empty and still keyed (id), and the header's run
    # logged its trigger as one that fires.
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore

    real_get_or_create = SchemaConversionStore.get_or_create

    def _edited(self, session_id):
        state = real_get_or_create(self, session_id)
        state.edited_target_ddls.setdefault(
            A, "CREATE TABLE app.a (tenant_id integer NOT NULL, id integer NOT NULL, "
               "PRIMARY KEY (tenant_id, id))"
        )
        return state

    monkeypatch.setattr(SchemaConversionStore, "get_or_create", _edited)
    asked = _fake_probes(monkeypatch)
    opened = _fake_connector(monkeypatch)  # the run's connector, watched

    run = header_run(read=[_trigger(A)])

    assert run.job.status == "DONE" and run.migrator.migrated == [A, B]
    (line,) = [kw for action, kw in run.events if action == FULL_LOAD_TRIGGERS_ACTION]
    assert line["status"] == "warning"
    assert line["detail"] == trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[_trigger(A)]
    )
    assert [(kind, names) for kind, names, _f in asked] == [("rows", [A]), ("keys", [A])]
    assert len(opened) == 1  # the two reads' one connection
    first_table = min(i for i, (_a, kw) in enumerate(run.events) if kw.get("target") in (A, B))
    assert run.actions.index(FULL_LOAD_TRIGGERS_ACTION) < first_table
