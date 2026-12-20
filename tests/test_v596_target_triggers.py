# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 1: the shared read-only target catalog reads of user triggers and routines.

Aurora DSQL runs triggers, so a trigger on a target table fires on the rows Full Load and CDC
write, and ``DROP TABLE`` drops it. The Full Load, Start CDC and Replace confirmations and the
Cut over check read the target's triggers and routines through these primitives:

- ``TARGET_TRIGGERS_QUERY`` is schema-scoped and has no ``tgenabled`` predicate: every user
  trigger comes back with its state and its ``pg_get_triggerdef`` definition, and the callers
  filter on the client (``TargetTrigger.fires``: 'O' and 'A' fire; 'D' and 'R' never do on
  Aurora DSQL, verified live).
- ``target_triggers`` is a thin wrapper over ``target_user_triggers`` that keeps only the
  exact (schema, table) pairs asked for.
- Every read raises when the target cannot be read (an empty answer would read as "none"),
  and opens no connection when nothing is asked for.

Fake connections only: no AWS, no Aurora DSQL.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core import target_introspector
from dsql_migrator.core.target_introspector import (
    TARGET_ROUTINES_QUERY,
    TARGET_TRIGGERS_QUERY,
    TargetTrigger,
    target_routine_names,
    target_triggers,
    target_user_triggers,
)

_ORDERS_DEF = (
    "CREATE TRIGGER orders_audit AFTER INSERT OR UPDATE ON app.orders "
    "FOR EACH ROW EXECUTE FUNCTION app.audit()"
)


class _Recorder:
    """A connection factory over canned rows that records what it was asked and closed."""

    def __init__(self, rows, *, cursor_error=None):
        self.rows = rows
        self.cursor_error = cursor_error
        self.executed: list = []
        self.closed: list = []
        self.connects = 0

    def __call__(self):
        self.connects += 1
        recorder = self

        class _Cursor:
            def execute(self, statement, params=None):
                recorder.executed.append((statement, params))
                if recorder.cursor_error is not None:
                    raise recorder.cursor_error

            def fetchall(self):
                return list(recorder.rows)

            def close(self):
                recorder.closed.append("cursor")

        class _Connection:
            def cursor(self):
                return _Cursor()

            def close(self):
                recorder.closed.append("connection")

        return _Connection()


def _no_connection():
    raise AssertionError("no connection may be opened when nothing is asked for")


def test_the_trigger_query_reads_every_user_trigger_with_its_state_and_definition() -> None:
    assert "pg_catalog.pg_trigger" in TARGET_TRIGGERS_QUERY
    assert "NOT t.tgisinternal" in TARGET_TRIGGERS_QUERY
    assert "n.nspname = ANY(%(schemas)s)" in TARGET_TRIGGERS_QUERY
    assert "pg_catalog.pg_get_triggerdef(t.oid)" in TARGET_TRIGGERS_QUERY
    assert "t.tgenabled" in TARGET_TRIGGERS_QUERY
    # No state filter on the server: a disabled trigger a reload drops must still be listed.
    assert "tgenabled <>" not in TARGET_TRIGGERS_QUERY
    assert "tgenabled =" not in TARGET_TRIGGERS_QUERY
    # Schema-scoped only: the exact tables are kept on the client.
    assert "relname = ANY" not in TARGET_TRIGGERS_QUERY
    assert TARGET_TRIGGERS_QUERY.endswith("ORDER BY n.nspname, c.relname, t.tgname")


def test_the_routine_query_reads_names_by_schema() -> None:
    assert "pg_catalog.pg_proc" in TARGET_ROUTINES_QUERY
    assert "n.nspname = ANY(%(schemas)s)" in TARGET_ROUTINES_QUERY
    assert TARGET_ROUTINES_QUERY.startswith("SELECT n.nspname, p.proname ")


def test_target_triggers_reads_the_schemas_once_and_keeps_the_exact_pairs_asked_for() -> None:
    read = _Recorder([
        ("app", "b", "b_audit", "O", "CREATE TRIGGER b_audit ..."),
        ("app", "orders", "orders_audit", "O", _ORDERS_DEF),
        ("app", "orders", "orders_legacy", "D", "CREATE TRIGGER orders_legacy ..."),
        ("other", "b", "b_stamp", "R", "CREATE TRIGGER b_stamp ..."),
        ("other", "orders", "o_stamp", "O", "CREATE TRIGGER o_stamp ..."),
    ])
    found = target_triggers(["app.orders", "other.b"], connection_factory=read)

    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app", "other"]})]
    assert read.connects == 1
    assert read.closed == ["cursor", "connection"]
    # (app, b) and (other, orders) match the bound schemas but were not asked for.
    assert found == {
        "app.orders": (
            TargetTrigger("app", "orders", "orders_audit", "O", _ORDERS_DEF),
            TargetTrigger("app", "orders", "orders_legacy", "D", "CREATE TRIGGER orders_legacy ..."),
        ),
        "other.b": (TargetTrigger("other", "b", "b_stamp", "R", "CREATE TRIGGER b_stamp ..."),),
    }


def test_a_table_without_a_trigger_is_absent_and_names_match_exactly() -> None:
    read = _Recorder([
        ("app", "Orders", "set_upd", "O", "CREATE TRIGGER set_upd ..."),
        ("App", "orders", "set_upd", "O", "CREATE TRIGGER set_upd ..."),
        ("app", "my.table", "dotted", "A", "CREATE TRIGGER dotted ..."),
    ])
    found = target_triggers(
        ["app.orders", "app.my.table", "app.none"], connection_factory=read
    )
    # The stored names are compared as they are: "app.orders" is neither app."Orders" nor
    # "App".orders. A name is split at its FIRST '.', so a table name may hold a '.'.
    assert found == {
        "app.my.table": (TargetTrigger("app", "my.table", "dotted", "A", "CREATE TRIGGER dotted ..."),),
    }
    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app"]})]


def test_target_user_triggers_returns_every_row_of_the_deduplicated_sorted_schemas() -> None:
    read = _Recorder([
        ("app", "orders", "orders_audit", "O", _ORDERS_DEF),
        ("shop", "items", "items_bi", "D", None),
    ])
    found = target_user_triggers(["shop", "app", "shop"], connection_factory=read)

    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app", "shop"]})]
    assert read.closed == ["cursor", "connection"]
    assert found == (
        TargetTrigger("app", "orders", "orders_audit", "O", _ORDERS_DEF),
        TargetTrigger("shop", "items", "items_bi", "D", ""),
    )
    assert found[0].qualified_table == "app.orders"
    assert found[1].qualified_table == "shop.items"


@pytest.mark.parametrize(
    ("enabled", "fires"), [("O", True), ("A", True), ("D", False), ("R", False)]
)
def test_only_an_enabled_or_always_trigger_fires(enabled: str, fires: bool) -> None:
    # 'R' (ENABLE REPLICA) never fires on Aurora DSQL: session_replication_role cannot be set
    # (0A000), so every session runs as 'origin' (verified live).
    assert TargetTrigger("app", "orders", "t", enabled, "").fires is fires


def test_target_routine_names_binds_the_schemas_and_returns_the_names() -> None:
    read = _Recorder([("app", "set_upd"), ("app", "fmt"), ("app", "fmt")])
    assert target_routine_names(["app"], connection_factory=read) == {
        ("app", "set_upd"), ("app", "fmt")}
    assert read.executed == [(TARGET_ROUTINES_QUERY, {"schemas": ["app"]})]
    assert read.connects == 1
    assert read.closed == ["cursor", "connection"]


def test_nothing_asked_for_opens_no_connection() -> None:
    assert target_triggers([], connection_factory=_no_connection) == {}
    assert target_triggers(["bare", ".orders", "app."], connection_factory=_no_connection) == {}
    assert target_triggers(["bare"], connection_factory=lambda: 1 / 0) == {}
    assert target_user_triggers([], connection_factory=_no_connection) == ()
    assert target_user_triggers([""], connection_factory=_no_connection) == ()
    assert target_routine_names([], connection_factory=_no_connection) == set()


def _down():
    raise OSError("unreachable")


@pytest.mark.parametrize(
    "read",
    [
        lambda factory: target_triggers(["app.orders"], connection_factory=factory),
        lambda factory: target_user_triggers(["app"], connection_factory=factory),
        lambda factory: target_routine_names(["app"], connection_factory=factory),
    ],
    ids=["target_triggers", "target_user_triggers", "target_routine_names"],
)
def test_a_target_that_cannot_be_read_raises_never_an_empty_answer(read) -> None:
    with pytest.raises(OSError):
        read(_down)

    failing = _Recorder([], cursor_error=RuntimeError("permission denied"))
    with pytest.raises(RuntimeError, match="permission denied"):
        read(failing)
    # The connection is closed even when the query fails.
    assert failing.closed == ["cursor", "connection"]


def test_the_new_reads_are_exported() -> None:
    for name in (
        "TargetTrigger",
        "TARGET_TRIGGERS_QUERY",
        "TARGET_ROUTINES_QUERY",
        "target_user_triggers",
        "target_triggers",
        "target_routine_names",
    ):
        assert name in target_introspector.__all__
        assert hasattr(target_introspector, name)
