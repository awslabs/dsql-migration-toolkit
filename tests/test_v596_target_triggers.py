# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 1: the shared read-only target catalog reads of user triggers and routines.

Aurora DSQL runs triggers, so a trigger on a target table fires on the rows Full Load and CDC
write, and ``DROP TABLE`` drops it. The Full Load, Start CDC and Replace confirmations and the
Cut over check read the target's triggers and routines through these primitives:

- ``TARGET_TRIGGERS_QUERY`` is schema-scoped and has no ``tgenabled`` predicate: every user
  trigger comes back with its state, its events (``tgtype``) and its ``pg_get_triggerdef``
  definition, and the callers filter on the client (``TargetTrigger.fires``: 'O' and 'A'
  fire; 'D' and 'R' never do on Aurora DSQL, verified live; ``fires_on_load`` (INSERT: the
  load only inserts) and ``fires_on_cdc`` (the sink's upsert and DELETE) add the events each
  writer's statements fire).
- ``target_triggers`` is a thin wrapper over ``target_user_triggers`` that keeps only the
  exact (schema, table) pairs asked for, each matched in its stored form (cut to 63 bytes).
- Every read raises when the target cannot be read (an empty answer would read as "none"),
  and opens no connection when nothing is asked for.

Fake connections only: no AWS, no Aurora DSQL.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core import target_introspector
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.target_introspector import (
    TARGET_ROUTINES_QUERY,
    TARGET_TRIGGERS_QUERY,
    TargetTrigger,
    target_routine_names,
    target_triggers,
    target_user_triggers,
)

# pg_trigger.tgtype bits (PostgreSQL's catalog/pg_trigger.h): ROW 1, BEFORE 2, INSERT 4,
# DELETE 8, UPDATE 16, TRUNCATE 32.
_ROW, _BEFORE, _INSERT, _DELETE, _UPDATE, _TRUNCATE = 1, 2, 4, 8, 16, 32
# AFTER INSERT OR UPDATE ... FOR EACH ROW
_AIU = _ROW | _INSERT | _UPDATE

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
    # The events a trigger fires on: a DELETE-only trigger never fires during Full Load.
    assert "t.tgenabled, t.tgtype, " in TARGET_TRIGGERS_QUERY
    # What it is on: a view's trigger, or that of a table of the same name.
    assert "pg_get_triggerdef(t.oid), c.relkind FROM" in TARGET_TRIGGERS_QUERY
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
        ("app", "b", "b_audit", "O", _AIU, "CREATE TRIGGER b_audit ...", "r"),
        ("app", "orders", "orders_audit", "O", _AIU, _ORDERS_DEF, "r"),
        ("app", "orders", "orders_legacy", "D", _ROW | _DELETE, "CREATE TRIGGER orders_legacy ...", "r"),
        ("other", "b", "b_stamp", "R", _ROW | _BEFORE | _INSERT, "CREATE TRIGGER b_stamp ...", "r"),
        ("other", "orders", "o_stamp", "O", _AIU, "CREATE TRIGGER o_stamp ...", "r"),
    ])
    found = target_triggers(["app.orders", "other.b"], connection_factory=read)

    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app", "other"]})]
    assert read.connects == 1
    assert read.closed == ["cursor", "connection"]
    # (app, b) and (other, orders) match the bound schemas but were not asked for.
    assert found == {
        "app.orders": (
            TargetTrigger("app", "orders", "orders_audit", "O", _ORDERS_DEF, _AIU, "r"),
            TargetTrigger(
                "app", "orders", "orders_legacy", "D", "CREATE TRIGGER orders_legacy ...",
                _ROW | _DELETE, "r",
            ),
        ),
        "other.b": (
            TargetTrigger(
                "other", "b", "b_stamp", "R", "CREATE TRIGGER b_stamp ...",
                _ROW | _BEFORE | _INSERT, "r",
            ),
        ),
    }


def test_a_table_without_a_trigger_is_absent_and_names_match_exactly() -> None:
    read = _Recorder([
        ("app", "Orders", "set_upd", "O", _AIU, "CREATE TRIGGER set_upd ...", "r"),
        ("App", "orders", "set_upd", "O", _AIU, "CREATE TRIGGER set_upd ...", "r"),
        ("app", "my.table", "dotted", "A", _AIU, "CREATE TRIGGER dotted ...", "r"),
    ])
    found = target_triggers(
        ["app.orders", "app.my.table", "app.none"], connection_factory=read
    )
    # The stored names are compared as they are: "app.orders" is neither app."Orders" nor
    # "App".orders. A name is split at its FIRST '.', so a table name may hold a '.'.
    assert found == {
        "app.my.table": (
            TargetTrigger("app", "my.table", "dotted", "A", "CREATE TRIGGER dotted ...", _AIU, "r"),
        ),
    }
    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app"]})]


def test_target_user_triggers_returns_every_row_of_the_deduplicated_sorted_schemas() -> None:
    read = _Recorder([
        ("app", "orders", "orders_audit", "O", _AIU, _ORDERS_DEF, "r"),
        ("shop", "items", "items_bi", "D", _ROW | _BEFORE | _INSERT, None, "r"),
    ])
    found = target_user_triggers(["shop", "app", "shop"], connection_factory=read)

    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app", "shop"]})]
    assert read.closed == ["cursor", "connection"]
    assert found == (
        TargetTrigger("app", "orders", "orders_audit", "O", _ORDERS_DEF, _AIU, "r"),
        TargetTrigger("shop", "items", "items_bi", "D", "", _ROW | _BEFORE | _INSERT, "r"),
    )
    assert found[0].tgtype == _AIU
    assert found[0].qualified_table == "app.orders"
    assert found[1].qualified_table == "shop.items"


@pytest.mark.parametrize(
    ("enabled", "fires"), [("O", True), ("A", True), ("D", False), ("R", False)]
)
def test_only_an_enabled_or_always_trigger_fires(enabled: str, fires: bool) -> None:
    # 'R' (ENABLE REPLICA) never fires on Aurora DSQL: session_replication_role cannot be set
    # (0A000), so every session runs as 'origin' (verified live).
    assert TargetTrigger("app", "orders", "t", enabled, "").fires is fires


@pytest.mark.parametrize(
    ("tgtype", "on_load", "on_upsert", "on_delete"),
    [
        (_ROW | _BEFORE | _INSERT, True, True, False),
        # Full Load only inserts (a plain INSERT, never ON CONFLICT DO UPDATE): an
        # UPDATE-only trigger never fires during the load, but the sink's upsert fires it.
        (_ROW | _UPDATE, False, True, False),
        (_ROW | _BEFORE | _UPDATE, False, True, False),
        (_INSERT, True, True, False),  # a statement-level trigger fires once per statement
        (_AIU, True, True, False),
        (_AIU | _DELETE, True, True, True),
        # A DELETE-only trigger never fires during the load either, but CDC's sink applies
        # the source's deletes.
        (_ROW | _DELETE, False, False, True),
        (_BEFORE | _DELETE, False, False, True),
        (_ROW | _UPDATE | _DELETE, False, True, True),
        # Neither writer truncates (a source TRUNCATE is dead-lettered by the sink).
        (_TRUNCATE, False, False, False),
    ],
)
def test_each_writer_fires_only_the_triggers_on_the_events_it_writes(
    tgtype: int, on_load: bool, on_upsert: bool, on_delete: bool
) -> None:
    enabled = TargetTrigger("app", "orders", "t", "O", "", tgtype)
    assert (enabled.fires_on_load, enabled.fires_on_upsert, enabled.fires_on_delete) == (
        on_load, on_upsert, on_delete
    )
    assert enabled.fires_on_cdc is (on_upsert or on_delete)
    # A disabled or replica-only trigger fires on neither, whatever its events.
    for state in ("D", "R"):
        off = TargetTrigger("app", "orders", "t", state, "", tgtype)
        assert (off.fires_on_load, off.fires_on_upsert, off.fires_on_delete) == (False,) * 3
        assert off.fires_on_cdc is False


def test_a_delete_only_trigger_read_from_the_target_does_not_fire_on_the_load() -> None:
    read = _Recorder([
        ("app", "orders", "orders_archive", "O", _ROW | _DELETE, "CREATE TRIGGER archive ...", "r"),
        ("app", "orders", "orders_audit", "O", _AIU, _ORDERS_DEF, "r"),
    ])
    (archive, audit) = target_triggers(["app.orders"], connection_factory=read)["app.orders"]
    assert archive.fires and not archive.fires_on_load and archive.fires_on_cdc
    assert audit.fires_on_load and audit.fires_on_cdc


def test_a_trigger_built_without_its_events_counts_as_firing_on_every_write() -> None:
    trigger = TargetTrigger("app", "orders", "t", "O", "")
    assert trigger.fires_on_load and trigger.fires_on_cdc
    assert trigger.fires_on_upsert and trigger.fires_on_delete


# 64 ASCII characters: MySQL allows it, and Aurora DSQL stores it cut to 63 bytes.
_LONG_TABLE = "order_line_items_with_a_very_long_descriptive_name_for_testing_x"
# 22 Hangul syllables (3 bytes each = 66 bytes): stored cut to 21 (63 bytes), on a boundary.
_LONG_KOREAN = "주문상세내역테이블이름이아주길어서잘리는경우"


def test_a_name_over_63_bytes_is_matched_in_its_stored_form() -> None:
    assert len(_LONG_TABLE) == 64 and len(pg_stored_name(_LONG_TABLE).encode()) == 63
    assert len(_LONG_KOREAN.encode()) == 66
    assert pg_stored_name(_LONG_KOREAN) == _LONG_KOREAN[:21]
    read = _Recorder([
        ("app", pg_stored_name(_LONG_TABLE), "audit", "O", _AIU, "CREATE TRIGGER audit ...", "r"),
        ("app", pg_stored_name(_LONG_KOREAN), "stamp", "O", _AIU, "CREATE TRIGGER stamp ...", "r"),
        ("app", "short_name", "other", "O", _AIU, "CREATE TRIGGER other ...", "r"),
    ])
    found = target_triggers(
        [f"app.{_LONG_TABLE}", f"app.{_LONG_KOREAN}"], connection_factory=read
    )
    # Keyed by the names asked for; the triggers carry the stored names.
    assert found == {
        f"app.{_LONG_TABLE}": (
            TargetTrigger(
                "app", pg_stored_name(_LONG_TABLE), "audit", "O", "CREATE TRIGGER audit ...", _AIU, "r"
            ),
        ),
        f"app.{_LONG_KOREAN}": (
            TargetTrigger(
                "app", pg_stored_name(_LONG_KOREAN), "stamp", "O", "CREATE TRIGGER stamp ...",
                _AIU, "r",
            ),
        ),
    }


def test_a_schema_over_63_bytes_is_bound_in_its_stored_form() -> None:
    long_schema = _LONG_TABLE
    stored = pg_stored_name(long_schema)
    read = _Recorder([(stored, "orders", "orders_audit", "O", _AIU, _ORDERS_DEF, "r")])
    found = target_triggers([f"{long_schema}.orders"], connection_factory=read)
    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": [stored]})]
    assert found == {
        f"{long_schema}.orders": (
            TargetTrigger(stored, "orders", "orders_audit", "O", _ORDERS_DEF, _AIU, "r"),
        ),
    }

    read = _Recorder([(stored, "orders", "orders_audit", "O", _AIU, _ORDERS_DEF, "r")])
    assert len(target_user_triggers([long_schema], connection_factory=read)) == 1
    assert read.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": [stored]})]

    read = _Recorder([(stored, "set_upd")])
    assert target_routine_names([long_schema], connection_factory=read) == {(stored, "set_upd")}
    assert read.executed == [(TARGET_ROUTINES_QUERY, {"schemas": [stored]})]


def test_two_names_asked_for_that_are_stored_as_one_table_both_get_its_triggers() -> None:
    first, second = _LONG_TABLE, _LONG_TABLE[:-1] + "y"
    assert pg_stored_name(first) == pg_stored_name(second)
    read = _Recorder([("app", pg_stored_name(first), "audit", "O", _AIU, "CREATE TRIGGER a ...", "r")])
    found = target_triggers(
        [f"app.{first}", f"app.{second}", f"app.{first}"], connection_factory=read
    )
    assert set(found) == {f"app.{first}", f"app.{second}"}
    assert found[f"app.{first}"] == found[f"app.{second}"]
    assert len(found[f"app.{first}"]) == 1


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
