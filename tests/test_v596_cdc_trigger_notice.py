# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 4: Start CDC names the enabled target triggers on the captured tables.

Aurora DSQL runs triggers, so an enabled ('O' / 'A') trigger on a captured table fires on
every change the CDC sink applies, doing again what the streamed change already holds.

* The Start CDC dialog reads the target's triggers on the captured tables (the list its
  network-type and inet-key checks read) and warns about the ones CDC fires, with the
  ``ALTER TABLE … DISABLE TRIGGER …`` of each in ``ui.code(..., language="sql")``. A warning
  only: Start stays enabled, and a read that fails says nothing.
* Retry CDC opens no dialog, so the Start CDC job reads them again on its worker thread, after
  the network-type backstop, and logs one WARNING line (``CDC_TRIGGERS_ACTION``). It never
  refuses, and a read that fails logs nothing.
* Both go through one seam, ``_cdc_ui._read_target_triggers``: a session with no target reads
  nothing, and no captured table opens no connection.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import ast
import asyncio
import inspect
from types import SimpleNamespace

import pytest

from dsql_migrator.core import target_introspector
from dsql_migrator.core.activity_log import _MAX_DETAIL_CHARS, ActivityStatus
from dsql_migrator.core.models import Watermark
from dsql_migrator.core.target_introspector import TARGET_TRIGGERS_QUERY, TargetTrigger
from dsql_migrator.ui.data_migration import _cdc_ui
from dsql_migrator.ui.data_migration._cdc_ui import CDC_TRIGGERS_ACTION
from dsql_migrator.ui.trigger_notices import firing_notice, trigger_log_detail

from tests.test_cdc_topic_names import _counts
from tests.test_g25_pg import AT_START, CAPTURED
from tests.test_ui_data_migration import _DialogUi, _g5_inventory, _g5_wm, _run_start_cdc_capture
from tests.test_v593_inet_text_key import _NAMES, _applied, _inventory, _pg, _text_state

HOSTS, USERS = _NAMES  # app.hosts, app.users
# pg_trigger.tgtype event bits: INSERT 4, DELETE 8, UPDATE 16 (ROW 1).
_INSERT_OR_UPDATE = 1 | 4 | 16
_DELETE = 1 | 8
_CONNECT = "connect"


def _trigger(table=HOSTS, name="audit", enabled="O", tgtype=_INSERT_OR_UPDATE):
    schema, _dot, relname = table.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled, tgtype=tgtype,
        definition=(
            f"CREATE TRIGGER {name} AFTER INSERT OR UPDATE ON {table} FOR EACH ROW "
            "EXECUTE FUNCTION app.audit_fn()"
        ),
    )


# ---------------------------------------------------------------------------
# 1. The Start CDC dialog
# ---------------------------------------------------------------------------


class _Ui(_DialogUi):
    """The Start CDC dialog double, recording each notice and code block in drawing order."""

    def __init__(self):
        super().__init__()
        self.drawn: list = []

    def code(self, content="", *_a, language=None, **_k):
        self.drawn.append(("code", str(content), language))
        return _DialogUi._Column(self)


def _dialog(monkeypatch, found, *, connect=_CONNECT):
    """The REAL Start CDC dialog over app.hosts and app.users (Full load + CDC, a PostgreSQL
    source, after the Full Load), with the target's triggers ``found``
    (``{table: (TargetTrigger, ...)}``, or raised), read through ``connect``
    (``_cdc_fk_connection_factory``'s answer; ``None``: no target). Returns
    ``(ui, reads, events)``: what each read of the target asked for, as ``(names,
    connection_factory)``, and the activity lines the dialog wrote."""
    import nicegui

    ui = _Ui()
    reads: list = []
    events: list = []

    def _notice(_ui, *, tone="info", icon=None, header="", body=""):
        ui.notices.append((tone, header))
        ui.drawn.append(("notice", tone, header, body))

    def _read(names, *, connection_factory):
        reads.append((list(names), connection_factory))
        if isinstance(found, Exception):
            raise found
        return found

    class _Run:
        @staticmethod
        async def io_bound(fn, *a, **k):
            return fn(*a, **k)

    # The Full Load's start point, covering the selection.
    watermark = Watermark(slot_name="slot", publication_name="pub", wal_lsn=AT_START,
                          snapshot_timestamp=CAPTURED, table_row_counts=_counts(_NAMES))
    fl_job = SimpleNamespace(job_id="job-1", watermark=watermark, status="DONE")
    # The real seam (_read_target_triggers -> _live_trigger_notice) over a faked catalog read.
    monkeypatch.setattr(target_introspector, "target_triggers", _read)
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: connect)
    monkeypatch.setattr(_cdc_ui, "_render_notice", _notice)
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *a, **k: events.append((a[0], k)))
    for name in ("cdc_deploy_connection_blocker", "_probe_binlog_resume_gap",
                 "_probe_cdc_blocking_foreign_keys", "_pg_objects_gate_block",
                 "_live_network_type_context", "_live_inet_text_key_notice", "_table_lock"):
        monkeypatch.setattr(_cdc_ui, name, lambda *_a, **_k: None)
    monkeypatch.setattr(
        _cdc_ui, "_current_job", lambda _jm, job_id: fl_job if job_id == "job-1" else None)
    monkeypatch.setattr(nicegui, "run", _Run, raising=False)
    state = _text_state(applied=_applied("inet"), loaded=True)
    asyncio.run(_cdc_ui._open_cdc_start_dialog(
        ui, state, lambda: None, session=_pg(), job_manager=object(), inventory=_inventory(),
    ))
    return ui, reads, events


def _trigger_drawn(ui):
    """The trigger notices and code blocks the dialog drew, in order."""
    return [
        item for item in ui.drawn
        if item[0] == "code" or "trigger" in item[2]
    ]


def test_the_start_dialog_warns_about_an_enabled_trigger_on_a_captured_table(monkeypatch):
    # FAILS WITHOUT THE FIX: Start CDC was offered with nothing said, and the trigger then
    # fired on every change the sink applied, doing again what each change already held.
    audit = _trigger()
    ui, reads, events = _dialog(monkeypatch, {HOSTS: (audit,)})
    # One read, of the captured tables, through the session's target.
    assert reads == [(list(_NAMES), _CONNECT)]
    header, body, statements = firing_notice([audit], writer="cdc", cdc_migration=True)
    assert header == "1 enabled trigger on a table CDC writes"
    assert statements == "ALTER TABLE app.hosts DISABLE TRIGGER audit;"
    # A warning notice, with the DISABLE statement right under it in a SQL code block.
    assert _trigger_drawn(ui) == [
        ("notice", "warning", header, body),
        ("code", statements, "sql"),
    ]
    assert body.startswith("audit on app.hosts fires on every change the sink applies")
    # A warning only: Start CDC stays offered.
    assert ui.buttons["Start CDC"].enabled is not False
    # The dialog writes no activity line for it (the job does).
    assert [action for action, _k in events if action == CDC_TRIGGERS_ACTION] == []


def test_the_dialog_lists_only_the_triggers_cdc_fires(monkeypatch):
    found = {
        HOSTS: (
            _trigger(name="audit"),
            _trigger(name="off", enabled="D"),
            _trigger(name="replica", enabled="R"),
        ),
        USERS: (_trigger(USERS, name="purge", enabled="A", tgtype=_DELETE),),
        # Not a captured table: never named.
        "app.other": (_trigger("app.other", name="elsewhere"),),
    }
    ui, _reads, _events = _dialog(monkeypatch, found)
    header, body, statements = firing_notice(
        [found[HOSTS][0], found[USERS][0]], writer="cdc", cdc_migration=True)
    assert header == "2 enabled triggers on tables CDC writes"
    assert statements == (
        "ALTER TABLE app.hosts DISABLE TRIGGER audit;\n"
        "ALTER TABLE app.users DISABLE TRIGGER purge;"
    )
    assert _trigger_drawn(ui) == [
        ("notice", "warning", header, body),
        ("code", statements, "sql"),
    ]
    for unnamed in ("off", "replica", "elsewhere"):
        assert unnamed not in body and unnamed not in statements
    assert ui.buttons["Start CDC"].enabled is not False


@pytest.mark.parametrize("found", [
    {},
    {HOSTS: (_trigger(name="off", enabled="D"), _trigger(name="replica", enabled="R"))},
], ids=["none", "disabled or replica only"])
def test_no_trigger_cdc_fires_says_nothing(monkeypatch, found):
    ui, reads, _events = _dialog(monkeypatch, found)
    assert len(reads) == 1
    assert _trigger_drawn(ui) == []
    assert ui.buttons["Start CDC"].enabled is not False


def test_a_read_that_fails_says_nothing_and_holds_nothing(monkeypatch):
    ui, reads, events = _dialog(monkeypatch, OSError("unreachable"))
    assert len(reads) == 1
    assert _trigger_drawn(ui) == []
    assert ui.buttons["Start CDC"].enabled is not False
    assert [action for action, _k in events if action == CDC_TRIGGERS_ACTION] == []


def test_a_session_with_no_target_reads_nothing(monkeypatch):
    ui, reads, _events = _dialog(monkeypatch, {HOSTS: (_trigger(),)}, connect=None)
    assert reads == []
    assert _trigger_drawn(ui) == []


# ---------------------------------------------------------------------------
# 2. The Start CDC job (Start, and Retry CDC, which opens no dialog)
# ---------------------------------------------------------------------------


def _job(monkeypatch, found):
    """The REAL Start CDC job (a MySQL Full load + CDC start of app.orders, run end to end by
    ``_run_start_cdc_capture``) with the target's triggers ``found`` (or raised). Returns the
    run and the reads as ``(session, names)``."""
    reads: list = []

    def _read(session, names):
        reads.append((session, list(names)))
        if isinstance(found, Exception):
            raise found
        return found

    from dsql_migrator.core.models import SourceType

    run = _run_start_cdc_capture(
        monkeypatch, source_type=SourceType.MYSQL, inventory=_g5_inventory(),
        selected=["app.orders"], catch=True, job_watermark=_g5_wm(fingerprints=False),
        triggers_read=_read,
    )
    return run, reads


def _trigger_events(run):
    return [k for action, k in run["events"] if action == CDC_TRIGGERS_ACTION]


def test_the_job_logs_the_enabled_triggers_and_goes_on(monkeypatch):
    # FAILS WITHOUT THE FIX: Retry CDC opens no dialog, so nothing ever named the trigger
    # that fired on every change the sink applied.
    audit = _trigger("app.orders", name="orders_audit")
    run, reads = _job(monkeypatch, {"app.orders": (audit, _trigger("app.orders", "off", "D"))})
    # One read, of the captured tables.
    assert [names for _session, names in reads] == [["app.orders"]]
    (logged,) = _trigger_events(run)
    assert logged["status"] is ActivityStatus.WARNING
    assert logged["detail"] == trigger_log_detail([audit], writer="cdc", cdc_migration=True)
    assert "orders_audit on app.orders" in logged["detail"] and "off" not in logged["detail"]
    assert len(logged["detail"]) <= _MAX_DETAIL_CHARS
    # A warning only: the Start went on to create the connectors.
    assert run["error"] is None and run["kwargs"]


@pytest.mark.parametrize("found", [
    {},
    {"app.orders": (_trigger("app.orders", "off", "D"), _trigger("app.orders", "r", "R"))},
    OSError("unreachable"),
], ids=["none", "disabled or replica only", "read fails"])
def test_the_job_logs_nothing_else_and_never_refuses(monkeypatch, found):
    run, reads = _job(monkeypatch, found)
    assert len(reads) == 1
    assert _trigger_events(run) == []
    assert run["error"] is None and run["kwargs"]


def test_the_job_reads_after_the_network_type_backstop_and_before_the_postgresql_gate():
    # Decided placement: the read comes after the last network-type refusal and before the
    # PostgreSQL publication/slot backstop, in the job body Start and Retry CDC both run.
    source = inspect.getsource(_cdc_ui._start_cdc_deploy)
    read = source.index("_log_cdc_triggers(session, [t.name for t in tables_for_config])")
    assert source.index("if _network_unread_stop:") < read
    assert read < source.index("_pg_block = _pg_objects_gate_block(")
    # Only there: the dialog reads through _live_trigger_notice, nothing else logs.
    tree = ast.parse(inspect.getsource(_cdc_ui))
    callers = {
        node.name
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        for call in ast.walk(node)
        if isinstance(call, ast.Call) and getattr(call.func, "id", None) == "_read_target_triggers"
    }
    assert callers == {"_live_trigger_notice", "_log_cdc_triggers"}


# ---------------------------------------------------------------------------
# 3. The one seam: _read_target_triggers
# ---------------------------------------------------------------------------


class _Catalog:
    """A target whose trigger catalog holds ``rows`` (TARGET_TRIGGERS_QUERY's shape)."""

    def __init__(self, rows):
        self.rows = rows
        self.executed: list = []
        self.closed: list = []
        self.connects = 0

    def connect(self):
        self.connects += 1
        catalog = self

        class _Cursor:
            def execute(self, statement, params=None):
                catalog.executed.append((statement, params))

            def fetchall(self):
                return list(catalog.rows)

            def close(self):
                catalog.closed.append("cursor")

        class _Connection:
            def cursor(self):
                return _Cursor()

            def close(self):
                catalog.closed.append("connection")

        return _Connection()


_ROWS = [
    ("app", "orders", "orders_audit", "O", _INSERT_OR_UPDATE,
     "CREATE TRIGGER orders_audit AFTER INSERT OR UPDATE ON app.orders FOR EACH ROW "
     "EXECUTE FUNCTION app.audit_fn()", "r"),
    # Same schema, a table not captured: dropped client-side.
    ("app", "notes", "notes_audit", "O", _INSERT_OR_UPDATE, "CREATE TRIGGER notes_audit", "r"),
    ("shop", "items", "items_off", "D", _INSERT_OR_UPDATE, "CREATE TRIGGER items_off", "r"),
]


def test_the_seam_reads_the_trigger_catalog_over_the_sessions_target(monkeypatch):
    catalog = _Catalog(_ROWS)
    sessions: list = []
    monkeypatch.setattr(
        _cdc_ui, "_cdc_fk_connection_factory", lambda s: sessions.append(s) or catalog.connect)
    session = object()
    found = _cdc_ui._read_target_triggers(session, ["app.orders", "shop.items", "app.orders"])
    assert sessions == [session]
    # ONE query over one connection, bound by the captured tables' schemas, closed after.
    assert catalog.connects == 1
    assert catalog.executed == [(TARGET_TRIGGERS_QUERY, {"schemas": ["app", "shop"]})]
    assert catalog.closed == ["cursor", "connection"]
    assert {table: [t.name for t in triggers] for table, triggers in found.items()} == {
        "app.orders": ["orders_audit"], "shop.items": ["items_off"]}
    # No captured table: no connection at all.
    assert _cdc_ui._read_target_triggers(session, []) == {}
    assert catalog.connects == 1


def test_the_job_line_comes_from_the_catalog_read(monkeypatch):
    catalog = _Catalog(_ROWS)
    events: list = []
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: catalog.connect)
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *a, **k: events.append((a[0], k)))
    _cdc_ui._log_cdc_triggers(object(), ["app.orders", "shop.items"])
    ((action, logged),) = events
    assert action == CDC_TRIGGERS_ACTION == "enabled triggers on captured tables"
    assert logged["status"] is ActivityStatus.WARNING
    assert logged["detail"].startswith(
        "1 enabled trigger on a table CDC writes fires on every change the sink applies: "
        "orders_audit on app.orders.")


def test_a_session_with_no_target_makes_no_read_and_no_log(monkeypatch):
    # The real _cdc_fk_connection_factory: no target_config, no connector, no read.
    def _never(*_a, **_k):
        raise AssertionError("nothing may be read without a target")

    events: list = []
    monkeypatch.setattr(target_introspector, "target_triggers", _never)
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda *a, **k: events.append(a))
    session = SimpleNamespace(target_config=None, aws_profile=None)
    assert _cdc_ui._read_target_triggers(session, ["app.orders"]) is None
    assert _cdc_ui._live_trigger_notice(session, ["app.orders"]) is None
    _cdc_ui._log_cdc_triggers(session, ["app.orders"])
    assert events == []


def test_a_read_that_raises_reaches_its_caller(monkeypatch):
    # Unknown is not "no trigger": the seam raises, and each caller decides (the dialog says
    # nothing, the job logs nothing).
    def _down():
        raise OSError("unreachable")

    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: _down)
    with pytest.raises(OSError):
        _cdc_ui._read_target_triggers(object(), ["app.orders"])
    with pytest.raises(OSError):
        _cdc_ui._live_trigger_notice(object(), ["app.orders"])
