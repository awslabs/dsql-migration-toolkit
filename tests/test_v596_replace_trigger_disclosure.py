# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 5: Schema Conversion's REPLACE confirmations name the target triggers their
``DROP TABLE`` takes, with the ``CREATE TRIGGER`` of each.

Aurora DSQL drops a table's triggers with the table, and nothing re-creates them. Apply all
and Retry failed in REPLACE mode, an object's Replace (REPLACE mode or an edited object) and
its Replace / Skip choice therefore read the target's triggers on the tables they drop,
fresh, just before the dialog opens: only ``replace_table_names`` (no "(the old copy of …)"
label; v0.1.601, deliberate update: and the set's views, ``replace_view_names``, whose
``DROP VIEW`` takes their triggers -- this read no view before), not for an object the
target is known not to hold (an unknown existence is read), off the event loop, signed
with the session's AWS profile. The dialog opens
through the client captured before the read (a client gone meanwhile gets no dialog, and
nothing is applied); while Apply all's read runs an ongoing notification says so and a
second click is dropped, and its confirm applies exactly the objects the dialog named.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import asyncio
import sys
import types

import pytest

from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    ViewDef,
)
from dsql_migrator.core.target_introspector import TargetTrigger
# Loaded before a test swaps NiceGUI for its double: the dialogs import the Full Load
# module's SQL-box classes function-locally.
from dsql_migrator.ui.data_migration import _full_load_ui  # noqa: F401
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.schema_conversion_apply import (
    ApplyMode,
    ApplyOutcome,
    replace_confirmation_message,
)
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.trigger_notices import (
    DISABLED_RECREATED_SENTENCE,
    conflict_triggers_sentence,
)

from tests.test_ui_data_migration import _ScreenUi

# pg_trigger.tgtype of a row-level AFTER INSERT OR UPDATE trigger: ROW 1 | INSERT 4 | UPDATE 16.
_AFTER_INSERT_OR_UPDATE = 1 | 4 | 16
_UNREAD = (
    " Any trigger on a replaced table is dropped with it (the target's triggers could not be "
    "read)."
)
# v0.1.601: the sentence when the REPLACE drops a view too.
_UNREAD_WITH_VIEWS = (
    " Any trigger on a replaced table or view is dropped with it (the target's triggers could "
    "not be read)."
)
_CONFLICT_UNREAD = (
    " Any trigger on it is dropped with it (the target's triggers could not be read)."
)
_CONFLICT_BASE = (
    "Choose how to apply it. Replace drops and recreates the object (destructive — any data "
    "in it is lost); Skip leaves the existing object unchanged."
)


def _trigger(table="shop.orders", name="orders_audit", enabled="O"):
    schema, _dot, relname = table.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled,
        tgtype=_AFTER_INSERT_OR_UPDATE,
        definition=(
            f"CREATE TRIGGER {name} AFTER INSERT OR UPDATE ON {table} FOR EACH ROW "
            "EXECUTE FUNCTION shop.audit_fn()"
        ),
    )


# --------------------------------------------------------------------------- #
# The texts (NiceGUI-free)
# --------------------------------------------------------------------------- #


def test_the_message_is_byte_identical_without_a_trigger_read_or_a_trigger():
    # Pinned against the text before v0.1.596 (tests/test_schema_conversion_apply.py).
    before = (
        "Replace will drop and recreate these existing target objects: app.orders. This is "
        "destructive and cannot be undone."
    )
    assert replace_confirmation_message(["app.orders"], []) == before
    assert replace_confirmation_message(["app.orders"], [], triggers={}) == before
    fk = replace_confirmation_message(["app.orders"], [("app.items", "fk_order")])
    assert replace_confirmation_message(
        ["app.orders"], [("app.items", "fk_order")], triggers={}
    ) == fk


def test_the_message_names_the_triggers_the_drop_takes_after_the_foreign_keys():
    # FAILS WITHOUT THE FIX: replace_confirmation_message took no triggers, and the dialog
    # never said DROP TABLE takes the table's triggers with it.
    fk = replace_confirmation_message(["shop.orders"], [("shop.items", "fk_order")])
    text = replace_confirmation_message(
        ["shop.orders"], [("shop.items", "fk_order")],
        triggers={"shop.orders": (_trigger(),)},
    )
    assert text.startswith(fk + " It also drops the triggers on these tables: ")
    assert "It also drops the triggers on these tables: orders_audit on shop.orders." in text
    assert "nothing re-creates the triggers: copy their definitions below" in text
    assert "(for a CDC migration, at cut over, after the final drain)" in text
    assert DISABLED_RECREATED_SENTENCE not in text


def test_the_message_says_any_trigger_is_dropped_when_the_read_failed():
    assert replace_confirmation_message(["shop.orders"], [], triggers=None) == (
        replace_confirmation_message(["shop.orders"], []) + _UNREAD
    )


def test_a_disabled_or_replica_only_trigger_adds_the_created_enabled_sentence():
    for state, mark in (("D", "(disabled)"), ("R", "(replica only)")):
        text = replace_confirmation_message(
            ["shop.orders"], triggers={"shop.orders": (_trigger(enabled=state),)}
        )
        assert f"orders_audit on shop.orders {mark}" in text
        assert text.endswith(DISABLED_RECREATED_SENTENCE)
        sentence = conflict_triggers_sentence({"shop.orders": (_trigger(enabled=state),)})
        assert f"orders_audit on shop.orders {mark}" in sentence
        assert sentence.endswith(DISABLED_RECREATED_SENTENCE)


def test_the_conflict_sentence_for_one_many_none_and_an_unread_target():
    assert conflict_triggers_sentence({}) == ""
    assert conflict_triggers_sentence(None) == _CONFLICT_UNREAD
    assert conflict_triggers_sentence({"shop.orders": (_trigger(),)}) == (
        " Replace also drops its trigger orders_audit on shop.orders (its function is kept), "
        "and nothing re-creates it: copy its definition below and run it after the data load "
        "(for a CDC migration, at cut over, after the final drain)."
    )
    many = conflict_triggers_sentence(
        {"shop.orders": (_trigger(), _trigger(name="orders_touch"))}
    )
    assert many.startswith(
        " Replace also drops its triggers orders_audit on shop.orders and orders_touch on "
        "shop.orders (their functions are kept), and nothing re-creates them: copy their "
        "definitions below and run them after the data load"
    )


# --------------------------------------------------------------------------- #
# The screen
# --------------------------------------------------------------------------- #


class _Client:
    """``nicegui.context.client``: entering it fails once the client is gone."""

    def __init__(self):
        self.gone = False

    def __enter__(self):
        if self.gone:
            raise RuntimeError("The client this element belongs to has been deleted.")
        return self

    def __exit__(self, *exc):
        return False


class _Ui(_ScreenUi):
    """The screen double, plus the timers, each ``ui.code`` and each dialog opened."""

    class _Dialog(_ScreenUi._El):
        def open(self, *_a, **_k):
            # Where its content starts: the texts drawn since it was created.
            self._ui.dialogs.append(self.at)
            return self

    class _Note(_ScreenUi._El):
        def dismiss(self, *_a, **_k):
            self.dismissed = True

    def __init__(self):
        super().__init__()
        self.timers: list = []
        self.codes: list = []
        self.dialogs: list = []
        self.notifications: list = []

    def notification(self, message="", *_a, **kwargs):
        note = self._Note(self)
        note.message, note.kwargs, note.dismissed = str(message), kwargs, False
        self.notifications.append(note)
        return note

    def timer(self, interval, callback, *_a, once=False, **_k):
        self.timers.append((interval, callback, once))
        return self._El(self)

    def code(self, content="", *_a, language=None, **_k):
        self.codes.append((language, str(content)))
        return self._El(self)

    def dialog(self, *_a, **_k):
        dialog = self._Dialog(self)
        dialog.at = len(self.texts)
        return dialog

    def run_timers(self):
        timers, self.timers = self.timers, []
        for _interval, callback, _once in timers:
            asyncio.run(callback())

    def click(self, text):
        (button,) = [b for b in self.buttons if b.text == text][-1:]
        result = button.on_click()
        if asyncio.iscoroutine(result):
            asyncio.run(result)


class _Exists:
    def __init__(self, names, old_copy=None):
        self.names = set(names)
        self._old_copy = old_copy

    def object_exists(self, name):
        return name in self.names

    def old_view_copy(self, name):
        return self._old_copy if name == _VIEW else None


class _Applier:
    def __init__(self):
        self.calls: list = []

    def apply_object(self, object_name, ddls, on_conflict):
        self.calls.append((object_name, on_conflict))
        return ApplyOutcome.CREATED


class _Jobs(JobManager):
    """Records the apply job instead of running it."""

    def __init__(self):
        super().__init__()
        self.works: list = []

    def submit(self, work, *a, **k):
        self.works.append(work)
        return "job-1"


_TABLES = ("shop.orders", "shop.items")
_VIEW = "shop.v_orders"


_INJECTED = object()


def _screen(
    monkeypatch, *, triggers=None, exists=_TABLES, mode=ApplyMode.REPLACE, reader=True,
    results=None, gone_on_read=False, old_copy=None, checker=_INJECTED, on_replaced=None,
):
    """The real Schema Conversion screen over ``shop.orders``, ``shop.items`` and the view
    ``shop.v_orders``, all generated; ``exists`` exist on the target (``old_copy``: the
    view's lower-case copy an earlier version left), and ``results`` are the last apply's.
    Its trigger read is faked to answer ``triggers`` (an exception instance: it raises
    that; only the tables asked about are answered), and recorded; ``reader=False`` leaves the default reader, and ``gone_on_read``
    has the client go away while the read runs. ``checker`` replaces the existence checker
    built from ``exists``; ``None`` leaves none (no target snapshot either)."""
    client = _Client()

    class _Run:
        @staticmethod
        async def io_bound(fn, *a, **k):
            return fn(*a, **k)

    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui
    fake.run = _Run
    fake.context = types.SimpleNamespace(client=client)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    reads: list = []

    def _read(names):
        reads.append(list(names))
        if gone_on_read:
            client.gone = True
        if isinstance(triggers, BaseException):
            raise triggers
        # As the real read: only the tables asked about.
        return {table: found for table, found in (triggers or {}).items() if table in names}

    store, eval_store, conv_store = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
    session = store.get_or_create("s1")
    session.set_source(SourceConnectionConfig(host="a.example", port=3306, database="shop"), None)
    session.set_target(
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1")
    )
    tables = [
        TableDef(
            name=name,
            columns=[
                ColumnDef(name="id", mysql_type="int", nullable=False),
                ColumnDef(name="note", mysql_type="varchar(20)", nullable=True),
            ],
            primary_key=["id"],
        )
        for name in _TABLES
    ]
    view = ViewDef(
        name=_VIEW, definition="select `shop`.`orders`.`id` AS `id` from `shop`.`orders`"
    )
    inventory = SourceInventory(tables=tables, views=[view])
    eval_store.get_or_create("s1").set_result(EvaluationResult(
        inventory=inventory, assessment=AssessmentReport.from_items([]),
        target_inventory=None if checker is None else TargetInventory(schemas=[]),
        target_conflicts=[],
        source_label="MySQL 8.0.39 at a.example:3306/shop",
        target_endpoint="c.dsql.us-east-1.on.aws",
    ))
    conv_state = conv_store.get_or_create("s1")
    conv_state.generated_node_ids = [f"{sc.TABLE_PREFIX}{name}" for name in _TABLES] + [
        f"{sc.VIEW_PREFIX}{_VIEW}"
    ]
    conv_state.apply_mode = mode
    if results is not None:
        conv_state.set_apply_results(results)
    captured: dict = {}
    monkeypatch.setattr(sc, "_render_browser_and_preview", lambda *a, **k: captured.update(k))
    monkeypatch.setattr(
        sc, "_render_apply_results",
        lambda *a, on_retry_failed=None, **k: captured.update(retry_failed=on_retry_failed),
    )
    applier = _Applier()
    jobs = _Jobs()
    content, runner = sc.build_schema_conversion_screen(
        store, "s1", job_manager=jobs, eval_store=eval_store, conv_store=conv_store,
        applier_factory=lambda _config: applier,
        existence_checker=_Exists(exists, old_copy) if checker is _INJECTED else checker,
        **({"target_trigger_reader": _read} if reader else {}),
        on_target_tables_replaced=on_replaced,
    )
    content(lambda: None)
    return types.SimpleNamespace(
        ui=ui, client=client, reads=reads, runner=runner, session=session,
        conv_state=conv_state, applier=applier, jobs=jobs,
        apply_object=captured["on_apply_object"], retry_failed=captured.get("retry_failed"),
        browser=captured,
    )


def _dialog_texts(ui) -> list:
    (at,) = ui.dialogs
    return ui.texts[at:]


def _detail(ui) -> str:
    (body,) = [t for t in _dialog_texts(ui) if t.startswith("Replace will drop")]
    return body


def test_apply_all_names_the_triggers_its_drop_takes_with_their_create_trigger(monkeypatch):
    # FAILS WITHOUT THE FIX: the dialog opened at once, listing the tables only, and the
    # triggers DROP TABLE takes with them were never named.
    s = _screen(
        monkeypatch, triggers={"shop.orders": (_trigger(),)}, exists=_TABLES + (_VIEW,),
        old_copy="shop.v_orders_old",
    )
    s.runner()
    assert s.ui.dialogs == []  # the read runs first, off the event loop
    s.ui.run_timers()
    # ONE read, over the tables and (v0.1.601, deliberate update) the view the REPLACE
    # drops: not the old copy's label.
    assert s.reads == [list(_TABLES) + [_VIEW]]
    detail = _detail(s.ui)
    assert detail.startswith(
        "Replace will drop and recreate these existing target objects: shop.items, "
        "shop.orders, shop.v_orders, shop.v_orders_old (the old copy of shop.v_orders). "
    )
    assert "It also drops the triggers on these tables: orders_audit on shop.orders." in detail
    assert s.ui.codes == [("sql", f"{_trigger().definition};")]
    assert "This cannot be undone" in _dialog_texts(s.ui)
    # The confirm still submits the REPLACE.
    s.ui.click("Confirm replace")
    assert len(s.jobs.works) == 1


def test_retry_failed_reads_only_the_failed_tables(monkeypatch):
    from dsql_migrator.ui.schema_conversion_apply import ObjectApplyResult, ObjectApplyStatus

    s = _screen(
        monkeypatch, triggers={"shop.items": (_trigger("shop.items", "items_audit"),)},
        results=[
            ObjectApplyResult(object_name="shop.items", status=ObjectApplyStatus.FAILED),
            ObjectApplyResult(object_name="shop.orders", status=ObjectApplyStatus.CREATED),
        ],
    )
    s.retry_failed()
    s.ui.run_timers()
    assert s.reads == [["shop.items"]]
    detail = _detail(s.ui)
    assert "these existing target objects: shop.items." in detail
    assert "items_audit on shop.items" in detail


def test_a_failed_read_still_opens_the_dialog_with_the_generic_sentence(monkeypatch):
    s = _screen(monkeypatch, triggers=RuntimeError("connection refused"))
    s.runner()
    s.ui.run_timers()
    # v0.1.601, deliberate update: the set replaces a view too, so the sentence names views.
    assert _detail(s.ui).endswith(_UNREAD_WITH_VIEWS)
    assert s.ui.codes == []
    # Tables only: the v0.1.596 sentence.
    s = _screen(monkeypatch, triggers=RuntimeError("connection refused"))
    s.conv_state.generated_node_ids = [f"{sc.TABLE_PREFIX}{name}" for name in _TABLES]
    s.runner()
    s.ui.run_timers()
    assert _detail(s.ui).endswith(_UNREAD)


def test_no_trigger_leaves_the_dialog_unchanged(monkeypatch):
    s = _screen(monkeypatch, triggers={})
    s.runner()
    s.ui.run_timers()
    assert _detail(s.ui) == replace_confirmation_message(list(_TABLES), [])
    assert s.ui.codes == []


def test_a_second_apply_all_click_while_the_read_runs_is_dropped(monkeypatch):
    # FAILS WITHOUT THE FIX (busy flag): each click opened its own dialog.
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)})
    s.runner()
    s.runner()
    assert len(s.ui.timers) == 1
    s.ui.run_timers()
    assert len(s.ui.dialogs) == 1 and len(s.reads) == 1
    # Released once the read landed: the next click reads again.
    s.runner()
    assert len(s.ui.timers) == 1


def test_apply_all_says_the_read_is_running_until_the_dialog_opens(monkeypatch):
    # FAILS WITHOUT THE FIX: nothing on screen changed while the read ran, and a click
    # meanwhile was dropped without a word.
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)})
    s.runner()
    (note,) = s.ui.notifications
    # v0.1.601, deliberate update: the scope replaces the view too, so the note names views.
    assert note.message == (
        "Checking the target for triggers on the tables and views this replace drops; the "
        "confirmation opens next"
    )
    assert note.kwargs["type"] == "ongoing" and note.kwargs["timeout"] is None
    assert note.dismissed is False and s.ui.dialogs == []
    s.runner()  # dropped: the notification already shows the read is running
    assert len(s.ui.notifications) == 1
    s.ui.run_timers()
    assert note.dismissed is True and len(s.ui.dialogs) == 1


def test_apply_all_of_views_only_reads_the_views_since_v0_1_601(monkeypatch):
    # DELIBERATE v0.1.601 REWRITE (was test_apply_all_of_views_only_reads_nothing_and_shows_
    # no_notification): DROP VIEW takes a view's triggers, so a REPLACE of views only reads
    # them too, with the notification naming views; with none found the dialog is unchanged.
    s = _screen(monkeypatch, exists=(_VIEW,))
    s.conv_state.generated_node_ids = [f"{sc.VIEW_PREFIX}{_VIEW}"]
    s.runner()
    s.ui.run_timers()
    assert s.reads == [[_VIEW]]
    (note,) = s.ui.notifications
    assert note.message.startswith("Checking the target for triggers on the views this")
    assert note.dismissed is True and len(s.ui.dialogs) == 1
    assert _detail(s.ui) == replace_confirmation_message([_VIEW], [])


def test_a_failed_read_dismisses_the_notification_too(monkeypatch):
    s = _screen(monkeypatch, triggers=RuntimeError("connection refused"))
    s.runner()
    s.ui.run_timers()
    (note,) = s.ui.notifications
    # v0.1.601: the scope replaces a view too (see _UNREAD_WITH_VIEWS).
    assert note.dismissed is True and _detail(s.ui).endswith(_UNREAD_WITH_VIEWS)


def test_confirm_applies_exactly_the_objects_the_dialog_named(monkeypatch):
    # FAILS WITHOUT THE FIX: the confirm re-read the selection, so an object generated
    # while the trigger read ran was dropped and recreated (rows and triggers) unnamed.
    s = _screen(
        monkeypatch,
        triggers={
            "shop.orders": (_trigger(),),
            "shop.items": (_trigger("shop.items", "items_audit"),),
        },
    )
    s.conv_state.generated_node_ids = [f"{sc.TABLE_PREFIX}shop.orders"]
    s.runner()
    # Re-generated with both tables (and the view) before the read lands.
    s.conv_state.generated_node_ids = [f"{sc.TABLE_PREFIX}{name}" for name in _TABLES] + [
        f"{sc.VIEW_PREFIX}{_VIEW}"
    ]
    s.ui.run_timers()
    assert s.reads == [["shop.orders"]]
    detail = _detail(s.ui)
    assert "these existing target objects: shop.orders." in detail
    assert "items_audit" not in detail
    s.ui.click("Confirm replace")
    (work,) = s.jobs.works
    work(types.SimpleNamespace(heartbeat=lambda: None))
    assert s.applier.calls == [("shop.orders", ApplyMode.REPLACE)]


def test_a_retry_confirm_applies_only_the_failed_objects_it_named(monkeypatch):
    from dsql_migrator.ui.schema_conversion_apply import ObjectApplyResult, ObjectApplyStatus

    s = _screen(
        monkeypatch,
        results=[
            ObjectApplyResult(object_name="shop.items", status=ObjectApplyStatus.FAILED),
            ObjectApplyResult(object_name="shop.orders", status=ObjectApplyStatus.CREATED),
        ],
    )
    s.retry_failed()
    s.ui.run_timers()
    s.ui.click("Confirm replace")
    (work,) = s.jobs.works
    work(types.SimpleNamespace(heartbeat=lambda: None))
    assert s.applier.calls == [("shop.items", ApplyMode.REPLACE)]


def test_a_client_gone_during_the_apply_all_read_gets_no_dialog_and_nothing_applies(monkeypatch):
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)})
    s.runner()
    s.client.gone = True
    s.ui.run_timers()
    assert s.ui.dialogs == [] and s.jobs.works == []
    assert s.conv_state.replace_confirmed is False
    # The flag is released, so a later click on a live client opens the dialog.
    s.client.gone = False
    s.runner()
    s.ui.run_timers()
    assert len(s.ui.dialogs) == 1


def test_the_conflict_dialog_names_the_trigger_replace_drops(monkeypatch):
    # FAILS WITHOUT THE FIX: the Replace / Skip choice said only that any data is lost.
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)}, mode=ApplyMode.SKIP_IF_EXISTS)
    asyncio.run(s.apply_object("shop.orders"))
    assert s.reads == [["shop.orders"]]
    texts = _dialog_texts(s.ui)
    assert "'shop.orders' already exists on the target" in texts
    (label,) = [t for t in texts if t.startswith("Choose how to apply it.")]
    assert label == _CONFLICT_BASE + conflict_triggers_sentence({"shop.orders": (_trigger(),)})
    assert s.ui.codes == [("sql", f"{_trigger().definition};")]
    # Replace still applies it.
    s.ui.click("Replace")
    assert s.applier.calls == [("shop.orders", ApplyMode.REPLACE)]


def test_the_conflict_dialog_label_is_unchanged_without_a_trigger_and_says_so_when_unread(
    monkeypatch,
):
    s = _screen(monkeypatch, triggers={}, mode=ApplyMode.SKIP_IF_EXISTS)
    asyncio.run(s.apply_object("shop.orders"))
    assert _CONFLICT_BASE in _dialog_texts(s.ui) and s.ui.codes == []
    s = _screen(monkeypatch, triggers=RuntimeError("timeout"), mode=ApplyMode.SKIP_IF_EXISTS)
    asyncio.run(s.apply_object("shop.orders"))
    assert _CONFLICT_BASE + _CONFLICT_UNREAD in _dialog_texts(s.ui) and s.ui.codes == []


def test_an_objects_replace_names_its_triggers(monkeypatch):
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)})
    asyncio.run(s.apply_object("shop.orders"))
    assert s.reads == [["shop.orders"]]
    assert _detail(s.ui) == replace_confirmation_message(
        ["shop.orders"], [], triggers={"shop.orders": (_trigger(),)}
    )
    assert s.ui.codes == [("sql", f"{_trigger().definition};")]
    s.ui.click("Confirm replace")
    assert s.applier.calls == [("shop.orders", ApplyMode.REPLACE)]


@pytest.mark.parametrize("exists", [True, False])
def test_an_edited_objects_replace_reads_only_when_it_exists(monkeypatch, exists):
    # An edited object goes through the REPLACE confirmation in SKIP mode too. When it does
    # not exist there is nothing to drop, so nothing is read.
    found = {"shop.orders": (_trigger(),)}
    s = _screen(monkeypatch, triggers=found, exists=_TABLES if exists else (),
                mode=ApplyMode.SKIP_IF_EXISTS)
    s.conv_state.set_edited_target_ddl(
        "shop.orders", 'CREATE TABLE "shop"."orders" ("id" BIGINT NOT NULL, PRIMARY KEY ("id"));'
    )
    asyncio.run(s.apply_object("shop.orders"))
    if exists:
        assert s.reads == [["shop.orders"]]
        assert _detail(s.ui) == replace_confirmation_message(["shop.orders"], [], triggers=found)
    else:
        assert s.reads == []
        assert _detail(s.ui) == replace_confirmation_message([], [])


class _RaisingExists:
    def object_exists(self, name):
        raise RuntimeError("the target snapshot could not be read")


@pytest.mark.parametrize("checker", [None, _RaisingExists()], ids=["no-checker", "raising"])
def test_an_objects_replace_reads_when_its_existence_is_unknown(monkeypatch, checker):
    # FAILS WITHOUT THE FIX: an unknown existence counted as missing, so nothing was read
    # and DROP TABLE IF EXISTS took the table's trigger unnamed (Apply all read it).
    found = {"shop.orders": (_trigger(),)}
    s = _screen(monkeypatch, triggers=found, checker=checker)
    asyncio.run(s.apply_object("shop.orders"))
    assert s.reads == [["shop.orders"]]
    detail = _detail(s.ui)
    assert detail == replace_confirmation_message([], [], triggers=found)
    assert "orders_audit on shop.orders" in detail
    assert s.ui.codes == [("sql", f"{_trigger().definition};")]


def test_an_unknown_existence_with_an_unread_target_says_any_trigger_is_dropped(monkeypatch):
    s = _screen(monkeypatch, triggers=RuntimeError("timeout"), checker=None)
    asyncio.run(s.apply_object("shop.orders"))
    assert _detail(s.ui) == replace_confirmation_message([], [], triggers=None)
    assert _detail(s.ui).endswith(_UNREAD)


def test_a_view_reads_its_own_triggers_since_v0_1_601(monkeypatch):
    # DELIBERATE v0.1.601 REWRITE (was test_a_view_reads_nothing): a view's Replace is DROP
    # VIEW + CREATE VIEW, which takes the view's triggers, so it reads the view (only: a
    # table's trigger is not its own) and the dialog, with none on it, is unchanged.
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)}, exists=(_VIEW,))
    asyncio.run(s.apply_object(_VIEW))
    assert s.reads == [[_VIEW]]
    assert _detail(s.ui) == replace_confirmation_message([_VIEW], [])


@pytest.mark.parametrize("mode", [ApplyMode.REPLACE, ApplyMode.SKIP_IF_EXISTS])
def test_a_client_gone_during_an_objects_read_gets_no_dialog_and_nothing_applies(
    monkeypatch, mode
):
    s = _screen(monkeypatch, triggers={"shop.orders": (_trigger(),)}, mode=mode, gone_on_read=True)
    asyncio.run(s.apply_object("shop.orders"))
    assert s.reads == [["shop.orders"]]
    assert s.ui.dialogs == [] and s.applier.calls == []


def test_the_default_reader_signs_with_the_sessions_aws_profile(monkeypatch):
    from dsql_migrator.core import target_connection

    built: list = []

    class _Connector:
        def __init__(self, config, aws_profile=None):
            built.append((config, aws_profile))

        def connect(self):
            raise AssertionError("the read is faked")

    asked: list = []

    def _target_triggers(names, *, connection_factory):
        asked.append((list(names), connection_factory))
        return {"shop.orders": (_trigger(),)}

    monkeypatch.setattr(target_connection, "DsqlConnector", _Connector)
    monkeypatch.setattr(sc, "target_triggers", _target_triggers)
    s = _screen(monkeypatch, reader=False)
    s.session.set_aws_profile("migration-profile")
    s.runner()
    s.ui.run_timers()
    ((config, profile),) = built
    assert config is s.session.target_config and profile == "migration-profile"
    ((names, factory),) = asked
    # v0.1.601: and the view the REPLACE drops, in the same read.
    assert names == list(_TABLES) + [_VIEW] and factory.__func__ is _Connector.connect
    assert "orders_audit on shop.orders" in _detail(s.ui)


def test_the_default_reader_reads_nothing_without_a_target(monkeypatch):
    def _never(*_a, **_k):
        raise AssertionError("no target: nothing to read")

    monkeypatch.setattr(sc, "target_triggers", _never)
    s = _screen(monkeypatch, reader=False)
    s.session.target_config = None
    s.runner()
    s.ui.run_timers()
    # No sentence: the message is the one without a read.
    assert _detail(s.ui) == replace_confirmation_message(list(_TABLES), [])
