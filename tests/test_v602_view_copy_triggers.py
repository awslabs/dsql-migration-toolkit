# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.602: the triggers on a view's lower-case copy are listed before a drop takes them.

Up to v0.1.570 a view was created unquoted, so ``shop.V_Orders`` is on such a target as
``shop.v_orders``. A Replace of the view, and a Drop & reload of a table it reads, drop that
copy with the view (``schema_applier._legacy_folded_view``), and a trigger on it went with it
unlisted: Schema Conversion's dialogs, the Start and Change & reload dialogs and the job's
activity-log line read the triggers of the view's own name only.

Each now asks for the copy's name too, in the same one read. A name that is one of the
source's own views, or a table, is no copy. The copy's CREATE TRIGGER names a relation nothing
re-creates, so a dialog that shows it says to write the view's own name.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.schema_applier import converted_names, drop_object
from dsql_migrator.ui import data_migration as dm
from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg
from dsql_migrator.ui.data_migration._full_load_engine import BatchedTableMigrator
from dsql_migrator.ui.schema_conversion_apply import ApplyMode
from dsql_migrator.ui.trigger_notices import (
    ViewsDroppedWith,
    dropped_notice,
    folded_view_copies,
    keep_view_copies,
    read_triggers_with_views,
    trigger_log_detail,
)

from tests import test_g25_docs as _docs
from tests import test_v596_change_and_reload_triggers as _reload_popup
from tests import test_v596_full_load_trigger_notice as _load_dialog
from tests import test_v596_replace_trigger_disclosure as _replace
from tests import test_v601_k1_view_triggers as _k1
from tests.test_exclusion_dialog import NAMES
from tests.test_v601_k1_view_triggers import _view_trigger

_OWN, _COPY = "shop.V_Orders", "shop.v_orders"
_ON = (
    " A definition on a view's lower-case copy, which an earlier version left, does not run "
    "as it is, because nothing re-creates the copy: after ON, write the view's own name "
    '(shop."V_Orders" for shop.v_orders).'
)


def _on(relation: str, name: str = "v_ii", relkind: str = "v"):
    return dataclasses.replace(_view_trigger(relation, name), relkind=relkind)


# --------------------------------------------------------------------------- #
# 1. Which name is a copy
# --------------------------------------------------------------------------- #


def test_a_copy_is_the_folded_name_of_a_view_with_an_upper_case_letter():
    assert folded_view_copies([_OWN, "shop.v_items"]) == {_COPY: _OWN}
    assert folded_view_copies(["Shop.V"]) == {"shop.v": "Shop.V"}
    # The source's own view of that name, or a table of the migration: no copy.
    assert folded_view_copies([_OWN], own_views=[_OWN, _COPY]) == {}
    assert folded_view_copies([_OWN], tables=[_COPY]) == {}
    # A name without a schema is never read.
    assert folded_view_copies(["V_Orders"]) == {}
    # ASCII only, as PostgreSQL folds an unquoted name.
    assert folded_view_copies(["shop.\u00c9V"]) == {"shop.\u00c9v": "shop.\u00c9V"}


def test_a_name_over_63_bytes_is_compared_as_the_catalog_stores_it():
    # The two source names differ only past byte 63: the lower-case one IS the stored form of
    # the copy, so it is the source's own view.
    long_view = "shop.V_" + "x" * 70
    stored_copy = "shop." + pg_stored_name("v_" + "x" * 70)
    assert folded_view_copies([long_view]) == {stored_copy: long_view}
    assert folded_view_copies([long_view], own_views=["shop.v_" + "x" * 65]) == {}
    text = _k1.replace_triggers_sentence(
        {stored_copy: (_on(stored_copy),)}, views=[stored_copy],
        view_copies={stored_copy: long_view},
    )
    assert f'(shop."{pg_stored_name("V_" + "x" * 70)}" for {stored_copy})' in text


@pytest.mark.parametrize("own", [[_OWN], [_OWN, _COPY]])
def test_the_names_read_are_the_ones_the_drop_takes(monkeypatch, own):
    # Against the real pre-drop: the copy is dropped exactly when it is asked for.
    from dsql_migrator.core import target_introspector

    monkeypatch.setattr(target_introspector, "live_relation_holder",
                        lambda _connection, *_parts: ("VIEW", None))
    ran: list = []

    class _Cursor:
        def execute(self, statement, *_a):
            ran.append(statement if isinstance(statement, str) else statement.as_string(None))

        def close(self):
            pass

    connection = SimpleNamespace(cursor=_Cursor, close=lambda: None, autocommit=True)
    drop_object('CREATE VIEW shop."V_Orders" AS SELECT 1',
                connection_factory=lambda: connection, own_views=converted_names(own, {}).views)
    dropped = any('"v_orders"' in statement for statement in ran)
    assert dropped is bool(folded_view_copies([_OWN], own_views=own))


def test_a_table_of_the_copy_s_name_is_left_out_and_so_is_an_unread_kind():
    # The drop takes a VIEW of that name only. A table's trigger never reaches the list.
    copies = {_COPY: _OWN}
    table, view = _on(_COPY, "audit", relkind="r"), _on(_COPY)
    assert keep_view_copies({_COPY: (table,)}, copies) == {}
    assert keep_view_copies({_COPY: (_view_trigger(_COPY),)}, copies) == {}
    assert keep_view_copies({_COPY: (view,)}, copies) == {_COPY: (view,)}
    # Anything else is left as it is.
    found = {"shop.orders": (table,)}
    assert keep_view_copies(found, copies) is found


# --------------------------------------------------------------------------- #
# 2. Schema Conversion
# --------------------------------------------------------------------------- #


@pytest.fixture
def screen(monkeypatch):
    """The Schema Conversion screen over the view ``shop.V_Orders``."""
    monkeypatch.setattr(_replace, "_VIEW", _OWN)
    return functools.partial(_replace._screen, monkeypatch)


def test_apply_all_lists_the_trigger_on_the_copy(screen):
    # FAILS WITHOUT THE FIX: the read asked for shop.V_Orders only.
    trigger = _on(_COPY)
    s = screen(triggers={_COPY: (trigger,)}, exists=_replace._TABLES + (_OWN,), old_copy=_COPY)
    s.runner()
    s.ui.run_timers()
    assert s.reads == [[*_replace._TABLES, _OWN, _COPY]]  # one read
    detail = _replace._detail(s.ui)
    assert "It also drops the triggers on these views: v_ii on shop.v_orders." in detail
    assert detail.endswith(_ON)
    assert s.ui.codes == [("sql", f"{trigger.definition};")]


@pytest.mark.parametrize("known", ["the copy", "nothing", "no checker"])
def test_a_view_s_replace_lists_the_trigger_on_the_copy(screen, known):
    # FAILS WITHOUT THE FIX. The view itself is not on the target yet; the copy is, whatever
    # the browsed snapshot knows of it: the drop looks it up live.
    kw = {"the copy": {"old_copy": _COPY}, "nothing": {}, "no checker": {"checker": None}}[known]
    s = screen(triggers={_COPY: (_on(_COPY),)}, exists=(), **kw)
    asyncio.run(s.apply_object(_OWN))
    assert s.reads == [[_OWN, _COPY]]
    detail = _replace._detail(s.ui)
    # The copy is a view too, never "these tables".
    assert "It also drops the triggers on these views: v_ii on shop.v_orders." in detail
    assert detail.endswith(_ON)


def test_the_replace_or_skip_choice_lists_the_trigger_on_the_copy(screen):
    trigger = _on(_COPY)
    s = screen(triggers={_COPY: (trigger,)}, exists=(_OWN,), old_copy=_COPY,
               mode=ApplyMode.SKIP_IF_EXISTS)
    asyncio.run(s.apply_object(_OWN))
    assert s.reads == [[_OWN, _COPY]]
    (label,) = [t for t in _replace._dialog_texts(s.ui) if t.startswith("Choose how to apply it.")]
    assert "Replace also drops its trigger v_ii on shop.v_orders" in label
    assert label.endswith(_ON)
    assert s.ui.codes == [("sql", f"{trigger.definition};")]


def test_a_trigger_on_the_view_itself_has_no_word_on_a_copy(screen):
    trigger = _on(_OWN)
    s = screen(triggers={_OWN: (trigger,)}, exists=(_OWN,))
    asyncio.run(s.apply_object(_OWN))
    detail = _replace._detail(s.ui)
    assert "v_ii on shop.V_Orders" in detail and "lower-case copy" not in detail


def test_a_table_of_the_copy_s_name_is_not_listed_by_a_replace(screen):
    s = screen(triggers={_COPY: (_on(_COPY, "audit", relkind="r"),)}, exists=(_OWN,))
    asyncio.run(s.apply_object(_OWN))
    detail = _replace._detail(s.ui)
    assert "audit" not in detail and "trigger" not in detail
    assert s.ui.codes == []


def test_a_lower_case_view_or_a_table_that_does_not_exist_is_still_not_read(monkeypatch):
    s = _replace._screen(monkeypatch, exists=())
    asyncio.run(s.apply_object("shop.orders"))
    asyncio.run(s.apply_object(_replace._VIEW))
    assert s.reads == []


# --------------------------------------------------------------------------- #
# 3. The Full Load dialogs and the job's line
# --------------------------------------------------------------------------- #

_A = "app.a"
_V, _V_COPY = "app.V_a", "app.v_a"
_DDLS = {_V: 'CREATE VIEW app."V_a" AS SELECT id FROM app.a'}
_ON_A = '(app."V_a" for app.v_a).'


def test_the_resolver_gives_the_copy_beside_its_view():
    views = ViewsDroppedWith(_DDLS, exclude=[_A])
    assert views.names() == [_V, _V_COPY] and views([_A]) == [_V, _V_COPY]
    assert views(["app.b"]) == [] and views.copies() == {_V_COPY: _V}
    # The source's own lower-case view, applied or not, is not a copy.
    assert ViewsDroppedWith(_DDLS, own_views=[_V_COPY]).names() == [_V]
    # A trigger on a table of that name is dropped from the read.
    assert read_triggers_with_views(
        lambda names: {_V_COPY: (_on(_V_COPY, relkind="r"),)}, [_A], views) == {}


# Two source views whose names differ only in case, over different tables: one shared copy.
_TWINS = {
    "app.V_a": 'CREATE VIEW app."V_a" AS SELECT id FROM app.b',
    "app.v_A": 'CREATE VIEW app."v_A" AS SELECT id FROM app.a',
}


def test_a_copy_two_views_share_goes_with_a_drop_of_either():
    # FAILS WITHOUT THE FIX: the copy was tied to the first view only.
    views = ViewsDroppedWith(_TWINS, exclude=[_A, "app.b"])
    assert views(["app.b"]) == ["app.V_a", _V_COPY]
    assert views([_A]) == ["app.v_A", _V_COPY]
    assert sorted(views([_A, "app.b"])) == ["app.V_a", "app.v_A", _V_COPY]
    assert views.names().count(_V_COPY) == 1
    found = {_V_COPY: (_on(_V_COPY),)}
    assert read_triggers_with_views(lambda _names: found, [_A], views) == found


def test_the_start_dialog_names_the_view_that_is_dropped_for_a_shared_copy(monkeypatch):
    # FAILS WITHOUT THE FIX: app.v_a's trigger was not listed for a drop of app.a.
    on_copy = _on(_V_COPY)
    ctx = _k1._open_with_views(monkeypatch, _TWINS, triggers=[on_copy], rows=(_A,))
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert '(app."v_A" for app.v_a).' in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", f"{on_copy.definition};")]


def test_the_start_dialog_lists_the_trigger_on_the_copy(monkeypatch):
    # FAILS WITHOUT THE FIX: app.v_a was never read.
    on_copy = _on(_V_COPY)
    ctx = _k1._open_with_views(monkeypatch, _DDLS, triggers=[on_copy], rows=(_A,))
    assert [names for names, _f in ctx.reads] == [[_A, _V, _V_COPY]]
    (radio,) = ctx.ui.radios
    assert "v_ii" not in ctx.ui.visible()  # Append drops nothing
    radio.pick("drop")
    assert "1 trigger is dropped with its view" in ctx.ui.visible()
    assert _ON_A in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", f"{on_copy.definition};")]


@pytest.mark.parametrize("first", [
    {},
    # Another view shares that copy and reads another table: the dropped one is named.
    {"shop.V_U": 'CREATE VIEW shop."V_U" AS SELECT id FROM shop.other'},
])
def test_change_and_reload_lists_the_trigger_on_the_copy(monkeypatch, first):
    # FAILS WITHOUT THE FIX: the popup never asked for shop.v_u.
    on_copy = _on("shop.v_u")
    p = _reload_popup._popup(monkeypatch, triggers={"shop.v_u": (on_copy,)}, open_reload=False)
    base = p.ctx.inputs_fn()
    ddls = {**first, "shop.V_u": 'CREATE VIEW shop."V_u" AS SELECT id FROM shop.u'}
    held = {"inputs": dataclasses.replace(base, view_ddls=ddls, source_views=tuple(ddls))}
    p.ctx.inputs_fn = lambda: held["inputs"]
    dlg.open_exclusion_dialog(p.ui, p.ctx)
    p.ui.click("Change & reload")
    _reload_popup._land(p.ui)
    assert [names for _session, names in p.reads] == [NAMES + [*ddls, "shop.v_u"]]
    mark = len(p.ui.texts)
    p.ui.type_text(_reload_popup._ADD_U)
    shown = "\n".join(p.ui.texts[mark:])
    assert "v_ii on shop.v_u is dropped" in shown
    assert '(shop."V_u" for shop.v_u).' in shown
    # A source view shop.v_u that Schema Conversion does not convert is still the source's.
    held["inputs"] = dataclasses.replace(
        held["inputs"], source_views=(*ddls, "shop.v_u"))
    assert dlg._reload_view_drops(held["inputs"]).names() == list(ddls)


def test_the_screen_hands_its_dialogs_every_view_of_the_source(monkeypatch):
    # FAILS WITHOUT THE WIRING: a source view with no DDL to apply looked like a copy.
    from tests.test_g12_table_set_after_load import _loaded, _screen

    with pytest.MonkeyPatch.context() as mp:
        s = _screen(mp, job=_loaded(), selected=[_A, "app.b"])
        evaluation = s.evals.get_or_create("s1")
        evaluation.set_result(dataclasses.replace(
            evaluation.result,
            inventory=evaluation.result.inventory.model_copy(update={"views": [
                ViewDef(name=_V, definition="select `a`.`id` AS `id` from `app`.`a`"),
                ViewDef(name=_V_COPY, definition=""),
            ]}),
        ))
        step: dict = {}
        mp.setattr(dm, "_render_full_load_step", lambda *_a, **kw: step.update(kw))
        s.content(lambda: None)
    assert _V_COPY not in step["dependent_views"]().copies()


def _line(monkeypatch, found, *, views=(_V,), tables=()):
    table = "app.orders"
    inputs = dataclasses.replace(
        _k1._inputs(replace_tables=frozenset({table}),
                    dependent_view_ddls={_V: f'CREATE VIEW app."V_a" AS SELECT id FROM {table}'}),
        inventory=SourceInventory(views=[ViewDef(name=name) for name in views],
                                  tables=[TableDef(name=name) for name in tables]),
    )
    return _k1._line(monkeypatch, inputs, BatchedTableMigrator(inputs), found)


def test_the_job_line_names_the_trigger_on_the_copy(monkeypatch):
    # FAILS WITHOUT THE FIX: the job dropped app.v_a and its trigger without a line.
    events, reads = _line(monkeypatch, [_on(_V_COPY)])
    assert reads == [["app.orders", _V, _V_COPY]]
    ((_action, kw),) = events
    # FAILS WITHOUT THE FIX: only "Re-create it after the load", on a view that is gone.
    assert kw["detail"].endswith(
        "v_ii on app.v_a. Re-create it after the load. A view's lower-case copy, which an "
        "earlier version left, is not re-created: create its trigger on the view's own name "
        '(app."V_a" for app.v_a).'
    )
    # A trigger on the view itself: the line is unchanged.
    ((_action, kw),) = _line(monkeypatch, [_on(_V)])[0]
    assert kw["detail"].endswith("v_ii on app.V_a. Re-create it after the load.")


def test_the_job_line_caps_the_copies_it_names():
    copies = {f"app.v_{i}": f"app.V_{i}" for i in range(8)}
    detail = trigger_log_detail([], writer="load", cdc_migration=False,
                                dropped_on_views=[_on(name) for name in copies],
                                view_copies=copies)
    assert 'app."V_5" for app.v_5 and 2 more).' in detail and 'app."V_6"' not in detail


def test_the_job_line_leaves_out_a_table_a_source_view_and_a_migrated_table(monkeypatch):
    assert _line(monkeypatch, [_on(_V_COPY, relkind="r")])[0] == []
    for own in ({"views": (_V, _V_COPY)}, {"tables": (_V_COPY,)}):
        events, reads = _line(monkeypatch, [_on(_V_COPY)], **own)
        assert events == [] and reads == [["app.orders", _V]]


def test_the_sentence_names_each_copy_and_caps_the_list():
    copies = {f"app.v_{i}": f"app.V_{i}" for i in range(8)}
    _header, body, _ddl = dropped_notice(
        [], on_views=[_on(name) for name in copies], cdc_migration=False, view_copies=copies)
    assert 'app."V_5" for app.v_5 and 2 more).' in body and 'app."V_6"' not in body


# --------------------------------------------------------------------------- #
# 4. The manual (en, ko, ja)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(("lang", "after_on"), [
    ("en", "write the view's own name after `ON`"),
    ("ko", "`ON` 뒤에 뷰의 원래 이름을 쓰세요"),
    ("ja", "`ON` の後にビュー本来の名前を書いてください"),
])
def test_the_manual_says_the_copy_s_triggers_are_listed(lang, after_on):
    replace = _docs._page(lang, "02-evaluation-and-schema-conversion.md")
    assert _docs._has(lang, replace, after_on)
    assert "`shop.v_orders`" in replace and '`shop."V_Orders"`' in replace
    load = _docs._page(lang, "03-full-load.md")
    section = load.split(_docs._flat(lang, "## 3.4"), 1)[1].split(_docs._flat(lang, "## 3.5"), 1)[0]
    assert "v0.1.570" in section
