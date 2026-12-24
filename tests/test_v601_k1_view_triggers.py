# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.601 K1: a trigger on a view that a Replace or a Drop & reload drops and re-creates is
listed, with its ``CREATE TRIGGER``, wherever the triggers on the dropped tables are.

Aurora DSQL accepts a trigger on a view (an ``INSTEAD OF`` one, say), and ``DROP VIEW`` takes
it with the view, with nothing to re-create it (verified live). Schema Conversion's Replace
drops and re-creates every view of its apply set, and a Drop & reload (the Full Load dialog,
Change & reload) drops and re-creates the views that read a table it drops. v0.1.596 read and
listed the triggers on the dropped tables only; now the same one catalog read also asks for
those views, and their triggers are listed beside the tables' ("their tables and views"):

* Schema Conversion: Apply all / Retry failed in REPLACE mode, an object's Replace and its
  Replace / Skip choice read the apply set's views too (``replace_view_names``).
* The Full Load dialog: the probe also reads the views that read a load table
  (``dependent_views``, resolved from the applied view DDLs), and the dropped-trigger notice
  lists the triggers on the views of the tables the run drops. Append lists nothing for a
  view (an append drops no table, so no view).
* Change & reload: the popup's one read also asks for the views of the tables it may drop,
  and its notice lists those of the tables its drop card names.
* The Full Load job's activity-log line names them too, read before any foreign key or view
  is pre-dropped.

The tool still creates no trigger. Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import sys
from types import SimpleNamespace

import pytest

from dsql_migrator.core import column_exclusion
from dsql_migrator.core.models import (
    SourceConnectionConfig,
    SourceInventory,
    TargetConnectionConfig,
    ViewDef,
)
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui import data_migration as dm
from dsql_migrator.ui import schema_conversion as sc
from dsql_migrator.ui import trigger_notices
from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg
from dsql_migrator.ui.data_migration import _full_load_engine as engine_mod
from dsql_migrator.ui.data_migration import _full_load_ui as fl
from dsql_migrator.ui.data_migration._full_load_engine import (
    FULL_LOAD_TRIGGERS_ACTION,
    BatchedTableMigrator,
    DataMigrationInputs,
    _log_full_load_triggers,
)
from dsql_migrator.ui.schema_conversion_apply import (
    ApplyMode,
    ApplyObject,
    replace_confirmation_message,
    replace_table_names,
    replace_view_names,
)
from dsql_migrator.ui.trigger_notices import (
    ViewsDroppedWith,
    dropped_notice,
    read_triggers_with_views,
    replace_triggers_sentence,
    trigger_log_detail,
    view_names,
    views_dropped_with,
)

from tests import test_g25_docs as _docs
from tests import test_v596_change_and_reload_triggers as _reload_popup
from tests import test_v596_full_load_trigger_notice as _load_dialog
from tests import test_v596_replace_trigger_disclosure as _replace
from tests.test_exclusion_dialog import NAMES
from tests.test_v596_full_load_trigger_notice import header_run  # noqa: F401

# pg_trigger.tgtype of a row-level INSTEAD OF INSERT trigger: ROW 1 | INSERT 4 | INSTEAD 64.
_INSTEAD_OF_INSERT = 1 | 4 | 64


def _view_trigger(view: str, name: str = "v_ii", enabled: str = "O") -> TargetTrigger:
    """An INSTEAD OF INSERT row trigger on ``view``, as Aurora DSQL's catalog returns it."""
    schema, _dot, relname = view.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled, tgtype=_INSTEAD_OF_INSERT,
        definition=(
            f"CREATE TRIGGER {name} INSTEAD OF INSERT ON {view} FOR EACH ROW "
            f"EXECUTE FUNCTION {schema}.v_fn()"
        ),
    )


# --------------------------------------------------------------------------- #
# 1. The texts and the names (NiceGUI-free)
# --------------------------------------------------------------------------- #


def test_the_dropped_notice_names_a_view_s_trigger_as_dropped_with_its_view():
    header, body, definitions = dropped_notice(
        (), cdc_migration=False, on_views=[_view_trigger("app.v_a")]
    )
    assert header == "1 trigger is dropped with its view"
    assert body.startswith(
        "v_ii on app.v_a is dropped when this load recreates its view, and nothing "
        "re-creates it (its function is kept)."
    )
    assert definitions == f"{_view_trigger('app.v_a').definition};"


def test_the_dropped_notice_says_tables_and_views_when_it_lists_both():
    table = _load_dialog._trigger()
    header, body, definitions = dropped_notice(
        [table], cdc_migration=True, on_views=[_view_trigger("app.v_a")]
    )
    assert header == "2 triggers are dropped with their tables and views"
    assert "are dropped when this load recreates their tables and views" in body
    assert "at cut over, after CDC's final drain" in body
    assert definitions.splitlines() == [
        f"{table.definition};", f"{_view_trigger('app.v_a').definition};",
    ]
    only_views = dropped_notice(
        (), cdc_migration=False,
        on_views=[_view_trigger("app.v_a"), _view_trigger("app.v_b")],
    )
    assert only_views[0] == "2 triggers are dropped with their views"
    # Tables only: the v0.1.596 texts, unchanged.
    assert dropped_notice([table], cdc_migration=False)[0] == "1 trigger is dropped with its table"


def test_the_job_line_names_a_view_s_trigger_as_dropped():
    one = trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped_on_views=[_view_trigger("app.v_a")]
    )
    assert one == (
        "1 trigger on a view this load drops and recreates is dropped with it, and nothing "
        "re-creates it: v_ii on app.v_a. Re-create it after the load."
    )
    both = trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[_load_dialog._trigger()],
        dropped_on_views=[_view_trigger("app.v_a")],
    )
    assert both.startswith(
        "2 triggers on tables and views this load drops and recreates are dropped with them"
    )


def test_the_replace_sentence_says_tables_and_views_or_views():
    audit = _replace._trigger()
    view = _view_trigger(_replace._VIEW)
    both = replace_triggers_sentence(
        {"shop.orders": (audit,), _replace._VIEW: (view,)}, views=[_replace._VIEW]
    )
    assert both.startswith(
        " It also drops the triggers on these tables and views: orders_audit on shop.orders "
        "and v_ii on shop.v_orders."
    )
    only = replace_triggers_sentence({_replace._VIEW: (view,)}, views=[_replace._VIEW])
    assert only.startswith(" It also drops the triggers on these views: v_ii on shop.v_orders.")
    # A view replaced with no trigger on it: the tables' sentence, unchanged.
    assert replace_triggers_sentence(
        {"shop.orders": (audit,)}, views=[_replace._VIEW]
    ) == replace_triggers_sentence({"shop.orders": (audit,)})
    assert replace_triggers_sentence(None, views=[_replace._VIEW]) == (
        " Any trigger on a replaced table or view is dropped with it (the target's triggers "
        "could not be read)."
    )


def test_replace_view_names_are_the_views_of_the_apply_set():
    view = ApplyObject(
        "app.v", ("CREATE SCHEMA IF NOT EXISTS app", 'CREATE VIEW "app"."V" AS SELECT 1')
    )
    table = ApplyObject("app.t", ("CREATE TABLE app.t (id int PRIMARY KEY)",))
    assert replace_view_names([view, table]) == ["app.V"]
    assert replace_table_names([view, table]) == ["app.t"]
    assert replace_view_names([table]) == []


def test_views_dropped_with_follow_the_reload_s_pre_drop_selection():
    ddls = {
        "app.v_a": "CREATE VIEW app.v_a AS SELECT id FROM app.a",
        "app.v_over": "CREATE VIEW app.v_over AS SELECT id FROM app.v_a",
        "app.v_b": "CREATE VIEW app.v_b AS SELECT id FROM app.b",
        "v_bare": "CREATE VIEW v_bare AS SELECT id FROM app.a",
    }
    # A view over a view that reads the table is dropped too; an unrelated one is not; a bare
    # name is public's (as Aurora DSQL creates it).
    assert sorted(views_dropped_with(ddls, ["app.a"])) == [
        "app.v_a", "app.v_over", "public.v_bare",
    ]
    # The same selection as the reload's pre-drop (views_referencing), by name.
    assert sorted(views_dropped_with(ddls, ["app.a"])) == sorted(view_names(
        column_exclusion.views_referencing(ddls, frozenset({"app.a"}), known_tables=["app.b"])
    ))
    assert views_dropped_with(ddls, []) == []
    assert views_dropped_with({}, ["app.a"]) == []
    assert view_names(["CREATE VIEW app.v_a AS SELECT 1", "not a view"]) == ["app.v_a"]


# --------------------------------------------------------------------------- #
# 2. Schema Conversion
# --------------------------------------------------------------------------- #


def test_a_views_replace_reads_the_view_and_names_its_trigger(monkeypatch):
    # FAILS WITHOUT THE FIX: a view's Replace read nothing, so DROP VIEW took its INSTEAD OF
    # trigger unnamed.
    trigger = _view_trigger(_replace._VIEW)
    s = _replace._screen(
        monkeypatch, triggers={_replace._VIEW: (trigger,)}, exists=(_replace._VIEW,)
    )
    asyncio.run(s.apply_object(_replace._VIEW))
    assert s.reads == [[_replace._VIEW]]
    detail = _replace._detail(s.ui)
    assert detail == replace_confirmation_message(
        [_replace._VIEW], [], triggers={_replace._VIEW: (trigger,)}, views=[_replace._VIEW]
    )
    assert "It also drops the triggers on these views: v_ii on shop.v_orders." in detail
    assert s.ui.codes == [("sql", f"{trigger.definition};")]
    s.ui.click("Confirm REPLACE")
    assert s.applier.calls == [(_replace._VIEW, ApplyMode.REPLACE)]


def test_apply_all_reads_the_tables_and_views_in_one_read_and_names_both(monkeypatch):
    audit, on_view = _replace._trigger(), _view_trigger(_replace._VIEW)
    s = _replace._screen(
        monkeypatch, triggers={"shop.orders": (audit,), _replace._VIEW: (on_view,)},
        exists=_replace._TABLES + (_replace._VIEW,),
    )
    s.runner()
    (note,) = s.ui.notifications
    assert note.message == (
        "Checking the target for triggers on the tables and views this REPLACE drops; the "
        "confirmation opens next"
    )
    s.ui.run_timers()
    assert s.reads == [list(_replace._TABLES) + [_replace._VIEW]]
    detail = _replace._detail(s.ui)
    assert ("It also drops the triggers on these tables and views: orders_audit on "
            "shop.orders and v_ii on shop.v_orders.") in detail
    assert s.ui.codes == [("sql", f"{audit.definition};\n{on_view.definition};")]


def test_apply_all_of_views_only_reads_the_views_and_names_their_triggers(monkeypatch):
    on_view = _view_trigger(_replace._VIEW)
    s = _replace._screen(
        monkeypatch, triggers={_replace._VIEW: (on_view,)}, exists=(_replace._VIEW,)
    )
    s.conv_state.generated_node_ids = [f"{sc.VIEW_PREFIX}{_replace._VIEW}"]
    s.runner()
    (note,) = s.ui.notifications
    assert note.message.startswith("Checking the target for triggers on the views this REPLACE")
    s.ui.run_timers()
    assert s.reads == [[_replace._VIEW]]
    assert "v_ii on shop.v_orders" in _replace._detail(s.ui)
    assert note.dismissed is True and len(s.ui.dialogs) == 1


def test_the_replace_or_skip_choice_of_a_view_names_its_trigger(monkeypatch):
    on_view = _view_trigger(_replace._VIEW)
    s = _replace._screen(monkeypatch, triggers={_replace._VIEW: (on_view,)},
                         exists=(_replace._VIEW,), mode=ApplyMode.SKIP_IF_EXISTS)
    asyncio.run(s.apply_object(_replace._VIEW))
    assert s.reads == [[_replace._VIEW]]
    (label,) = [t for t in _replace._dialog_texts(s.ui) if t.startswith("Choose how to apply it.")]
    assert "Replace also drops its trigger v_ii on shop.v_orders" in label
    assert s.ui.codes == [("sql", f"{on_view.definition};")]


# A failed read of a REPLACE of views only (review K1-R2-2: it said "a replaced table or
# view", though no table is replaced).
_UNREAD_VIEW = (
    " Any trigger on a replaced view is dropped with it (the target's triggers could not be "
    "read)."
)


def test_a_failed_read_of_a_view_only_replace_says_any_trigger_on_a_view_is_dropped(monkeypatch):
    s = _replace._screen(monkeypatch, triggers=RuntimeError("timeout"), exists=(_replace._VIEW,))
    asyncio.run(s.apply_object(_replace._VIEW))
    assert _replace._detail(s.ui).endswith(_UNREAD_VIEW)


# --------------------------------------------------------------------------- #
# 3. The Full Load dialog (Drop & reload)
# --------------------------------------------------------------------------- #

_A, _V = "app.a", "app.v_a"
_VIEW_DDLS = {_V: f"CREATE VIEW {_V} AS SELECT id FROM {_A}"}


def _open_with_views(monkeypatch, view_ddls=None, **kw):
    """The v0.1.596 Start-dialog harness, with the step given the applied view DDLs' resolver
    the Data Migration screen passes (``dependent_views``: called when the dialog opens, it
    hands back a :class:`ViewsDroppedWith`)."""
    taken: list = []

    def _dependent_views():
        taken.append(True)
        return ViewsDroppedWith(_VIEW_DDLS if view_ddls is None else view_ddls, exclude=[_A])

    monkeypatch.setattr(
        dm, "_render_full_load_step",
        functools.partial(dm._render_full_load_step, dependent_views=_dependent_views),
    )
    ctx = _load_dialog._open(monkeypatch, **kw)
    ctx.taken = taken
    return ctx


def test_drop_and_reload_lists_the_trigger_on_a_view_it_re_creates(monkeypatch):
    # FAILS WITHOUT THE FIX: the probe read app.a only, and the notice named app.a's trigger
    # alone, though the run drops and re-creates app.v_a (it reads app.a) and its trigger.
    on_view = _view_trigger(_V)
    ctx = _open_with_views(monkeypatch, triggers=[_load_dialog._trigger(), on_view], rows=(_A,))
    # ONE read, over the load table and the views that read it.
    assert [names for names, _factory in ctx.reads] == [[_A, _V]]
    (radio,) = ctx.ui.radios
    # Append drops nothing, so no view: only the table's firing trigger is named.
    assert "v_ii" not in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [("sql", _load_dialog._disable())]
    radio.pick("drop")
    assert "2 triggers are dropped with their tables and views" in ctx.ui.visible()
    assert "audit on app.a and v_ii on app.v_a are dropped" in ctx.ui.visible()
    assert ctx.ui.visible_codes() == [
        ("sql", f"{_load_dialog._trigger().definition};\n{on_view.definition};")
    ]
    radio.pick("append")
    assert "v_ii" not in ctx.ui.visible()


def test_a_view_trigger_on_an_empty_table_s_view_is_not_listed_on_append(monkeypatch):
    # An empty table appends (no choice, no DROP): its view is kept, and so is its trigger.
    ctx = _open_with_views(monkeypatch, triggers=[_view_trigger(_V)])
    assert ctx.ui.radios == []
    assert [names for names, _factory in ctx.reads] == [[_A, _V]]
    assert "v_ii" not in ctx.ui.visible() and ctx.ui.visible_codes() == []


def test_without_a_view_trigger_no_view_body_is_scanned(monkeypatch):
    # Review K1-R1: the one read asks for every applied view by name (each CREATE VIEW's
    # head); only a trigger found on one has the views' bodies scanned, which is rare.
    passes = _spy_view_passes(monkeypatch)
    ctx = _open_with_views(monkeypatch, triggers=[_load_dialog._trigger()], rows=(_A,))
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert ctx.ui.visible_codes() == [("sql", f"{_load_dialog._trigger().definition};")]
    assert [names for names, _factory in ctx.reads] == [[_A, _V]]
    assert ctx.taken == [True] and passes["bodies"] == []


# --------------------------------------------------------------------------- #
# 4. Change & reload
# --------------------------------------------------------------------------- #


def test_change_and_reload_lists_the_trigger_on_a_view_of_the_table_it_drops(monkeypatch):
    # FAILS WITHOUT THE FIX: the popup read the tables only, and the retry engine drops and
    # re-creates shop.v_u (it reads shop.u) with its trigger.
    on_view = _view_trigger("shop.v_u")
    p = _reload_popup._popup(
        monkeypatch, triggers={"shop.u": (_reload_popup._trigger(),), "shop.v_u": (on_view,)},
        open_reload=False,
    )
    base = p.ctx.inputs_fn()
    with_views = dataclasses.replace(
        base, view_ddls={"shop.v_u": "CREATE VIEW shop.v_u AS SELECT id FROM shop.u"}
    )
    p.ctx.inputs_fn = lambda: with_views
    dlg.open_exclusion_dialog(p.ui, p.ctx)
    p.ui.click("Change & reload")
    _reload_popup._land(p.ui)
    assert [names for _session, names in p.reads] == [NAMES + ["shop.v_u"]]
    mark = len(p.ui.texts)
    p.ui.type_text(_reload_popup._ADD_U)
    shown = p.ui.texts[mark:]
    assert "2 triggers are dropped with their tables and views" in shown
    assert p.ui.codes_since(mark) == [
        ("sql", f"{_reload_popup._trigger().definition};\n{on_view.definition};")
    ]
    p.ui.click("Drop & reload shop.u")
    ((tables, _choice),) = p.submitted
    assert tables == ["shop.u"]


# --------------------------------------------------------------------------- #
# 5. The Full Load job's activity-log line
# --------------------------------------------------------------------------- #

_T, _TV = "app.orders", "app.v_orders"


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


def _line(monkeypatch, inputs, migrator, found):
    events: list = []
    reads: list = []
    monkeypatch.setattr(engine_mod, "log_activity",
                        lambda category, action, **kw: events.append((action, kw)))

    def _target_triggers(asked, *, connection_factory):
        reads.append(list(asked))
        return {t.qualified_table: (t,) for t in found if t.qualified_table in asked}

    monkeypatch.setattr(engine_mod, "target_triggers", _target_triggers)
    _log_full_load_triggers(inputs, migrator, [_T])
    return events, reads


def test_the_job_line_reads_and_names_the_trigger_on_a_view_the_reload_re_creates(monkeypatch):
    # FAILS WITHOUT THE FIX: the line read the tables only (scratch probe at v0.1.597).
    inputs = _inputs(replace_tables=frozenset({_T}),
                     dependent_view_ddls={_TV: f"CREATE VIEW {_TV} AS SELECT id FROM {_T}"})
    audit = _load_dialog._trigger(_T)
    events, reads = _line(monkeypatch, inputs, BatchedTableMigrator(inputs),
                          [audit, _view_trigger(_TV)])
    assert reads == [[_T, _TV]]
    ((action, kw),) = events
    assert action == FULL_LOAD_TRIGGERS_ACTION
    assert kw["detail"] == trigger_log_detail(
        [], writer="load", cdc_migration=False, dropped=[audit],
        dropped_on_views=[_view_trigger(_TV)],
    )
    assert "v_ii on app.v_orders" in kw["detail"]


def test_an_append_run_reads_no_view(monkeypatch):
    # No table is dropped, so no view is: the view's trigger is never read nor named.
    inputs = _inputs(dependent_view_ddls={_TV: f"CREATE VIEW {_TV} AS SELECT id FROM {_T}"})
    _events, reads = _line(monkeypatch, inputs, BatchedTableMigrator(inputs),
                           [_view_trigger(_TV)])
    assert reads == [[_T]]


def test_a_migrator_without_the_view_hook_reads_the_tables_only(monkeypatch):
    inputs = _inputs(replace_tables=frozenset({_T}))
    _events, reads = _line(monkeypatch, inputs, SimpleNamespace(), [])
    assert reads == [[_T]]


def test_the_job_reads_the_triggers_before_any_foreign_key_or_view_is_pre_dropped(
    header_run, monkeypatch,  # noqa: F811
):
    # FAILS WITHOUT THE FIX: the read came after the dependent-view pre-drop, so even a read
    # that asked for a view found it (and its trigger) already gone.
    from tests.test_ui_data_migration import _FakeMigrator

    order: list = []
    real = engine_mod._log_full_load_triggers

    def _logged(*args):
        order.append("triggers")
        return real(*args)

    monkeypatch.setattr(engine_mod, "_log_full_load_triggers", _logged)
    migrator = _FakeMigrator(rows_by_table={"app.a": 1, "app.b": 1})
    migrator.predrop_blocking_foreign_keys = lambda: order.append("foreign keys")
    migrator.predrop_dependent_views = lambda: order.append("views")
    migrator._dependent_view_ddls_for_replace = lambda: [
        f"CREATE VIEW {_V} AS SELECT id FROM {_A}"
    ]
    run = header_run(read=[_load_dialog._trigger(), _view_trigger(_V)], migrator=migrator,
                     rows=("app.a",), choose="drop")
    assert run.job.status == "DONE"
    assert order == ["triggers", "foreign keys", "views"]
    assert [names for names, _f in run.reads] == [["app.a", "app.b", _V]]
    (line,) = [kw for action, kw in run.events if action == FULL_LOAD_TRIGGERS_ACTION]
    assert "v_ii on app.v_a" in line["detail"]


# --------------------------------------------------------------------------- #
# 6. The manual (en, ko, ja)
# --------------------------------------------------------------------------- #

# Review K1-R5: a view of a table the run drops and reloads -- not of an empty table it only
# recreates for its key, whose views the run keeps (and lists nothing for).
_SECTION_3_4 = {
    "en": "A view that reads a table the run drops and reloads is dropped and re-created with "
    "it and loses its triggers too: they are listed with the table's",
    "ko": "적재가 삭제하고 다시 적재하는 테이블을 읽는 뷰도 함께 삭제되고 다시 만들어지면서 트리거를 "
    "잃습니다: 그 트리거도 테이블의 트리거와 함께 나열합니다",
    "ja": "ロードが削除して再ロードするテーブルを読むビューも一緒に削除されて作り直され、トリガーを"
    "失います: そのトリガーもテーブルのトリガーと一緒に一覧します",
}
_REPLACE_BULLET = {
    "en": "A view it replaces loses its triggers too, and they are named the same way.",
    "ko": "Replace하는 뷰도 트리거를 잃으며, 그 트리거도 같은 방식으로 알려 줍니다.",
    "ja": "Replace するビューもトリガーを失い、そのトリガーも同じように示します。",
}


def _mixed_header() -> str:
    """The dropped notice's header over a table's and a view's triggers, as the manual
    quotes it (its count as N)."""
    header, _body, _definitions = dropped_notice(
        [_load_dialog._trigger()], cdc_migration=False, on_views=[_view_trigger(_V)]
    )
    assert header.startswith("2 ")
    return f"*N {header[2:]}*"


@pytest.mark.parametrize("lang", _docs.LANGS)
def test_3_4_says_a_view_re_created_with_a_dropped_table_has_its_triggers_listed(lang):
    page = _docs._page(lang, "03-full-load.md")
    section = page.split(_docs._flat(lang, "## 3.4"), 1)[1].split(_docs._flat(lang, "## 3.5"), 1)[0]
    assert _docs._has(lang, section, _SECTION_3_4[lang]), lang
    assert _docs._has(lang, section, f"({_mixed_header()})"), lang
    assert _mixed_header() == "*N triggers are dropped with their tables and views*"


@pytest.mark.parametrize("lang", _docs.LANGS)
def test_chapter_2_says_a_replaced_view_s_triggers_are_named(lang):
    page = _docs._page(lang, "02-evaluation-and-schema-conversion.md")
    review = page.split(_docs._flat(lang, "## 2.2"), 1)[1].split(_docs._flat(lang, "## 2.3"), 1)[0]
    assert _docs._has(lang, review, _REPLACE_BULLET[lang]), lang


# --------------------------------------------------------------------------- #
# 7. Review fixes
# --------------------------------------------------------------------------- #


def _in_io_bound() -> bool:
    """Whether the caller runs inside ``run.io_bound`` -- NiceGUI's worker thread in the app;
    the harnesses' fake (``_io_bound``) runs the function inline, so its frame is on the
    stack -- rather than on the event loop."""
    frame = sys._getframe(1)
    while frame is not None:
        if frame.f_code.co_name == "_io_bound":
            return True
        frame = frame.f_back
    return False


def _spy_view_passes(monkeypatch) -> dict:
    """Record, for each pass over the applied views, whether it ran inside ``run.io_bound``:
    ``names`` one entry per CREATE VIEW whose name is read, ``bodies`` one per scan of every
    view body (the index the reload's pre-drop selection follows)."""
    passes: dict = {"names": [], "bodies": []}
    real_names = trigger_notices.view_names
    real_index = column_exclusion.view_reads_index

    def _names(ddls):
        passes["names"].append(_in_io_bound())
        return real_names(ddls)

    def _index(view_ddls):
        passes["bodies"].append(_in_io_bound())
        return real_index(view_ddls)

    monkeypatch.setattr(trigger_notices, "view_names", _names)
    monkeypatch.setattr(column_exclusion, "view_reads_index", _index)
    return passes


def test_the_start_dialog_passes_over_the_views_only_in_its_probe_s_thread(monkeypatch):
    # FAILS WITHOUT THE FIX (review K1-R1): every Start, Re-run, Retry and Reload dialog
    # scanned every applied view body on the event loop before its probe started (about
    # 0.4 ms a view, freezing every browser session), and again on each Append / Drop flip
    # once a view held a trigger.
    passes = _spy_view_passes(monkeypatch)
    ctx = _open_with_views(
        monkeypatch, triggers=[_load_dialog._trigger(), _view_trigger(_V)], rows=(_A,)
    )
    (radio,) = ctx.ui.radios
    for mode in ("drop", "append", "drop"):
        radio.pick(mode)
    assert "audit on app.a and v_ii on app.v_a are dropped" in ctx.ui.visible()
    assert passes["names"] and all(passes["names"])
    # One scan of the bodies, in the probe's thread: a re-render only follows its index.
    assert passes["bodies"] == [True]


def test_a_view_no_load_table_s_drop_takes_keeps_its_trigger_out_of_the_dialog(monkeypatch):
    # The read asks for every applied view by name; a trigger on one that no load table's
    # drop takes is not the run's to list.
    ddls = {**_VIEW_DDLS, "app.v_z": "CREATE VIEW app.v_z AS SELECT id FROM app.z"}
    ctx = _open_with_views(
        monkeypatch, view_ddls=ddls, triggers=[_view_trigger("app.v_z", "z_ii")], rows=(_A,)
    )
    assert [names for names, _factory in ctx.reads] == [[_A, _V, "app.v_z"]]
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert "z_ii" not in ctx.ui.visible() and ctx.ui.visible_codes() == []


def test_change_and_reload_passes_over_the_views_only_in_its_read_s_thread(monkeypatch):
    # FAILS WITHOUT THE FIX (review K1-R1): the popup scanned every applied view body on the
    # event loop when it opened (the read's argument list), and again on each preview.
    passes = _spy_view_passes(monkeypatch)
    on_view = _view_trigger("shop.v_u")
    p = _reload_popup._popup(
        monkeypatch, triggers={"shop.u": (_reload_popup._trigger(),), "shop.v_u": (on_view,)},
        open_reload=False,
    )
    with_views = dataclasses.replace(p.ctx.inputs_fn(), view_ddls={
        "shop.v_u": "CREATE VIEW shop.v_u AS SELECT id FROM shop.u",
        "shop.v_t": "CREATE VIEW shop.v_t AS SELECT id FROM shop.t",
    })
    p.ctx.inputs_fn = lambda: with_views
    dlg.open_exclusion_dialog(p.ui, p.ctx)
    p.ui.click("Change & reload")
    assert passes == {"names": [], "bodies": []}  # nothing before the read
    _reload_popup._land(p.ui)
    assert [names for _session, names in p.reads] == [NAMES + ["shop.v_u", "shop.v_t"]]
    mark = len(p.ui.texts)
    p.ui.type_text(_reload_popup._ADD_U)
    p.ui.type_text(_reload_popup._ADD_U + "\n")
    assert "2 triggers are dropped with their tables and views" in p.ui.texts[mark:]
    assert passes["names"] and all(passes["names"])
    assert passes["bodies"] == [True]


def test_the_read_keeps_the_tables_and_only_the_views_their_drops_take():
    ddls = {
        "app.v_a": "CREATE VIEW app.v_a AS SELECT id FROM app.a",
        "app.v_z": "CREATE VIEW app.v_z AS SELECT id FROM app.z",
        "app.a": "CREATE VIEW app.a AS SELECT 1",  # a name that is a table: never asked
    }
    table, on_a, on_z = _load_dialog._trigger(), _view_trigger("app.v_a"), _view_trigger("app.v_z")
    asked: list = []

    def _read(names):
        asked.append(list(names))
        return {t.qualified_table: (t,) for t in (table, on_a, on_z) if t.qualified_table in names}

    views = ViewsDroppedWith(ddls, exclude=["app.a"])
    assert read_triggers_with_views(_read, ["app.a"], views) == {
        "app.a": (table,), "app.v_a": (on_a,),
    }
    assert asked == [["app.a", "app.v_a", "app.v_z"]]
    # No resolver, or a failed read (None), or a read that raises: as the read gives it.
    assert read_triggers_with_views(_read, ["app.a"], None) == {"app.a": (table,)}
    assert read_triggers_with_views(lambda names: None, ["app.a"], views) is None
    with pytest.raises(OSError):
        read_triggers_with_views(lambda names: (_ for _ in ()).throw(OSError("x")), ["a.b"], views)


def test_the_resolver_scans_the_bodies_once_and_a_failure_is_no_view(monkeypatch):
    passes = _spy_view_passes(monkeypatch)
    views = ViewsDroppedWith(_VIEW_DDLS)
    assert passes == {"names": [], "bodies": []}  # built at no cost
    assert views([_A]) == [_V] and views([_A, "app.b"]) == [_V] and views(["app.b"]) == []
    assert len(passes["bodies"]) == 1 and len(passes["names"]) == 1
    assert ViewsDroppedWith({})([_A]) == [] and ViewsDroppedWith(_VIEW_DDLS)([]) == []

    def _broken(_view_ddls):
        raise ValueError("unreadable body")

    monkeypatch.setattr(column_exclusion, "view_reads_index", _broken)
    assert ViewsDroppedWith(_VIEW_DDLS)([_A]) == []


def test_the_screen_hands_the_full_load_step_the_applied_views_resolver(monkeypatch):
    # FAILS WITHOUT THE WIRING (review K1-R2): the K1 dialog tests inject their own resolver,
    # so the Data Migration screen could stop handing the step its own (and the Start dialog
    # stop listing a view's trigger) with every test green.
    from tests.test_g12_table_set_after_load import _loaded, _screen

    with pytest.MonkeyPatch.context() as mp:
        s = _screen(mp, job=_loaded(), selected=[_A, "app.b"])
        evaluation = s.evals.get_or_create("s1")
        evaluation.set_result(dataclasses.replace(
            evaluation.result,
            inventory=evaluation.result.inventory.model_copy(update={"views": [
                ViewDef(name=_V, definition="select `a`.`id` AS `id` from `app`.`a`"),
            ]}),
        ))
        step: dict = {}
        mp.setattr(dm, "_render_full_load_step", lambda *_a, **kw: step.update(kw))
        s.content(lambda: None)
    provider = step["dependent_views"]
    passes = _spy_view_passes(monkeypatch)
    views = provider()  # on the event loop: no pass over the views
    assert passes == {"names": [], "bodies": []}
    assert views.names() == [_V]
    assert views([_A]) == [_V] and views(["app.b"]) == []
    # End to end: the Start dialog given the screen's own provider lists the view's trigger.
    monkeypatch.setattr(dm, "_render_full_load_step",
                        functools.partial(dm._render_full_load_step, dependent_views=provider))
    ctx = _load_dialog._open(
        monkeypatch, triggers=[_load_dialog._trigger(), _view_trigger(_V)], rows=(_A,)
    )
    (radio,) = ctx.ui.radios
    radio.pick("drop")
    assert "audit on app.a and v_ii on app.v_a are dropped" in ctx.ui.visible()


def test_a_failed_read_says_a_view_dropped_with_a_table_loses_its_triggers_too():
    # Review K1-R3: the fallbacks named only tables, while Schema Conversion's names views.
    assert fl._DROP_TRIGGERS_UNREAD == (
        " A table it drops loses its triggers too, as does a view it drops with the table, "
        "and nothing re-creates them."
    )
    assert dlg._DROPPED_TRIGGERS_UNKNOWN == (
        "Each of these tables also loses its triggers on Aurora DSQL, as does a view the "
        "reload drops with it, and nothing re-creates them."
    )


def test_a_bare_view_name_of_a_replace_is_public_s_so_its_trigger_is_read():
    # FAILS WITHOUT THE FIX (review K1-R4): a hand-edited ``CREATE VIEW v_orders AS ...``
    # gave the bare 'v_orders', which the trigger read skips (no schema), so its Replace
    # named no trigger though DROP VIEW took it; the Full Load paths read 'public.v_orders'.
    bare = ApplyObject("shop.v_orders", ("CREATE VIEW v_orders AS SELECT 1",))
    assert replace_view_names([bare]) == ["public.v_orders"]
    assert replace_view_names([bare]) == view_names(bare.ddls)
    on_view = _view_trigger("public.v_orders")
    message = replace_confirmation_message(
        ["shop.v_orders"], [], triggers={"public.v_orders": (on_view,)},
        views=replace_view_names([bare]),
    )
    assert "It also drops the triggers on these views: v_ii on public.v_orders." in message


# --------------------------------------------------------------------------- #
# 8. Review round 3
# --------------------------------------------------------------------------- #


def _count_name_passes(monkeypatch) -> dict:
    """Count Schema Conversion's passes over every apply unit's DDL for the names a REPLACE
    drops (each is a parse of every statement of the set, on the event loop)."""
    calls = {"tables": 0, "views": 0}
    real_tables, real_views = sc.replace_table_names, sc.replace_view_names

    def _tables(objects):
        calls["tables"] += 1
        return real_tables(objects)

    def _views(objects):
        calls["views"] += 1
        return real_views(objects)

    monkeypatch.setattr(sc, "replace_table_names", _tables)
    monkeypatch.setattr(sc, "replace_view_names", _views)
    return calls


def test_apply_all_names_what_its_replace_drops_once_per_click(monkeypatch):
    # FAILS WITHOUT THE FIX (review K1-R2-1): an Apply all in REPLACE mode passed over every
    # unit's DDL for the views three times (the notification, the read, the message) and
    # for the tables four times, on the event loop, where v0.1.600 made three table passes.
    calls = _count_name_passes(monkeypatch)
    s = _replace._screen(
        monkeypatch,
        triggers={"shop.orders": (_replace._trigger(),), _replace._VIEW: (_view_trigger(
            _replace._VIEW),)},
        exists=_replace._TABLES + (_replace._VIEW,),
    )
    s.runner()
    s.ui.run_timers()
    # Once each for the trigger read, its notification and the dialog; the second table
    # pass is the foreign-key disclosure's own, as in v0.1.600.
    assert calls == {"tables": 2, "views": 1}
    assert s.reads == [list(_replace._TABLES) + [_replace._VIEW]]
    assert "orders_audit on shop.orders and v_ii on shop.v_orders" in _replace._detail(s.ui)


class _CountedName(str):
    """A name that counts the equality tests made on it: a list ``not in`` makes one per
    name already kept, a dict one only on a hash match."""

    compared = 0

    def __eq__(self, other):
        _CountedName.compared += 1
        return str.__eq__(self, other)

    __hash__ = str.__hash__


def test_the_replace_names_are_kept_once_without_a_scan_of_those_kept(monkeypatch):
    # FAILS WITHOUT THE FIX (review K1-R2-1): each name was checked against every name kept
    # before it (`not in` a list), so naming 5,000 views took about 180 ms on the event loop
    # and 10,000 about 700 ms, growing with the square of the count.
    from dsql_migrator.core import schema_applier

    count = 400
    kinds = {f"CREATE TABLE s.t{i} (id int)": (f"s.t{i}", "TABLE") for i in range(count)}
    kinds.update({f"CREATE VIEW s.v{i} AS SELECT 1": (f"s.v{i}", "VIEW") for i in range(count)})
    monkeypatch.setattr(
        schema_applier, "parse_create_object",
        lambda ddl: (_CountedName(kinds[ddl][0]), kinds[ddl][1]),
    )
    units = [ApplyObject(name, (ddl,)) for ddl, (name, _kind) in kinds.items()]
    units += units[:2]  # a unit named twice is named once
    _CountedName.compared = 0
    tables, views = replace_table_names(units), replace_view_names(units)
    compared = _CountedName.compared
    assert tables == [f"s.t{i}" for i in range(count)]
    assert views == [f"s.v{i}" for i in range(count)]
    # Linear: a handful (the duplicates' matches), never one per name kept.
    assert compared < count


def test_a_failed_read_of_a_view_only_replace_says_a_replaced_view(monkeypatch):
    # FAILS WITHOUT THE FIX (review K1-R2-2): a Replace of views only whose trigger read
    # failed said "Any trigger on a replaced table or view", though it replaces no table;
    # the same scope read says "these views".
    # (An object's Replace of a view: the test above.)
    assert replace_triggers_sentence(
        None, views=[_replace._VIEW], replaces_table=False
    ) == _UNREAD_VIEW
    # A table too, or tables only: unchanged.
    assert replace_triggers_sentence(None, views=[_replace._VIEW]) == _replace._UNREAD_WITH_VIEWS
    assert replace_triggers_sentence(None) == _replace._UNREAD
    # Apply all over views only.
    s = _replace._screen(monkeypatch, triggers=RuntimeError("timeout"), exists=(_replace._VIEW,))
    s.conv_state.generated_node_ids = [f"{sc.VIEW_PREFIX}{_replace._VIEW}"]
    s.runner()
    s.ui.run_timers()
    assert _replace._detail(s.ui).endswith(_UNREAD_VIEW)
    # An object's Replace of a table: the v0.1.596 sentence.
    s = _replace._screen(monkeypatch, triggers=RuntimeError("timeout"))
    asyncio.run(s.apply_object("shop.orders"))
    assert _replace._detail(s.ui).endswith(_replace._UNREAD)
