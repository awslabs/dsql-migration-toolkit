# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 3 review follow-up: Change & reload names the triggers its DROP takes.

The exclusion popup's Change & reload (the quarantine card's "Exclude column & reload" opens
it too) drops and recreates its tables through the retry engine, and no Start dialog follows
its confirm. So the popup reads the target's triggers once, off the event loop, on every
table it may drop, and lists the ones on the tables its drop card names, with the
``CREATE TRIGGER`` of each (the Start dialog's dropped-trigger notice). Until that read
lands, or when it fails, the drop card says the tables lose their triggers.

Doubles only: no Aurora DSQL, no source, no AWS.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import TargetConnectionConfig
from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.data_migration import _exclusion_dialog as dlg
from dsql_migrator.ui.trigger_notices import DISABLED_RECREATED_SENTENCE

from tests.test_exclusion_dialog import NAMES, _reload_ctx
from tests.test_exclusion_dialog import _Ui as _PopupUi

# pg_trigger.tgtype of a row-level AFTER INSERT OR UPDATE trigger: ROW 1 | INSERT 4 | UPDATE 16.
_AFTER_INSERT_OR_UPDATE = 1 | 4 | 16
_DROPPED_ONE = "1 trigger is dropped with its table"
_ADD_U = "exclude shop.t.a\nexclude shop.u.note"  # the saved rule plus one on shop.u
_TEXT_REASON = "datatype limit greater than 1048576 bytes not supported for text"


def _trigger(table="shop.u", name="audit", enabled="O"):
    schema, _dot, relname = table.partition(".")
    return TargetTrigger(
        schema=schema, table=relname, name=name, enabled=enabled,
        tgtype=_AFTER_INSERT_OR_UPDATE,
        definition=(
            f"CREATE TRIGGER {name} AFTER INSERT OR UPDATE ON {table} FOR EACH ROW "
            "EXECUTE FUNCTION shop.audit_fn()"
        ),
    )


class _Ui(_PopupUi):
    """The popup double, plus each ``ui.code`` block with the place it was drawn at (the
    number of labels before it), so a test reads what a given preview drew."""

    def __init__(self):
        super().__init__()
        self.codes: list = []

    def code(self, content="", *_a, language=None, **_k):
        self.codes.append((len(self.texts), language, str(content)))
        return self._el("code")

    def codes_since(self, mark: int) -> list:
        return [(language, content) for at, language, content in self.codes if at >= mark]


def _popup(monkeypatch, *, triggers, mtype=None, open_reload=True):
    """The Change & reload popup on a session with an Aurora DSQL target, its trigger read
    faked to answer ``triggers`` (None: the read failed). ``open_reload=False`` stops at the
    editable popup, for a route that opens Change & reload itself."""
    import nicegui.run as nrun

    async def _io_bound(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(nrun, "io_bound", _io_bound)
    reads: list = []

    def _read(session, names):
        reads.append((session, list(names)))
        return triggers

    monkeypatch.setattr(dlg, "_read_reload_triggers", _read, raising=False)
    ctx, state, jobs, submitted = _reload_ctx()
    if mtype is not None:
        state.migration_type = mtype
        # Full load only reloads only the tables the Full Load record holds (G12).
        jobs["job-1"].chunks = [SimpleNamespace(chunk_id=name) for name in NAMES]
    ctx.session.target_config = TargetConnectionConfig(
        cluster_endpoint="c.dsql.example", region="us-east-1")
    ctx.session.aws_profile = "migration-profile"
    ui = _Ui()
    if open_reload:
        dlg.open_exclusion_dialog(ui, ctx)
        ui.click("Change & reload")
    return SimpleNamespace(ui=ui, ctx=ctx, state=state, submitted=submitted, reads=reads)


def _read_timers(ui) -> list:
    return [cb for cb in ui.timers if asyncio.iscoroutinefunction(cb)]


def _land(ui) -> None:
    """Run the popup's trigger read (its timer; at most one), as NiceGUI does right after the
    build."""
    reads = _read_timers(ui)
    assert len(reads) <= 1
    for read in reads:
        asyncio.run(read())


def test_change_and_reload_lists_the_trigger_its_drop_takes_with_its_create_trigger(
    monkeypatch,
):
    # FAILS WITHOUT THE FIX: the popup's drop card said only that the rows are deleted and
    # the table recreated, and no Start dialog follows its confirm -- the trigger on
    # shop.u was dropped and nothing named it.
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(),), "shop.t": (_trigger("shop.t"),)})
    _land(p.ui)
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    shown = p.ui.texts[mark:]
    assert "1 table will be DROPPED and reloaded from the source" in shown
    assert _DROPPED_ONE in shown
    (body,) = [t for t in shown if t.startswith("audit on shop.u is dropped when this load")]
    # Full load + CDC: re-created at cut over, after the stream drains.
    assert body.endswith("run it on Aurora DSQL at cut over, after CDC's final drain.")
    # Only the dropped table's trigger (shop.t is not reloaded), as its CREATE TRIGGER.
    assert p.ui.codes_since(mark) == [("sql", f"{_trigger().definition};")]
    assert dlg._DROPPED_TRIGGERS_UNKNOWN not in shown
    # The confirm still drops and reloads exactly that table.
    p.ui.click("Drop & reload shop.u")
    ((tables, (replace, _pin)),) = p.submitted
    assert tables == ["shop.u"] and replace == frozenset({"shop.u"})
    # ONE read, over every table the popup may drop, however many previews ran.
    assert [names for _session, names in p.reads] == [NAMES]
    assert p.reads[0][0] is p.ctx.session


def test_the_quarantine_cards_exclude_column_and_reload_names_the_trigger_too(monkeypatch):
    # The finding's route: "Exclude column & reload" opens Change & reload with the rule
    # already in, so its first preview lists the table to drop before the read lands.
    p = _popup(monkeypatch, triggers={"shop.t": (_trigger("shop.t"),)}, open_reload=False)
    p.state._excluded_lob_columns.clear()
    p.state.restore_exclusion_rules("", ())
    dlg.open_exclusion_route(p.ui, p.ctx, "shop.t", _TEXT_REASON,
                             lob_candidates_for=lambda _t: (("a", "longtext"), ("b", "text")))
    assert "Drop & reload shop.t" in p.ui.buttons
    assert dlg._DROPPED_TRIGGERS_UNKNOWN in p.ui.texts  # not read yet
    mark = len(p.ui.texts)
    _land(p.ui)
    shown = p.ui.texts[mark:]
    assert _DROPPED_ONE in shown and dlg._DROPPED_TRIGGERS_UNKNOWN not in shown
    assert p.ui.codes_since(mark) == [("sql", f"{_trigger('shop.t').definition};")]
    p.ui.click("Drop & reload shop.t")
    ((tables, _choice),) = p.submitted
    assert tables == ["shop.t"]


def test_until_the_read_lands_the_drop_card_says_the_tables_lose_their_triggers(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(),)})
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    before = p.ui.texts[mark:]
    assert dlg._DROPPED_TRIGGERS_UNKNOWN in before and _DROPPED_ONE not in before
    # The read landing re-renders the preview: the sentence gives way to the notice.
    mark = len(p.ui.texts)
    _land(p.ui)
    after = p.ui.texts[mark:]
    assert _DROPPED_ONE in after and dlg._DROPPED_TRIGGERS_UNKNOWN not in after
    assert "Drop & reload shop.u" in p.ui.buttons


def test_a_failed_read_keeps_the_sentence_and_lists_nothing(monkeypatch):
    p = _popup(monkeypatch, triggers=None)
    _land(p.ui)
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    shown = p.ui.texts[mark:]
    assert dlg._DROPPED_TRIGGERS_UNKNOWN in shown
    assert not any("dropped with its table" in t for t in shown)
    assert p.ui.codes_since(mark) == []
    p.ui.click("Drop & reload shop.u")  # unknown never blocks the reload
    assert [tables for tables, _choice in p.submitted] == [["shop.u"]]


def test_no_trigger_on_the_dropped_tables_adds_nothing(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.t": (_trigger("shop.t"),)})
    _land(p.ui)
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    shown = p.ui.texts[mark:]
    assert "1 table will be DROPPED and reloaded from the source" in shown
    assert dlg._DROPPED_TRIGGERS_UNKNOWN not in shown
    assert not any("dropped with" in t for t in shown) and p.ui.codes_since(mark) == []


def test_a_disabled_trigger_is_listed_and_marked(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(enabled="D"),)})
    _land(p.ui)
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    (body,) = [t for t in p.ui.texts[mark:] if t.startswith("audit on shop.u (disabled) is")]
    assert body.endswith(DISABLED_RECREATED_SENTENCE)


def test_in_full_load_only_the_trigger_is_re_created_after_the_load(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(),)},
               mtype=MigrationType.FULL_LOAD_ONLY)
    _land(p.ui)
    mark = len(p.ui.texts)
    p.ui.type_text(_ADD_U)
    (body,) = [t for t in p.ui.texts[mark:] if t.startswith("audit on shop.u is dropped")]
    assert body.endswith("run it on Aurora DSQL after the load.")


def test_a_read_that_lands_after_the_popup_closed_draws_nothing(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(),)})
    p.ui.click("Cancel")
    mark, refreshes = len(p.ui.texts), p.ui.refreshes
    _land(p.ui)
    assert p.ui.texts[mark:] == [] and p.ui.refreshes == refreshes


def test_a_session_with_no_target_reads_nothing_and_the_card_is_unchanged(monkeypatch):
    p = _popup(monkeypatch, triggers={"shop.u": (_trigger(),)})
    # A second popup, on a session with no target to read.
    ctx, _state, _jobs, _submitted = _reload_ctx()
    ui = _Ui()
    dlg.open_exclusion_dialog(ui, ctx, mode="change_and_reload")
    ui.type_text(_ADD_U)
    assert _read_timers(ui) == [] and len(p.reads) == 0
    assert dlg._DROPPED_TRIGGERS_UNKNOWN not in ui.texts
    assert not any("dropped with" in t for t in ui.texts)


# --- the read itself --------------------------------------------------------------------


@pytest.fixture
def read_wiring(monkeypatch):
    connectors: list = []
    calls: list = []

    class _Connector:
        def __init__(self, config, *, aws_profile=None):
            self.config, self.aws_profile = config, aws_profile
            connectors.append(self)

        def connect(self):  # pragma: no cover - the read is faked
            raise AssertionError("the read must be faked")

    answer: dict = {"value": {"shop.u": (_trigger(),)}}

    def _target_triggers(names, *, connection_factory):
        calls.append((list(names), connection_factory))
        if isinstance(answer["value"], Exception):
            raise answer["value"]
        return answer["value"]

    monkeypatch.setattr(dlg, "DsqlConnector", _Connector)
    monkeypatch.setattr(dlg, "target_triggers", _target_triggers)
    session = SimpleNamespace(
        target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                             region="us-east-1"),
        aws_profile="migration-profile",
    )
    return SimpleNamespace(connectors=connectors, calls=calls, answer=answer, session=session)


def test_the_read_asks_for_the_tables_over_a_connector_to_the_sessions_target(read_wiring):
    w = read_wiring
    assert dlg._read_reload_triggers(w.session, ["shop.t", "shop.u"]) == {"shop.u": (_trigger(),)}
    ((names, factory),) = w.calls
    (connector,) = w.connectors
    assert names == ["shop.t", "shop.u"] and factory == connector.connect
    assert connector.config is w.session.target_config
    assert connector.aws_profile == "migration-profile"


def test_a_read_that_raises_is_unknown_not_no_trigger(read_wiring):
    read_wiring.answer["value"] = OSError("unreachable")
    assert dlg._read_reload_triggers(read_wiring.session, ["shop.u"]) is None


def test_no_target_or_no_table_reads_nothing(read_wiring):
    assert dlg._read_reload_triggers(SimpleNamespace(target_config=None), ["shop.u"]) == {}
    assert dlg._read_reload_triggers(read_wiring.session, []) == {}
    assert read_wiring.calls == [] and read_wiring.connectors == []
