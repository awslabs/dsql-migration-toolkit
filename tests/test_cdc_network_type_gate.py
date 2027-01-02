# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The CDC gate for network-address columns (v0.1.592, plan D13).

From v0.1.592 Schema Conversion keeps a PostgreSQL inet, cidr, macaddr or macaddr8 column
native on Aurora DSQL. Debezium sends such a value as a plain string, and a sink plugin older
than v58 binds it as varchar, which Aurora DSQL refuses (42804 on an insert or update, 42883 on
a delete's key compare): every change to such a table was dead-lettered under a false drift
banner. Start CDC keeps the plugin a stack was deployed with, so:

- Start CDC and Retry CDC refuse a captured table that has such a column on a stack whose sink
  plugin is older than v58 (or not identified), naming the plugin, v58 and Delete + Deploy of
  CDC infrastructure, before the submit that fixes the table set;
- the Full Load card warns before a Full load + CDC load on such a stack, when a redeploy still
  costs no stream position;
- the CDC step's older-plugin advisory says the redeploy also streams these columns.

The gate is pure at render time. A table the target catalog holds is judged by its live column
types (so a table created as text by v0.1.591 or earlier is never refused), any other by the
applied DDL. Deploy CDC infrastructure needs no gate: it registers the bundled plugin, which
streams them. Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import ast
import inspect
import pathlib
from types import SimpleNamespace

import pytest

from dsql_migrator.core import s3_provision
from dsql_migrator.core.models import MigrationMode, StepStatus
from dsql_migrator.core.target_introspector import build_inventory
from dsql_migrator.ui.data_migration import MigrationType

from tests.test_cdc_topic_names import (
    _INFRA_LOCK,
    _OPEN,
    _Reached,
    _counts,
    _loaded_state,
    _start_click,
)
from tests.test_g12_table_set_after_load import _Jobs
from tests.test_g128_deploy_review import _card, _inventory, _state
from tests.test_g131_table_list_warning import _loaded
from tests.test_ui_data_migration import _RecordingUi

_HEADER = "This CDC infrastructure cannot stream network-address columns"
_NAMES = ["app.hosts", "app.users"]


def _ddl(table, column_type):
    return f'CREATE TABLE "app"."{table}" ("id" bigint PRIMARY KEY, "ip" {column_type})'


# app.hosts keeps its inet column native; app.users has none.
_APPLIED = {
    "app.hosts": SimpleNamespace(target_ddl=_ddl("hosts", "inet")),
    "app.users": SimpleNamespace(target_ddl=_ddl("users", "text")),
}


def _fact(deployed="This CDC infrastructure was deployed with sink plugin v57."):
    return (
        "CDC cannot stream app.hosts on this CDC infrastructure: it has an inet, cidr, macaddr "
        "or macaddr8 column on Aurora DSQL, and a CDC sink plugin older than v58 sends such a "
        "value as varchar, which Aurora DSQL refuses for these types, so the sink would "
        f"dead-letter its changes (42804, or 42883 for a delete by such a key). {deployed}"
    )


_REMEDY = (
    "CDC infrastructure deployed with this version (sink plugin v58 or later) streams such a "
    "table: Delete CDC infrastructure and deploy it again (on MySQL, CDC then starts again from "
    "the Full Load's start point or your Manual start point; on PostgreSQL the teardown also "
    "drops the replication slot, and the Delete confirmation says what Start CDC then needs). "
    "Or leave such a table out of this CDC pipeline (it stays on Aurora DSQL as it is, and CDC "
    "and Validation skip it) and copy it in a Full load only migration once its writes stop."
)
_REFUSAL = f"{_fact()} {_REMEDY}"
_UNKNOWN = _fact("This CDC infrastructure was deployed with a sink plugin this version cannot "
                 "identify.")
_PRE_LOAD_ROUTES = (
    "Before the load, Delete CDC infrastructure and deploy it again: the new infrastructure "
    "gets this version's sink plugin (v58 or later), which streams such a table, and no stream "
    "position is lost yet, because the Full Load sets CDC's start point. Or the Full Load can "
    "still load such a table: after it, until CDC starts, untick it in the table list (it stays "
    "on Aurora DSQL as loaded; CDC and Validation skip it) and copy it again in a Full load "
    "only migration once its writes stop. Or leave it out before the load: "
)


def _with_applied(state, applied=None):
    state.set_applied_conversions(dict(_APPLIED if applied is None else applied),
                                  preserve_foreign_keys=True)
    return state


def _with_live(state, live, applied=None):
    """``state`` whose live exclusion inputs carry the target catalog's column types."""
    from dsql_migrator.ui.data_migration._models import ExclusionInputs

    applied = dict(_APPLIED if applied is None else applied)
    state.set_exclusion_inputs_resolver(lambda: ExclusionInputs(
        selected=list(_NAMES), applied=applied, preserve_foreign_keys=True,
        live_column_types=live))
    return state


# ---------------------------------------------------------------------------
# 1. The gate on its own
# ---------------------------------------------------------------------------


def test_the_sink_plugin_gate_is_v58() -> None:
    from dsql_migrator.core.cdc import (
        NETWORK_COLUMN_TYPES,
        NETWORK_TYPE_MIN_PLUGIN_VERSION,
        plugin_streams_network_types,
    )

    assert NETWORK_TYPE_MIN_PLUGIN_VERSION == "v58"
    assert NETWORK_COLUMN_TYPES == {"inet", "cidr", "macaddr", "macaddr8"}
    for plugin in ("v57", "v1", None, "", "x", "V58", "v58a", "58"):
        assert plugin_streams_network_types(plugin) is False, plugin
    for plugin in ("v58", "v59", "v100", " v58 "):
        assert plugin_streams_network_types(plugin) is True, plugin
    # Deploy CDC infrastructure registers the bundled plugin, so it never needs this gate.
    assert plugin_streams_network_types(s3_provision.PLUGIN_VERSION) is True


def test_the_refusal_names_the_tables_the_deployed_plugin_and_the_redeploy() -> None:
    # FAILS WITHOUT THE FIX: no such refusal; Start CDC streamed the table into dead letters.
    from dsql_migrator.core.cdc import CDC_NETWORK_TYPE_REMEDY, network_type_plugin_refusal

    assert CDC_NETWORK_TYPE_REMEDY == _REMEDY
    assert network_type_plugin_refusal(["app.hosts"], sink_plugin="v57") == _REFUSAL
    assert network_type_plugin_refusal(["app.hosts"], sink_plugin=" v57 ") == _REFUSAL
    # None (not read) and any value this version cannot identify are judged as the oldest.
    for plugin in (None, "", "custom"):
        assert network_type_plugin_refusal(["app.hosts"], sink_plugin=plugin) == (
            f"{_UNKNOWN} {_REMEDY}"), plugin
    assert network_type_plugin_refusal(["app.hosts"]) == f"{_UNKNOWN} {_REMEDY}"
    # v58 or later streams them; no table, nothing to say.
    assert network_type_plugin_refusal(["app.hosts"], sink_plugin="v58") is None
    assert network_type_plugin_refusal([], sink_plugin="v57") is None
    # Several: each once, at most five named, and the plural.
    many = [f"app.t{i}" for i in range(7)] + ["app.t0"]
    text = network_type_plugin_refusal(many, sink_plugin="v50")
    assert text.startswith(
        "CDC cannot stream app.t0, app.t1, app.t2, app.t3, app.t4 and 2 more on this CDC "
        "infrastructure: each has an inet")
    assert "dead-letter their changes" in text
    assert "deployed with sink plugin v50." in text


def test_the_dotted_table_refusal_text_is_unchanged() -> None:
    # The redeploy sentence is now shared; the dotted-table fact still reads as before.
    from dsql_migrator.core.cdc import _old_plugin_fact

    assert _old_plugin_fact(["shop.orders.v2"], "v56") == (
        "CDC cannot stream shop.orders.v2 on this CDC infrastructure: it was deployed with CDC "
        "sink plugin v56, which reads every '.' in a table's qualified name as the one between "
        "its database or schema and its table, so each change to such a table would fail or "
        "land in another table. CDC infrastructure deployed with this version (sink plugin v57 "
        "or later) streams it: Delete CDC infrastructure and deploy it again (on MySQL, CDC "
        "then starts again from the Full Load's start point or your Manual start point; on "
        "PostgreSQL the teardown also drops the replication slot, and the Delete confirmation "
        "says what Start CDC then needs).")


# ---------------------------------------------------------------------------
# 2. Which tables: the live target where the catalog holds the table, else the applied DDL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("spelled", ["inet", "cidr", "macaddr", "macaddr8", "INET",
                                     "pg_catalog.inet"])
def test_each_network_type_in_the_applied_ddl_counts(spelled) -> None:
    from dsql_migrator.ui.data_migration._models import cdc_network_type_tables

    applied = {"app.hosts": SimpleNamespace(target_ddl=_ddl("hosts", spelled))}
    assert cdc_network_type_tables(["app.hosts"], applied=applied) == ["app.hosts"]


def test_a_text_column_an_array_and_an_unknown_table_do_not_count() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_network_type_tables

    applied = {
        "app.users": SimpleNamespace(target_ddl=_ddl("users", "text")),
        "app.arr": SimpleNamespace(target_ddl=_ddl("arr", "jsonb")),
        "app.bad": SimpleNamespace(target_ddl="not a CREATE TABLE"),
    }
    names = ["app.users", "app.arr", "app.bad", "app.unknown"]
    assert cdc_network_type_tables(names, applied=applied) == []
    assert cdc_network_type_tables(names) == []
    # The live catalog's ARRAY (an inet[] read as such) is not a network column either.
    assert cdc_network_type_tables(
        ["app.arr"], live_column_types={"app.arr": {"id": "bigint", "ip": "ARRAY"}}) == []


def test_the_live_target_column_type_decides_where_the_catalog_holds_the_table() -> None:
    # A table created as text by 0.1.591 (or edited to text) is never counted, whatever the
    # applied DDL says now; one the live target holds as inet is, whatever it says.
    from dsql_migrator.ui.data_migration._models import cdc_network_type_tables

    live = {"app.hosts": {"id": "bigint", "ip": "text"},
            "app.users": {"id": "bigint", "ip": "inet"}}
    assert cdc_network_type_tables(_NAMES, applied=_APPLIED, live_column_types=live) == [
        "app.users"]
    # A table the catalog does not hold yet is judged by its applied DDL.
    assert cdc_network_type_tables(
        _NAMES, applied=_APPLIED, live_column_types={"app.users": {"ip": "text"}}) == [
        "app.hosts"]
    assert cdc_network_type_tables(_NAMES + ["app.hosts"], applied=_APPLIED) == ["app.hosts"]


def test_the_ui_refusal_reads_no_type_on_a_stack_that_streams_them(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _models

    def _boom(*_a, **_k):
        raise AssertionError("a v58 stack reads no column type")

    monkeypatch.setattr(_models, "cdc_network_type_tables", _boom)
    assert _models.cdc_network_type_refusal(_NAMES, sink_plugin="v58", applied=_APPLIED) is None


def test_the_ui_refusal_judges_the_target_and_the_deployed_plugin() -> None:
    # FAILS WITHOUT THE FIX: no such gate.
    from dsql_migrator.ui.data_migration._models import cdc_network_type_refusal

    assert cdc_network_type_refusal(_NAMES, sink_plugin="v57", applied=_APPLIED) == _REFUSAL
    assert cdc_network_type_refusal(_NAMES, sink_plugin="v58", applied=_APPLIED) is None
    # A target created as text by an earlier version streams on any plugin.
    text_live = {"app.hosts": {"id": "bigint", "ip": "text"}}
    assert cdc_network_type_refusal(
        _NAMES, sink_plugin="v57", applied=_APPLIED, live_column_types=text_live) is None
    # None is judged as the oldest.
    assert cdc_network_type_refusal(_NAMES, sink_plugin=None, applied=_APPLIED) == (
        f"{_UNKNOWN} {_REMEDY}")
    # No applied conversion and no catalog: unknown, no claim.
    assert cdc_network_type_refusal(_NAMES, sink_plugin="v57") is None


def test_the_target_catalog_column_types_reach_the_state() -> None:
    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.data_migration._models import (
        ExclusionInputs,
        live_target_column_types_of,
        live_target_columns_of,
    )

    target = build_inventory(
        [("app", "hosts", "BASE TABLE"), ("app", "v", "VIEW")],
        [("app", "hosts", "id", "bigint", "NO"), ("app", "hosts", "ip", "inet", "YES"),
         ("app", "v", "ip", "text", "YES")],
        [],
    )
    assert live_target_column_types_of(target) == {"app.hosts": {"id": "bigint", "ip": "inet"}}
    assert set(live_target_column_types_of(target)) == set(live_target_columns_of(target))
    assert live_target_column_types_of(None) is None
    # The new field is last and optional: every positional construction keeps its meaning.
    assert ExclusionInputs(["app.hosts"], {}, True, None).live_column_types is None
    state = DataMigrationState()
    assert state.live_target_column_types() is None
    _with_live(state, {"app.hosts": {"ip": "inet"}})
    assert state.live_target_column_types() == {"app.hosts": {"ip": "inet"}}


def test_the_screens_live_inputs_carry_the_catalog_column_types(monkeypatch) -> None:
    import dsql_migrator.ui.data_migration as dm
    from dsql_migrator.core.models import SourceType

    from tests.test_exclusion_review_fixes import _state as _plain_state, _t

    monkeypatch.setattr(dm, "migratable_table_names", lambda inv_, *_a: [t.name for t in inv_.tables])
    monkeypatch.setattr(dm, "default_migration_selection", lambda *_a: [])
    inv = dm.SourceInventory(tables=[_t("app.hosts", ["id", "ip"])])
    targets = [None]
    conv_state = SimpleNamespace(generated_node_ids=None, chosen_node_ids=None,
                                 edited_target_ddls={}, preserve_foreign_keys=True)
    state = _plain_state()
    state.set_exclusion_inputs_resolver(dm.make_exclusion_inputs_resolver(
        state, inventory_fn=lambda: inv, target_inventory_fn=lambda: targets[0],
        conv_state=conv_state,
        session=SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.MYSQL))))
    assert state.live_target_column_types() is None
    targets[0] = build_inventory(
        [("app", "hosts", "BASE TABLE")], [("app", "hosts", "ip", "text", "YES")], [])
    assert state.live_target_column_types() == {"app.hosts": {"ip": "text"}}


# ---------------------------------------------------------------------------
# 3. Start CDC and Retry CDC hold; the advisory says the redeploy fixes it
# ---------------------------------------------------------------------------


def _start_section(monkeypatch, state, names=_NAMES):
    from dsql_migrator.ui.data_migration import _cdc_ui

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw)
    )
    state.set_prereq_gated_mode(MigrationMode.CDC)  # the CDC checks passed (they gate first)
    ui = _RecordingUi()
    _cdc_ui._render_cdc_start_button(
        ui, state, _Jobs({}), lambda: None, inventory=_inventory(names), session=None,
    )
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    return [n for n in notices if n.get("header") == _HEADER], start, ui


@pytest.mark.parametrize("deployed", [None, "v57"])
def test_the_start_section_holds_start_on_an_older_plugin(monkeypatch, deployed) -> None:
    # FAILS WITHOUT THE FIX: Start CDC was offered, and every change to app.hosts was
    # dead-lettered (42804) under a false drift banner.
    state = _with_applied(_state(_NAMES, phase="infra"))
    state.set_cdc_deployed_plugin_version(deployed)
    hits, start, ui = _start_section(monkeypatch, state)
    fact = _fact() if deployed else _UNKNOWN
    body = f"{fact} {_REMEDY} The table picker is locked. {_INFRA_LOCK}"
    assert [(h["tone"], h["body"]) for h in hits] == [("error", body)]
    assert "disable" in start.props_seen
    assert body in ui.tooltips


@pytest.mark.parametrize("case", ["v58", "text target", "no network column"])
def test_the_start_section_lets_start_through(monkeypatch, case) -> None:
    state = _state(_NAMES, phase="infra")
    if case == "v58":
        _with_applied(state)
        state.set_cdc_deployed_plugin_version("v58")
    elif case == "text target":
        # The applied DDL says inet; the live table (created as text by 0.1.591) decides.
        _with_live(state, {"app.hosts": {"id": "bigint", "ip": "text"}})
        assert state.live_target_column_types() == {"app.hosts": {"id": "bigint", "ip": "text"}}
        state.set_cdc_deployed_plugin_version("v57")
    else:
        _with_applied(state, {"app.users": _APPLIED["app.users"]})
        state.set_cdc_deployed_plugin_version("v57")
    hits, _start, ui = _start_section(monkeypatch, state)
    assert hits == []
    assert not [t for t in ui.tooltips if "network" in t or "inet" in t]


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
def test_start_and_retry_refuse_before_the_submit(monkeypatch, retry) -> None:
    # FAILS WITHOUT THE FIX: the Start was submitted on the v57 stack.
    from dsql_migrator.ui.data_migration import table_set_editable_after_load

    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))})
    state = _with_applied(_loaded_state(_NAMES))
    state.set_cdc_deployed_plugin_version("v57")
    hits, submitted = _start_click(monkeypatch, state, jobs, _NAMES, retry=retry, header=_HEADER)
    assert [(h["tone"], h["body"]) for h in hits] == [("error", f"{_REFUSAL} {_OPEN}")]
    assert submitted == []
    assert state.cdc_ops_window_start is None
    assert table_set_editable_after_load(state, jobs) is True


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
@pytest.mark.parametrize("case", ["v58", "text target"])
def test_start_and_retry_go_on_where_the_sink_streams_them(monkeypatch, retry, case) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))})
    state = _loaded_state(_NAMES)
    if case == "v58":
        _with_applied(state)
        state.set_cdc_deployed_plugin_version("v58")
    else:
        _with_live(state, {"app.hosts": {"id": "bigint", "ip": "text"}})
        assert state.live_target_column_types() == {"app.hosts": {"id": "bigint", "ip": "text"}}
        state.set_cdc_deployed_plugin_version("v57")
    # Past the gate, the Start builds the connector configuration (spied on here).
    monkeypatch.setattr(
        _cdc_ui, "dispatch_source_config", lambda *_a, **_k: (_ for _ in ()).throw(_Reached()))
    with pytest.raises(_Reached):
        _start_click(monkeypatch, state, jobs, _NAMES, retry=retry, header=_HEADER)


def test_a_refused_table_read_in_parts_is_named_as_one_that_cannot_be_deselected() -> None:
    # As the topic-name hold says it (G137): only a refused table read in parts is named.
    from dsql_migrator.ui.data_migration._cdc_ui import (
        _network_type_context,
        _network_type_hold_remedy,
    )

    from tests.test_cdc_topic_names import _split_job

    state = _with_applied(_loaded_state(_NAMES))
    state.set_cdc_deployed_plugin_version("v57")
    context = _network_type_context(state, deploy=False)
    split = _Jobs({"job-1": _split_job(_NAMES, split={"app.hosts"})})
    text = _network_type_hold_remedy(_REFUSAL, state, split, None, _NAMES, context)
    assert text.startswith(f"{_REFUSAL} {_OPEN} The Full Load read app.hosts in parts, so it "
                           "cannot be deselected")
    other = _Jobs({"job-1": _split_job(_NAMES, split={"app.users"})})
    assert _network_type_hold_remedy(_REFUSAL, state, other, None, _NAMES, context) == (
        f"{_REFUSAL} {_OPEN}")


def test_the_context_reads_the_types_only_for_an_older_plugin(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import _network_type_context

    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v58")
    state = _with_live(_state(_NAMES, phase="infra"), {"app.hosts": {"ip": "inet"}})
    state.set_cdc_deployed_plugin_version("v57")
    # DELIBERATE v0.1.592 follow-up update: the context carries the columns CDC does not
    # send (``uncaptured``, as the caller passes it), which no check counts.
    assert _network_type_context(state, deploy=False) == {
        "sink_plugin": "v57", "applied": dict(_APPLIED),
        "live_column_types": {"app.hosts": {"ip": "inet"}}, "uncaptured": None}
    assert _network_type_context(state, deploy=False, uncaptured={"app.hosts": {"ip"}}) == {
        "sink_plugin": "v57", "applied": dict(_APPLIED),
        "live_column_types": {"app.hosts": {"ip": "inet"}}, "uncaptured": {"app.hosts": {"ip"}}}
    assert _network_type_context(state, deploy=True, uncaptured={"app.hosts": {"ip"}}) == {
        "sink_plugin": "v58", "applied": {}, "live_column_types": None, "uncaptured": None}
    state.set_cdc_deployed_plugin_version("v58")
    assert _network_type_context(state, deploy=False) == {
        "sink_plugin": "v58", "applied": {}, "live_column_types": None, "uncaptured": None}


def test_the_older_plugin_advisory_says_the_redeploy_streams_them(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the advisory named only the sink fixes since the deployed plugin.
    from dsql_migrator.ui.data_migration import DataMigrationState

    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_plugin_version("v57")
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v58")
    (hit,) = _card(state, monkeypatch)
    assert hit["body"] == (
        "It was deployed with CDC plugins v57, and this version of the tool bundles v58. Start "
        "CDC keeps the plugins a stack was deployed with, so the fixes made since v57 do "
        "not reach this pipeline, nor can it stream an inet, cidr, macaddr or macaddr8 column "
        "(Start CDC refuses a table that has one), until you Delete CDC infrastructure and "
        "deploy it again, which registers v58. The Delete confirmation says what deleting also "
        "removes.")
    # A plugin that streams them gets the advisory as before, without the clause. DELIBERATE
    # sink plugin v59 update: v59 changed only dead-letter text, so a v58 stack gets an info
    # notice instead (test_sink_plugin_v59_unfit_column_note); a bump that changes what the
    # sink writes keeps this warning.
    from dsql_migrator.core import cdc

    state.set_cdc_deployed_plugin_version("v58")
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v60")
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", "v60")
    (hit,) = _card(state, monkeypatch)
    assert hit["tone"] == "warning"
    assert "inet" not in hit["body"]
    assert "do not reach this pipeline until you Delete CDC infrastructure" in hit["body"]


# ---------------------------------------------------------------------------
# 4. Before a Full load + CDC load: a warning on the Full Load card, never a hold
# ---------------------------------------------------------------------------


def test_the_pre_load_warning_on_a_stack_deployed_with_an_older_plugin() -> None:
    # FAILS WITHOUT THE FIX: nothing was said before the load; Start CDC then refused (with
    # this gate) or dead-lettered (without it), and on PostgreSQL the Delete + Deploy that
    # fixes it after the load drops the replication slot the load created.
    from dsql_migrator.ui.data_migration import (
        data_migration_exclusion_block,
        pre_load_network_type_warning,
    )

    inv = _inventory(_NAMES)
    state = _with_applied(_state(_NAMES, phase="infra"))
    state.set_cdc_deployed_plugin_version("v57")
    assert pre_load_network_type_warning(state, _Jobs({}), None, inv) == (
        _HEADER,
        f"{_fact()} Start CDC refuses a capture holding such a table. {_PRE_LOAD_ROUTES}"
        f"The table picker is locked. {_INFRA_LOCK}",
    )
    # Never a hold.
    assert data_migration_exclusion_block(state, _Jobs({}), None, inv) is None


def test_the_pre_load_routes_and_warning() -> None:
    from dsql_migrator.ui.data_migration._models import (
        CDC_NETWORK_TYPE_HEADER,
        PRE_LOAD_SPLIT_CARVE_OUT,
        cdc_pre_load_network_type_routes,
        cdc_pre_load_network_type_warning,
    )

    assert CDC_NETWORK_TYPE_HEADER == _HEADER
    assert cdc_pre_load_network_type_routes(None) == _PRE_LOAD_ROUTES + _OPEN
    assert cdc_pre_load_network_type_routes("Locked — X.", split=True) == (
        _PRE_LOAD_ROUTES.removesuffix(" Or leave it out before the load: ")
        + PRE_LOAD_SPLIT_CARVE_OUT + " Or leave it out before the load: "
        + "The table picker is locked. Locked — X.")
    for planned in (True, False):
        assert cdc_pre_load_network_type_warning(
            _NAMES, planned=planned, table_lock=None, sink_plugin="v57", applied=_APPLIED) == (
            _HEADER,
            f"{_fact()} Start CDC refuses a capture holding such a table. {_PRE_LOAD_ROUTES}"
            + _OPEN,
        )
    assert cdc_pre_load_network_type_warning(
        _NAMES, planned=True, table_lock=None, sink_plugin="v58", applied=_APPLIED) is None


def test_the_pre_load_warning_follows_the_state(monkeypatch) -> None:
    from dsql_migrator.core.models import MigrationJob
    from dsql_migrator.ui.data_migration import pre_load_network_type_warning

    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v58")
    inv, jobs = _inventory(_NAMES), _Jobs({})
    # No stack yet: the deploy registers the bundled plugin, which streams them.
    assert pre_load_network_type_warning(_with_applied(_state(_NAMES)), jobs, None, inv) is None
    # A stack deployed with v58, and one with v57 whose target holds the column as text, as
    # the applied DDL does.
    v58 = _with_applied(_state(_NAMES, phase="infra"))
    v58.set_cdc_deployed_plugin_version("v58")
    assert pre_load_network_type_warning(v58, jobs, None, inv) is None
    all_text = {"app.hosts": SimpleNamespace(target_ddl=_ddl("hosts", "text")),
                "app.users": _APPLIED["app.users"]}
    text = _with_live(_state(_NAMES, phase="infra"), {"app.hosts": {"ip": "text"}},
                      applied=all_text)
    text.set_cdc_deployed_plugin_version("v57")
    assert pre_load_network_type_warning(text, jobs, None, inv) is None
    # v0.1.593 A6: the target holds it as text but the applied DDL has inet, which a Drop &
    # reload re-creates it with -- warned about, and the warning says why.
    reloaded = _with_live(_state(_NAMES, phase="infra"), {"app.hosts": {"ip": "text"}})
    reloaded.set_cdc_deployed_plugin_version("v57")
    (header, body) = pre_load_network_type_warning(reloaded, jobs, None, inv)
    assert header == _HEADER
    assert body.startswith("A Drop & reload, or an Apply with Replace existing objects, "
                           "re-creates app.hosts from Schema Conversion's DDL with an inet")
    # This session's deploy is creating the stack: the bundled plugin, whatever was read last.
    deploying = _with_applied(_state(_NAMES))
    deploying.set_cdc_deployed_plugin_version("v57")
    deploying.set_cdc_deploy_job_id("d-1", kind="infra")
    running = _Jobs({"d-1": MigrationJob(job_id="d-1", status="RUNNING", chunks=[])})
    assert pre_load_network_type_warning(deploying, running, None, inv) is None
    # Full load only, CDC only, after a load, once CDC started: nothing to say.
    for mtype in (MigrationType.FULL_LOAD_ONLY, MigrationType.CDC_ONLY):
        other = _with_applied(_state(_NAMES, mtype, phase="infra"))
        other.set_cdc_deployed_plugin_version("v57")
        assert pre_load_network_type_warning(other, jobs, None, inv) is None, mtype
    loaded = _with_applied(_state(_NAMES, phase="infra"))
    loaded.set_cdc_deployed_plugin_version("v57")
    loaded.job_id = "job-1"
    assert pre_load_network_type_warning(loaded, jobs, None, inv) is None


def _render_card(monkeypatch, *, job, warning):
    from dsql_migrator.ui import data_migration as dm
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    from tests.test_g12_table_set_after_load import _VerifiedSession
    from tests.test_ui_data_migration import _ConfirmDialogUi

    notices: list = []
    real_notice = fl.render_notice

    def _notice(ui, *, tone, header, body="", **k):
        notices.append((tone, header, body))
        return real_notice(ui, tone=tone, header=header, body=body, **k)

    monkeypatch.setattr(fl, "render_notice", _notice)
    monkeypatch.setattr(fl, "_render_full_load_progress", lambda *a, **k: None)
    state = _state(_NAMES)
    if job is not None:
        state.job_id = job.job_id
    noop = lambda *_a, **_k: None  # noqa: E731
    dm._render_full_load_step(
        _ConfirmDialogUi(), state, _Jobs({} if job is None else {job.job_id: job}),
        _VerifiedSession(),
        job=job, status=StepStatus.NOT_STARTED if job is None else StepStatus.DONE,
        selected_names=_NAMES, guard_reason=None, pre_load_network_warning=warning,
        start_full_load=noop, retry_failed_load=noop, reload_table=noop,
        accept_quarantine_and_continue=noop, stop_full_load=noop, refresh=noop,
        retry_tables=noop, schema_recreate_candidates=lambda: [],
    )
    return [n for n in notices if n[1] == _HEADER]


def test_the_full_load_card_warns_before_the_load(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the card took no such warning.
    warning = (_HEADER, "BODY")
    assert _render_card(monkeypatch, job=None, warning=warning) == [
        ("warning", _HEADER, "BODY")]
    # Once a load ran, Start CDC's hold speaks instead.
    assert _render_card(
        monkeypatch, job=_loaded(_NAMES, _counts(_NAMES)), warning=warning) == []


def test_the_screen_hands_the_network_warning_to_the_full_load_card() -> None:
    import dsql_migrator.ui.data_migration as dm

    tree = ast.parse(inspect.getsource(dm.build_data_migration_screen))
    (step,) = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
               and getattr(n.func, "id", None) == "_render_full_load_step"]
    (kw,) = [k for k in step.keywords if k.arg == "pre_load_network_warning"]
    assert ast.unparse(kw.value) == "_network_type_warning"
    (assign,) = [n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                 and any(getattr(t, "id", None) == "_network_type_warning" for t in n.targets)]
    assert ast.unparse(assign.value.func) == "pre_load_network_type_warning"
    # The gate every Full Load entry point reads never judges the types.
    assert "cdc_network_type_refusal" not in inspect.getsource(dm.data_migration_exclusion_block)


# ---------------------------------------------------------------------------
# 5. Wiring: next to every Start CDC / Retry CDC topic-name check, for the deployed plugin
# ---------------------------------------------------------------------------


def _calls(path, wanted):
    tree = ast.parse(path.read_text())
    found = []
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for node in ast.walk(fn):
                if isinstance(node, ast.Call) and getattr(node.func, "id", None) in wanted:
                    found.append((fn.name, node.func.id, node))
    return found


def test_every_start_surface_judges_network_types_for_the_deployed_plugin() -> None:
    # FAILS WITHOUT THE FIX: no surface judged them. Each check sits beside a topic-name check
    # judged for the deployed plugin (Start CDC's section and its click, which Retry CDC
    # takes), and the Full Load card judges for the stack the next CDC operation judges for.
    import dsql_migrator.ui as ui_pkg

    root = pathlib.Path(ui_pkg.__file__).parent
    contexts: dict = {}
    uncaptured: dict = {}
    refusals: set = set()
    catalog_only: dict = {}
    topic_starts: set = set()
    for path in sorted(root.rglob("*.py")):
        if path.name == "_models.py":
            continue
        for fn, callee, call in _calls(path, {"_network_type_context", "cdc_network_type_refusal",
                                              "_topic_name_context"}):
            deploy = [ast.unparse(k.value) for k in call.keywords if k.arg == "deploy"]
            if callee == "_network_type_context":
                contexts.setdefault(fn, set()).update(deploy)
                uncaptured.setdefault(fn, set()).update(
                    ast.unparse(k.value) for k in call.keywords if k.arg == "uncaptured")
            elif callee == "cdc_network_type_refusal":
                spread = [ast.unparse(k.value) for k in call.keywords if k.arg is None]
                assert spread == ["_network_context"], (path.name, fn, call.lineno)
                refusals.add(fn)
                catalog_only.setdefault(fn, set()).update(
                    ast.unparse(k.value) for k in call.keywords if k.arg == "catalog_only")
            elif deploy == ["False"] and fn != "_topic_name_hold_remedy":
                topic_starts.add(fn)
    # DELIBERATE step 6 review update: Start CDC's dialog and its job (which Retry CDC takes)
    # also judge the live target (_live_network_type_context, for the deployed plugin).
    # DELIBERATE v0.1.592 follow-up update: the job falls back to the step's own judgement
    # when the live target cannot be read.
    assert contexts == {
        "_render_cdc_start_button": {"False"},
        "_captured_tables_refusal": {"False"},
        "_start_cdc_deploy": {"False"},  # its job's
        "_live_network_type_context": {"False"},
        "_work": {"False"},
        "_pre_load_cdc_warning": {"not (planned and prep == 'ready')"},
    }
    # Every Start / Retry surface leaves out the columns CDC does not send (the pre-load
    # warning adds them to the context only when its plugin cannot stream such a column).
    assert uncaptured == {
        "_render_cdc_start_button": {"cdc_uncaptured_columns(_capture)"},
        "_captured_tables_refusal": {"cdc_uncaptured_columns(capture)"},
        "_start_cdc_deploy": {"cdc_uncaptured_columns(_capture)"},
        "_live_network_type_context": {"uncaptured"},
        "_work": {"cdc_uncaptured_columns(_capture)"},
        "_pre_load_cdc_warning": set(),
    }
    assert topic_starts == {"_render_cdc_start_button", "_captured_tables_refusal"}
    assert refusals == topic_starts | {"_cdc_start_checks", "_start_cdc_deploy", "_work"}
    # The two checks before the live read leave a table judged by its DDL alone to it on
    # PostgreSQL; the live read's own judgement (dialog, job) has nothing to leave out.
    # DELIBERATE v0.1.592 follow-up update: when the job cannot read the live target, it
    # leaves such a table out of the refusal too, and stops with cdc_network_type_unread.
    assert catalog_only == {
        "_render_cdc_start_button": {"_network_catalog_only"},
        "_captured_tables_refusal": {"_network_catalog_only"},
        "_start_cdc_deploy": {"_network_catalog_only"},
        "_cdc_start_checks": set(),
        "_work": {"_network_catalog_only"},
    }
