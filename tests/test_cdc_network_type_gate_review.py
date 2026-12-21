# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The step 6 review of the CDC network-type gate (v0.1.592, plan D13).

- **Fix target schema** on a stack whose sink plugin is older than v58: a source ADD COLUMN of
  an inet, cidr, macaddr or macaddr8 column (which Schema Conversion and the drift plan now
  keep native) is held, never added as that type -- the sink would bind its values as varchar
  and dead-letter every change to the table (42804) instead of failing on the missing column.
  The notice names the redeploy and the text column this plugin streams, with its statement.
- **Start CDC reads the live target.** The catalog the Start section judges by is not read
  again after a reload, and a reload re-creates a table from Schema Conversion's DDL (inet
  since 0.1.592), so a table created as text by 0.1.591 and reloaded since read as text
  there. The Start CDC dialog (before the submit, while the table can still be left out) and
  the Start CDC job (which Retry CDC takes; the submit fixed the table set, so the redeploy
  alone) read the target's network-type columns: one catalog query, for a PostgreSQL source
  on such a stack only, when a captured table's applied DDL or catalog read has one.
- **An applied DDL the parser cannot read** (an inet containment operator in a GENERATED
  expression is one) counts when a column definition in it declares such a type, instead of
  "unknown, no claim", which let exactly such a table through.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import SourceType

from tests.test_cdc_network_type_gate import _HEADER, _REFUSAL, _with_applied, _with_live

_OPEN = "Deselect tables in the table picker."
_REDEPLOY = (
    "CDC infrastructure deployed with this version (sink plugin v58 or later) streams such a "
    "table: Delete CDC infrastructure and deploy it again (on MySQL, CDC then starts again from "
    "the Full Load's start point or your Manual start point; on PostgreSQL the teardown also "
    "drops the replication slot, and the Delete confirmation says what Start CDC then needs)."
)


# ---------------------------------------------------------------------------
# 1. Fix target schema holds a network-type ADD COLUMN on an older sink plugin
# ---------------------------------------------------------------------------


def _live(*columns):
    from dsql_migrator.core.cdc_catalog_drift import LiveColumn, LiveTable

    return LiveTable(
        columns=tuple(LiveColumn(n, t, n != "id", False, i) for i, (n, t) in enumerate(columns)),
        primary_key=frozenset({"id"}),
    )


def _plan(hold, *columns, target=("id",)):
    from dsql_migrator.core.cdc_schema_evolve import plan_target_fix

    return plan_target_fix(
        "public.hosts", _live(("id", "bigint"), *columns), list(target), record_key=["id"],
        rule_matches={}, source_type=SourceType.POSTGRES, hold_network_types=hold,
    )


@pytest.mark.parametrize("spelled", ["inet", "cidr", "macaddr", "macaddr8"])
def test_the_fix_plan_holds_a_network_column_the_deployed_plugin_cannot_stream(spelled) -> None:
    # FAILS WITHOUT THE FIX: the plan applied ALTER TABLE ... ADD COLUMN "ip" inet on a v57
    # stack, whose sink then bound ip as varchar and dead-lettered every change (42804).
    from dsql_migrator.core.cdc_schema_evolve import HELD_NETWORK_PLUGIN, HeldColumn

    held = _plan(True, ("ip", spelled), ("note", "text"))
    assert [s.ddl for s in held.steps] == ['ALTER TABLE "public"."hosts" ADD COLUMN "note" text']
    assert held.held == (
        HeldColumn("ip", HELD_NETWORK_PLUGIN,
                   ddl=f'ALTER TABLE "public"."hosts" ADD COLUMN "ip" {spelled}'),
    )
    assert held.offers_fix is True
    # A stack whose plugin streams them (and the re-check's ``fixable``) adds it as that type.
    added = _plan(False, ("ip", spelled), ("note", "text"))
    assert [s.ddl for s in added.steps] == [
        f'ALTER TABLE "public"."hosts" ADD COLUMN "ip" {spelled}',
        'ALTER TABLE "public"."hosts" ADD COLUMN "note" text',
    ]
    assert added.held == ()


def test_only_network_types_are_held() -> None:
    plan = _plan(True, ("note", "text"), ("ips", "inet[]"), ("raw", "bytea"))
    assert plan.held == ()
    # An array of one is not a column type Aurora DSQL takes: skipped as before.
    assert [s.column for s in plan.steps] == ["note", "raw"]
    assert [s.column for s in plan.skipped] == ["ips"]


def _notices(plan, *, migration_type=None, sink_plugin="v57"):
    from dsql_migrator.ui.data_migration._cdc_drift_fix import _fix_held_notices

    return _fix_held_notices(
        plan, "public.hosts", migration_type=migration_type, is_pg=True,
        sink_plugin=sink_plugin,
    )


def test_the_held_notice_names_the_plugin_the_redeploy_and_the_text_column() -> None:
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.data_migration._cdc_drift_fix import _fix_runbook, _fix_still_sent

    plan = _plan(True, ("ip", "inet"))
    ((header, body, code),) = _notices(plan)
    assert header == "ip is not added: this CDC infrastructure cannot stream it"
    assert body.startswith(
        "The source added ip to public.hosts with an inet, cidr, macaddr or macaddr8 type, "
        "which Aurora DSQL keeps. This CDC infrastructure was deployed with sink plugin v57. "
        "A sink plugin older than v58 sends such a value as varchar, which Aurora DSQL refuses "
        "for these types, so with it added every insert and update that carries it would "
        "still be dead-lettered (42804). To keep its type: Stop CDC, Delete CDC infrastructure "
        "and deploy it again")
    assert "On PostgreSQL, choose 'Re-snapshot every table instead'" in body
    assert "Or add it as text, which this sink plugin streams, with the statement below." in body
    # Full load + CDC: the backfill keeps the column text through the reload.
    assert "change its type to text in Schema Conversion" in body
    assert code == 'ALTER TABLE "public"."hosts" ADD COLUMN "ip" text;'
    # CDC only has no reload to backfill from.
    ((_h, cdc_only, _c),) = _notices(plan, migration_type=MigrationType.CDC_ONLY)
    assert "correct them on Aurora DSQL by hand" in cdc_only
    assert "Schema Conversion" not in cdc_only
    # A plugin not read is named as one this version cannot identify.
    ((_h, unknown, _c),) = _notices(plan, sink_plugin=None)
    assert "deployed with a sink plugin this version cannot identify." in unknown
    # CDC still sends it, so its inserts and updates stay set aside after the other adds.
    mixed = _plan(True, ("ip", "inet"), ("note", "text"))
    assert _fix_still_sent(mixed) == ["ip"]
    assert _fix_runbook(mixed, migration_type=None).startswith(
        "Inserts and updates to this table that carry ip are still set aside after this")


def test_several_held_columns_share_one_notice() -> None:
    plan = _plan(True, ("ip", "inet"), ("mac", "macaddr"))
    ((header, body, code),) = _notices(plan)
    assert header == "ip, mac are not added: this CDC infrastructure cannot stream them"
    assert "run each statement below on its own" in body
    assert code.splitlines() == [
        'ALTER TABLE "public"."hosts" ADD COLUMN "ip" text;',
        'ALTER TABLE "public"."hosts" ADD COLUMN "mac" text;',
    ]


def _fix_dialog(monkeypatch, plugin):
    """The REAL Fix target schema dialog for app.orders on a PostgreSQL CDC pipeline whose
    stack was deployed with sink plugin ``plugin``; the source added ``ip inet``."""
    from tests.test_ui_data_migration import (
        _g2_fake_nicegui,
        _g2_logged,
        _g2_session,
        _g2_tones,
        _g4_state,
        _g4_stub_fix_dialog,
        _g4_target_config,
        _g6_open,
    )

    _g2_fake_nicegui(monkeypatch)
    _g2_logged(monkeypatch)
    tones = _g2_tones(monkeypatch)
    session = _g2_session(pg=True)
    session.set_target(_g4_target_config())
    state = _g4_state(session, pg=True)
    state.set_cdc_deployed_plugin_version(plugin)
    seen = _g4_stub_fix_dialog(
        monkeypatch, source_columns=[("id", "integer"), ("notes", "text"), ("ip", "inet")],
        target_columns=("id", "notes"), added={"ip"},
    )
    return _g6_open(session, state), tones, seen


@pytest.mark.parametrize("plugin", ["v57", None])
def test_the_fix_dialog_holds_the_column_on_an_older_plugin(monkeypatch, plugin) -> None:
    # FAILS WITHOUT THE FIX: the dialog offered "Apply 1 statement(s)" for ADD COLUMN "ip" inet.
    from tests.test_ui_data_migration import _g6_applies

    ui, tones, _seen = _fix_dialog(monkeypatch, plugin)
    assert _g6_applies(ui) == []
    held = [(t, h) for t, h, _b in tones if h.startswith("ip is not added")]
    assert held == [("warning", "ip is not added: this CDC infrastructure cannot stream it")]
    assert 'ALTER TABLE "app"."orders" ADD COLUMN "ip" text;' in ui.texts
    assert not [t for t in ui.texts if 'ADD COLUMN "ip" inet' in t]


def test_the_fix_dialog_adds_it_natively_on_a_plugin_that_streams_it(monkeypatch) -> None:
    from tests.test_ui_data_migration import _g6_applies, _g6_click

    ui, tones, seen = _fix_dialog(monkeypatch, "v58")
    assert not [h for _t, h, _b in tones if h.startswith("ip is not added")]
    (apply,) = _g6_applies(ui)
    _g6_click(apply)
    assert [s.ddl for s in seen["plans"][0].steps] == [
        'ALTER TABLE "app"."orders" ADD COLUMN "ip" inet']


# ---------------------------------------------------------------------------
# 2. Start CDC reads the live target: a reload may have re-created a table natively
# ---------------------------------------------------------------------------

_ORDERS_DDL = 'CREATE TABLE "app"."orders" ("id" integer PRIMARY KEY, "qty" integer, "ip" inet)'
# The catalog read before the reload.
_STALE = {"app.orders": {"id": "integer", "qty": "integer", "ip": "text"}}


def _reloaded_state(*, plugin="v57", live=_STALE):
    """Full load + CDC on PostgreSQL: the target catalog was read while app.orders was text
    (created by 0.1.591); a Drop & reload since re-created it from the applied DDL (inet)."""
    from tests.test_g25_pg_r4 import _fresh

    state = _fresh()
    state.set_cdc_deployed_plugin_version(plugin)
    state.set_exclusion_inputs_resolver(_resolver(live))
    return state


def _resolver(live):
    from dsql_migrator.ui.data_migration._models import ExclusionInputs

    applied = {"app.orders": SimpleNamespace(target_ddl=_ORDERS_DDL)}
    return lambda: ExclusionInputs(
        selected=["app.orders"], applied=applied, preserve_foreign_keys=True,
        live_column_types=live)


def _target(monkeypatch, found):
    """The live target catalog: ``found`` ({table: {column: type}}), or raises if an
    exception; returns the reads made."""
    from dsql_migrator.core import target_introspector
    from dsql_migrator.ui.data_migration import _cdc_ui

    reads: list = []

    def _read(*, connection_factory):
        reads.append(connection_factory)
        if isinstance(found, Exception):
            raise found
        return found

    monkeypatch.setattr(target_introspector, "target_network_columns", _read)
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: "connect")
    # ...with no trigger on the captured tables (the Start CDC dialog reads them too, v0.1.596).
    monkeypatch.setattr(_cdc_ui, "_read_target_triggers", lambda *_a, **_k: {})
    return reads


def _pg():
    return SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES, database="app"))


def test_the_live_context_judges_the_target_as_it_is_now(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the stale catalog (text) let Start CDC through, and every change
    # to the re-created inet table was dead-lettered (42804).
    from dsql_migrator.ui.data_migration._cdc_ui import (
        _live_network_type_context,
        _network_type_context,
    )
    from dsql_migrator.ui.data_migration._models import cdc_network_type_refusal

    state = _reloaded_state()
    names = ["app.orders"]
    # The Start section's own judgement: the catalog read says text.
    assert cdc_network_type_refusal(names, **_network_type_context(state, deploy=False)) is None
    reads = _target(monkeypatch, {"app.orders": {"ip": "inet"}, "app.other": {"m": "macaddr"}})
    context = _live_network_type_context(state, _pg(), names)
    assert reads == ["connect"]
    # DELIBERATE v0.1.592 follow-up update: the keywords carry ``uncaptured`` (here none).
    assert context == {"sink_plugin": "v57", "applied": {},
                       "live_column_types": {"app.orders": {"ip": "inet"}}, "uncaptured": None}
    refusal = cdc_network_type_refusal(names, **context)
    assert refusal is not None and refusal.startswith("CDC cannot stream app.orders on this")
    # Still text on the target (appended, never re-created): nothing to refuse.
    _target(monkeypatch, {})
    assert cdc_network_type_refusal(
        names, **_live_network_type_context(state, _pg(), names)) is None


@pytest.mark.parametrize("case", ["v58", "mysql", "no candidate", "no target"])
def test_the_live_context_reads_nothing_when_there_is_nothing_to_judge(monkeypatch, case) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    state = _reloaded_state(plugin="v58" if case == "v58" else "v57")
    session = _pg()
    names = ["app.orders"]
    reads = _target(monkeypatch, {"app.orders": {"ip": "inet"}})
    if case == "mysql":
        session = SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.MYSQL))
    elif case == "no candidate":
        names = ["app.users"]  # neither its applied DDL nor the catalog has such a column
    elif case == "no target":
        monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: None)
    assert _cdc_ui._live_network_type_context(state, session, names) is None
    assert reads == []


def test_the_live_read_raises_when_the_target_cannot_be_read(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import _live_network_type_context

    _target(monkeypatch, OSError("unreachable"))
    with pytest.raises(OSError):
        _live_network_type_context(_reloaded_state(), _pg(), ["app.orders"])


def test_the_target_read_is_one_query_bound_to_the_network_types() -> None:
    from dsql_migrator.core.target_introspector import (
        NETWORK_COLUMNS_QUERY,
        SYSTEM_SCHEMAS,
        target_network_columns,
    )

    executed: list = []
    closed: list = []

    class _Cursor:
        def execute(self, statement, params=None):
            executed.append((statement, params))

        def fetchall(self):
            return [("app", "orders", "ip", "inet"), ("app", "orders", "mac", "macaddr"),
                    ("Mixed", "Case.T", "n", "cidr")]

        def close(self):
            closed.append("cursor")

    class _Connection:
        def cursor(self):
            return _Cursor()

        def close(self):
            closed.append("connection")

    assert target_network_columns(connection_factory=_Connection) == {
        "app.orders": {"ip": "inet", "mac": "macaddr"}, "Mixed.Case.T": {"n": "cidr"}}
    assert executed == [(NETWORK_COLUMNS_QUERY, {
        "excluded_schemas": list(SYSTEM_SCHEMAS),
        "types": ["cidr", "inet", "macaddr", "macaddr8"]})]
    assert "information_schema.columns" in NETWORK_COLUMNS_QUERY
    assert closed == ["cursor", "connection"]

    def _down():
        raise OSError("unreachable")

    with pytest.raises(OSError):
        target_network_columns(connection_factory=_down)


def _dialog(monkeypatch, state):
    from dsql_migrator.ui.data_migration import _cdc_ui

    from tests.test_g25_pg_r4 import _dialog as _pg_dialog

    monkeypatch.setattr(_cdc_ui, "_pg_objects_gate_block", lambda *_a, **_k: None)
    # The picker is open (the harness's job manager is a bare object).
    monkeypatch.setattr(_cdc_ui, "_table_lock", lambda *_a, **_k: None)
    return _pg_dialog(monkeypatch, state)


def test_the_start_dialog_refuses_a_table_the_live_target_holds_natively(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the dialog read no column type, and Start CDC was offered.
    state = _reloaded_state()
    _target(monkeypatch, {"app.orders": {"ip": "inet"}})
    ui, notices, _events = _dialog(monkeypatch, state)
    hits = [(tone, body) for tone, header, body in notices if header == _HEADER]
    assert len(hits) == 1 and hits[0][0] == "error"
    assert [h for t, h, _b in notices if t == "error"] == [_HEADER]
    # Before the submit the table can still be left out: the table picker's remedy follows.
    assert hits[0][1].startswith("CDC cannot stream app.orders on this CDC infrastructure")
    assert hits[0][1].endswith(f"copy it in a Full load only migration once its writes stop. "
                               f"{_OPEN}")
    assert ui.buttons["Start CDC"].enabled is False
    assert ui.buttons["Start CDC"].tooltip_text == hits[0][1]


@pytest.mark.parametrize("found", [{}, OSError("unreachable")], ids=["text", "unreadable"])
def test_the_start_dialog_goes_on_when_the_target_is_text_or_unread(monkeypatch, found) -> None:
    state = _reloaded_state()
    _target(monkeypatch, found)
    ui, notices, events = _dialog(monkeypatch, state)
    assert not [n for n in notices if n[1] == _HEADER]
    assert ui.buttons["Start CDC"].enabled is True
    unknown = [a for a, _k in events if a == "network-type column check unknown"]
    assert unknown == ([] if found == {} else ["network-type column check unknown"])


def _start(monkeypatch, state, found):
    from tests.test_g25_pg import AT_START
    from tests.test_g25_pg_r4 import _start as _pg_start

    reads = _target(monkeypatch, found)
    return _pg_start(monkeypatch, state=state, confirmed=AT_START), reads


def test_the_start_job_refuses_with_the_redeploy_alone(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: Retry CDC (no dialog) and a Start racing a reload streamed the
    # re-created inet table on the v57 stack.
    state = _reloaded_state()
    run, reads = _start(monkeypatch, state, {"app.orders": {"ip": "inet"}})
    assert reads == ["connect"]
    assert run["submitted"] and run["kwargs"] == {}  # run_cdc_start never called
    first = str(run["error"]).splitlines()[0]
    assert first.startswith(f"Start CDC blocked: {_HEADER}.")
    assert len(first) <= 300
    _job, tone, _icon, header, body = getattr(state, "cdc_start_refusal_notice")
    assert (tone, header) == ("error", _HEADER)
    # The submit fixed the table set (G25): no route that leaves the table out.
    assert body.startswith("CDC cannot stream app.orders on this CDC infrastructure")
    assert body.endswith(_REDEPLOY)
    assert "leave such a table out" not in body


@pytest.mark.parametrize("found", [{}, OSError("unreachable")], ids=["text", "unreadable"])
def test_the_start_job_goes_on_when_the_target_is_text_or_unread(monkeypatch, found) -> None:
    state = _reloaded_state()
    run, reads = _start(monkeypatch, state, found)
    assert reads == ["connect"]
    assert run["error"] is None and run["kwargs"]  # run_cdc_start was called
    unknown = [k["status"] for a, k in run["events"] if a == "network-type column check unknown"]
    assert unknown == ([] if found == {} else [k for k in unknown])
    if found != {}:
        assert len(unknown) == 1
        detail = [k["detail"] for a, k in run["events"]
                  if a == "network-type column check unknown"][0]
        assert detail.startswith("could not read the target's column types (OSError)")


# ---------------------------------------------------------------------------
# 3. An applied DDL the parser cannot read is not "no network column"
# ---------------------------------------------------------------------------

_GENERATED_DDL = (
    'CREATE TABLE "app"."hosts" ("id" bigint NOT NULL, "ip" inet NOT NULL, "priv" boolean '
    "GENERATED ALWAYS AS (ip <<= '10.0.0.0/8'::inet) STORED, PRIMARY KEY (\"id\"))"
)


def test_an_unparseable_ddl_with_a_network_column_counts() -> None:
    # FAILS WITHOUT THE FIX: the parser returned {} for this DDL, the table counted as having
    # no network column, and Start CDC on v57 dead-lettered every change to it.
    from dsql_migrator.core.converter import parse_target_column_types
    from dsql_migrator.ui.data_migration._models import (
        cdc_network_type_refusal,
        cdc_network_type_tables,
    )

    assert parse_target_column_types(_GENERATED_DDL) == {}  # the parser cannot read it
    applied = {"app.hosts": SimpleNamespace(target_ddl=_GENERATED_DDL)}
    assert cdc_network_type_tables(["app.hosts"], applied=applied) == ["app.hosts"]
    assert cdc_network_type_refusal(["app.hosts"], sink_plugin="v57", applied=applied) == (
        _REFUSAL)


@pytest.mark.parametrize("ddl, counts", [
    # The type at the start of any column definition, quoted, bare or qualified.
    ('CREATE TABLE h (id bigint, mac MACADDR8, x boolean GENERATED ALWAYS AS (1 <<= 2) STORED)',
     True),
    ('CREATE TABLE h (ip inet PRIMARY KEY, x boolean GENERATED ALWAYS AS (ip <<= \'1/8\') '
     'STORED)', True),
    ('CREATE TABLE h (id bigint, n pg_catalog."cidr", x boolean GENERATED ALWAYS AS '
     '(1 <<= 2) STORED)', True),
    # A text column cast to inet in an expression, a column named inet, an array, a table
    # named inet: none declares a network column.
    ('CREATE TABLE "app"."h" ("id" bigint, "ip" text, "x" boolean GENERATED ALWAYS AS '
     "(ip::inet <<= '10.0.0.0/8'::inet) STORED)", False),
    ('CREATE TABLE "app"."h" ("id" bigint, "inet" text, "x" boolean GENERATED ALWAYS AS '
     "(inet::inet <<= '1/8') STORED)", False),
    ('CREATE TABLE h (id bigint, ips inet[], x boolean GENERATED ALWAYS AS (1 <<= 2) STORED)',
     False),
    ('CREATE TABLE inet (id bigint, x boolean GENERATED ALWAYS AS (1 <<= 2) STORED)', False),
])
def test_the_unparseable_ddl_scan_reads_column_definitions(ddl, counts) -> None:
    from dsql_migrator.ui.data_migration._models import cdc_network_type_tables

    applied = {"t": SimpleNamespace(target_ddl=ddl)}
    assert cdc_network_type_tables(["t"], applied=applied) == (["t"] if counts else [])


def test_the_start_section_holds_such_a_table(monkeypatch) -> None:
    from tests.test_cdc_network_type_gate import _start_section
    from tests.test_g128_deploy_review import _state

    state = _with_applied(_state(["app.hosts"], phase="infra"),
                          {"app.hosts": SimpleNamespace(target_ddl=_GENERATED_DDL)})
    state.set_cdc_deployed_plugin_version("v57")
    hits, start, _ui = _start_section(monkeypatch, state, names=["app.hosts"])
    assert [h["tone"] for h in hits] == ["error"]
    assert "disable" in start.props_seen
    # The live catalog still decides where it holds the table.
    _with_live(state, {"app.hosts": {"id": "bigint", "ip": "text"}},
               applied={"app.hosts": SimpleNamespace(target_ddl=_GENERATED_DDL)})
    hits, _start, _ui = _start_section(monkeypatch, state, names=["app.hosts"])
    assert hits == []


# ---------------------------------------------------------------------------
# 4. v0.1.593 A6: the pre-load warning counts a reload's DDL; a rename's note adds text
# ---------------------------------------------------------------------------

_A6_NAMES = ["app.hosts", "app.users"]


def _a6_ddl(table, column_type):
    return SimpleNamespace(
        target_ddl=f'CREATE TABLE "app"."{table}" ("id" bigint PRIMARY KEY, "ip" {column_type})')


def _pre_load(live, applied, *, plugin="v57", names=_A6_NAMES, uncaptured=None):
    from dsql_migrator.ui.data_migration._models import cdc_pre_load_network_type_warning

    return cdc_pre_load_network_type_warning(
        names, planned=True, table_lock=None, sink_plugin=plugin, applied=applied,
        live_column_types=live, uncaptured=uncaptured,
    )


def _reload_opening(deployed="This CDC infrastructure was deployed with sink plugin v57."):
    """The body's opening when the applied DDL alone counts app.hosts."""
    return (
        "A Drop & reload, or an Apply with Replace existing objects, re-creates app.hosts from "
        "Schema Conversion's DDL with an inet, cidr, macaddr or macaddr8 column, which CDC "
        "cannot stream on this CDC infrastructure: a CDC sink plugin older than v58 sends such "
        "a value as varchar, which Aurora DSQL refuses for these types, so the sink would "
        f"dead-letter its changes (42804, or 42883 for a delete by such a key). {deployed} "
        "On Aurora DSQL now, the table has no such column that CDC captures, so CDC can stream "
        "it as it is: load it without re-creating it."
    )


_UNIDENTIFIED = (
    "This CDC infrastructure was deployed with a sink plugin this version cannot identify.")
_RELOAD_ONE = (
    "app.hosts has no such column that CDC captures on Aurora DSQL now, so CDC can stream it "
    "as it is, but a Drop & reload, or an Apply with Replace existing objects, re-creates it "
    "from Schema Conversion's DDL with such a column: load it without re-creating it."
)
# What the catalog-refusal facts say of a table: never of one the applied DDL alone counts.
_HAS_ONE = "has an inet, cidr, macaddr or macaddr8 column on Aurora DSQL"


@pytest.mark.parametrize("plugin", ["v57", None])
def test_the_pre_load_warning_counts_a_table_a_reload_re_creates_natively(plugin) -> None:
    # FAILS WITHOUT THE FIX (A6): judged by the catalog alone, a table 0.1.591 created as text
    # was not warned about, while a Drop & reload (or an Apply with Replace existing objects)
    # re-creates it from the applied DDL as inet, which Start CDC then refuses on this stack.
    # FAILS WITHOUT THE FIX (step 6 review): the body opened with the refusal's "CDC cannot
    # stream app.hosts ... it has an inet ... column on Aurora DSQL", then said the column is
    # text there -- and left out that a load which keeps the table streams it.
    from tests.test_cdc_network_type_gate import _PRE_LOAD_ROUTES

    applied = {"app.hosts": _a6_ddl("hosts", "inet"), "app.users": _a6_ddl("users", "text")}
    live = {"app.hosts": {"id": "bigint", "ip": "text"}, "app.users": {"id": "bigint"}}
    (header, body) = _pre_load(live, applied, plugin=plugin)
    assert (header, body) == (
        _HEADER,
        f"{_reload_opening() if plugin else _reload_opening(_UNIDENTIFIED)} Start CDC refuses "
        f"a capture holding such a table. {_PRE_LOAD_ROUTES}{_OPEN}",
    )
    assert _HAS_ONE not in body and not body.startswith("CDC cannot stream")
    # A plugin that streams them: nothing to say, whatever the DDL or the catalog has.
    assert _pre_load(live, applied, plugin="v58") is None
    # The DDL has it as text too: a reload keeps it text, which any plugin streams.
    assert _pre_load(live, {"app.hosts": _a6_ddl("hosts", "text")}) is None
    # A column CDC does not send is not counted by either.
    assert _pre_load(live, applied, uncaptured={"app.hosts": ["ip"]}) is None


@pytest.mark.parametrize(("hosts", "uncaptured"), [
    ({"id": "bigint", "ip": "text"}, None),
    ({"id": "bigint"}, None),
    ({"id": "bigint", "ip": "character varying"}, None),
    ({"id": "bigint", "ip": "text", "gen": "inet"}, {"app.hosts": ["gen"]}),
], ids=["text", "absent", "varchar", "uncaptured-native"])
def test_the_reload_text_holds_whatever_the_catalog_has_for_the_column(hosts, uncaptured) -> None:
    # FAILS WITHOUT THE FIX (step 6 review): the text said "app.hosts has that column as text
    # on Aurora DSQL now" for each of these -- also where the column is not there at all (the
    # source gained it after the table was created) or was edited to another type. It now says
    # only what every one of them shares: no such column that CDC captures.
    from tests.test_cdc_network_type_gate import _PRE_LOAD_ROUTES

    (_header, body) = _pre_load(
        {"app.hosts": hosts}, {"app.hosts": _a6_ddl("hosts", "inet")}, names=["app.hosts"],
        uncaptured=uncaptured,
    )
    assert body == (
        f"{_reload_opening()} Start CDC refuses a capture holding such a table. "
        f"{_PRE_LOAD_ROUTES}{_OPEN}"
    )
    assert "as text" not in body


def test_a_native_table_whose_ddl_is_text_is_still_warned_about() -> None:
    # Guard: an append keeps the table as the catalog has it (inet), so it still counts; it
    # is not one a reload re-creates natively, so no reload sentence.
    from tests.test_cdc_network_type_gate import _PRE_LOAD_ROUTES, _fact

    applied = {"app.hosts": _a6_ddl("hosts", "text")}
    live = {"app.hosts": {"id": "bigint", "ip": "inet"}}
    assert _pre_load(live, applied) == (
        _HEADER,
        f"{_fact()} Start CDC refuses a capture holding such a table. {_PRE_LOAD_ROUTES}{_OPEN}",
    )
    # No catalog read at all: the applied DDL decides, as before, with no reload sentence.
    (_header, body) = _pre_load(None, {"app.hosts": _a6_ddl("hosts", "inet")})
    assert "Drop & reload" not in body.split("Start CDC refuses")[0]


def test_the_reload_sentence_names_only_the_tables_the_ddl_alone_counts() -> None:
    # FAILS WITHOUT THE FIX (step 6 review): the refusal's facts named app.a and app.b too,
    # which stream as Aurora DSQL holds them now.
    names = ["app.a", "app.b", "app.c"]
    applied = {"app.a": _a6_ddl("a", "inet"), "app.b": _a6_ddl("b", "cidr"),
               "app.c": _a6_ddl("c", "text")}
    live = {"app.a": {"ip": "text"}, "app.b": {"id": "bigint"}, "app.c": {"ip": "macaddr"}}
    (_header, body) = _pre_load(live, applied, names=names)
    (facts, _rest) = body.split(" This CDC infrastructure was deployed with sink plugin v57. ")
    assert facts.startswith("CDC cannot stream app.c on this CDC infrastructure: it has an inet")
    assert "app.a" not in facts and "app.b" not in facts
    assert (
        "This CDC infrastructure was deployed with sink plugin v57. app.a, app.b have no such "
        "column that CDC captures on Aurora DSQL now, so CDC can stream them as they are, but a "
        "Drop & reload, or an Apply with Replace existing objects, re-creates them from Schema "
        "Conversion's DDL with such a column: load them without re-creating them. Start CDC "
        "refuses a capture"
    ) in body
    assert "app.c have" not in body and "app.c has" not in body


def test_the_reload_sentence_on_its_own() -> None:
    from dsql_migrator.core.cdc import network_type_reload_sentence

    assert network_type_reload_sentence([]) is None
    assert network_type_reload_sentence([], opening=True) is None
    assert network_type_reload_sentence(["app.hosts", "app.hosts"]) == _RELOAD_ONE
    many = network_type_reload_sentence([f"app.t{i}" for i in range(7)])
    assert many.startswith(
        "app.t0, app.t1, app.t2, app.t3, app.t4 and 2 more have no such column that CDC captures")
    assert "so CDC can stream them as they are" in many and "re-creates them from" in many
    assert network_type_reload_sentence(
        ["app.hosts"], sink_plugin="v57", opening=True) == _reload_opening()
    several = network_type_reload_sentence(["app.a", "app.b"], opening=True)
    assert several.startswith(
        "A Drop & reload, or an Apply with Replace existing objects, re-creates app.a, app.b "
        "from Schema Conversion's DDL with an inet")
    assert "dead-letter their changes" in several and _UNIDENTIFIED in several
    assert several.endswith(
        "On Aurora DSQL now, the tables have no such column that CDC captures, so CDC can "
        "stream them as they are: load them without re-creating them.")


def _rename(source_type, *, evidence="inventory"):
    from dsql_migrator.core.cdc_schema_evolve import RenameColumnStep

    return RenameColumnStep(
        column="ip", old="addr", source_type=source_type,
        ddl='ALTER TABLE "public"."hosts" RENAME COLUMN "addr" TO "ip"', evidence=evidence,
    )


def _rename_body(step, **kwargs):
    from dsql_migrator.ui.data_migration._cdc_drift_fix import _fix_rename_notice

    return _fix_rename_notice(step, "public.hosts", source_type=SourceType.POSTGRES, **kwargs)[1]


@pytest.mark.parametrize("spelled", ["inet", "cidr", "macaddr", "macaddr8"])
def test_the_rename_notice_adds_a_text_column_on_an_older_plugin(spelled) -> None:
    # FAILS WITHOUT THE FIX: "looks renamed" told the user to add ip by hand as
    # ADD COLUMN "ip" inet on a v57 stack, whose sink binds the value as varchar and
    # dead-letters every change carrying it (42804) -- the column the plan itself holds.
    held = _rename_body(_rename(spelled), hold_network_types=True)
    assert (
        'Cancel and add ip by hand instead (ALTER TABLE "public"."hosts" ADD COLUMN "ip" text, '
        "as text because this CDC infrastructure's sink plugin cannot stream a native "
        f"{spelled} column): renaming would show the values of addr as ip."
    ) in held
    assert f'ADD COLUMN "ip" {spelled}' not in held
    # A plugin that streams them (the default): the column's own type, as before.
    for body in (_rename_body(_rename(spelled)),
                 _rename_body(_rename(spelled), hold_network_types=False)):
        assert f'(ALTER TABLE "public"."hosts" ADD COLUMN "ip" {spelled}): renaming' in body
        assert "as text because" not in body


def test_the_rename_notice_keeps_any_other_type_and_a_case_only_rename() -> None:
    assert _rename_body(_rename("text"), hold_network_types=True) == _rename_body(_rename("text"))
    assert '(ALTER TABLE "public"."hosts" ADD COLUMN "ip" text): renaming' in _rename_body(
        _rename("text"), hold_network_types=True)
    # A case-only rename offers no ADD at all.
    case = _rename_body(_rename("inet", evidence="case"), hold_network_types=True)
    assert "ADD COLUMN" not in case


def _rename_dialog(monkeypatch, plugin):
    """The REAL Fix target schema dialog for app.orders on a PostgreSQL CDC pipeline whose
    stack was deployed with sink plugin ``plugin``: the inventory has addr inet where the
    source now has ip inet, and Aurora DSQL still has addr."""
    from tests.test_ui_data_migration import (
        _g2_fake_nicegui,
        _g2_logged,
        _g2_session,
        _g2_tones,
        _g4_state,
        _g4_stub_fix_dialog,
        _g4_target_config,
        _g6_inventory,
        _g6_open,
    )

    _g2_fake_nicegui(monkeypatch)
    _g2_logged(monkeypatch)
    tones = _g2_tones(monkeypatch)
    session = _g2_session(pg=True)
    session.set_target(_g4_target_config())
    state = _g4_state(
        session, pg=True, inventory=_g6_inventory([("id", "integer"), ("addr", "inet")]))
    state.set_cdc_deployed_plugin_version(plugin)
    _g4_stub_fix_dialog(
        monkeypatch, source_columns=[("id", "integer"), ("ip", "inet")],
        target_columns=("id", "addr"), added=set(),
    )
    ui = _g6_open(session, state)
    (rename,) = [(t, b) for t, h, b in tones if h == "addr looks renamed to ip on the source"]
    return ui, rename


@pytest.mark.parametrize("plugin", ["v57", None])
def test_the_fix_dialog_passes_the_hold_to_the_rename_notice(monkeypatch, plugin) -> None:
    # FAILS WITHOUT THE FIX: the dialog built the rename notice without the plan's hold.
    ui, (tone, body) = _rename_dialog(monkeypatch, plugin)
    assert 'ALTER TABLE "app"."orders" RENAME COLUMN "addr" TO "ip"' in ui.texts
    assert tone == "info"
    assert 'ADD COLUMN "ip" text, as text because this CDC infrastructure' in body
    assert 'ADD COLUMN "ip" inet' not in body


def test_the_fix_dialog_rename_notice_keeps_inet_on_a_plugin_that_streams_it(monkeypatch) -> None:
    _ui, (_tone, body) = _rename_dialog(monkeypatch, "v58")
    assert '(ALTER TABLE "app"."orders" ADD COLUMN "ip" inet): renaming' in body
