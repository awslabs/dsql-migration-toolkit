# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.592 release follow-up of the CDC network-type gate (plan D13).

- **A table judged by its applied DDL alone is not refused before the live read (PostgreSQL).**
  The applied DDL is rebuilt with this version's converter, so it says ``inet`` for a column
  0.1.591 created as text. When the target catalog the step last read does not hold the table
  (stale, never read, or the refresh after Apply stepped aside), the Start CDC section and
  Retry CDC's pre-submit check refused it, and Start was disabled, so the Start CDC dialog's
  read of the live target never ran. Now on a PostgreSQL source they refuse only a table the
  catalog holds with such a column; the section warns about the others, and the live read
  (the dialog, and the job Retry CDC takes) decides. When the job cannot read the target it
  judges a table the catalog read holds by that read, and stops for one judged by its applied
  DDL alone with a notice that says the read failed and to run Start CDC again -- not with
  the refusal, which would state as a fact a column the target may hold as text. A MySQL
  source keeps the applied DDL's judgement (nothing reads the target again for it).
- **Only the network-address columns CDC sends count.** A column excluded from the capture,
  or a STORED generated column (never captured), carries no value to the sink, so an older
  plugin streams the table: every gate on ``cdc_network_type_tables`` (Start section, Start
  dialog, Retry CDC's pre-submit check, the job backstop and the pre-load warning) now leaves
  such a column out.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import ColumnDef, SourceInventory, SourceType, TableDef

from tests.test_cdc_network_type_gate import (
    _APPLIED,
    _HEADER,
    _NAMES,
    _REFUSAL,
    _ddl,
    _with_applied,
    _with_live,
)

_WARNING_HEADER = "Start CDC will check network-address columns"
_UNCONFIRMED = (
    "The applied Schema Conversion DDL gives app.hosts an inet, cidr, macaddr or macaddr8 "
    "column, but the Aurora DSQL catalog this step last read does not hold it. A CDC sink "
    "plugin older than v58 cannot stream such a column, while a text column (as 0.1.591 and "
    "earlier created these types) streams on any plugin. This CDC infrastructure was deployed "
    "with sink plugin v57. Start CDC reads the column types on Aurora DSQL before it starts, "
    "and refuses the table only if it has such a column there or that read fails."
)


def _pg():
    return SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES, database="app"))


def _hosts_inventory(names=_NAMES):
    """``names`` as PostgreSQL tables with a bigint key and an inet column ``ip``."""
    return SourceInventory(tables=[
        TableDef(name=n, columns=[ColumnDef(name="id", mysql_type="bigint"),
                                  ColumnDef(name="ip", mysql_type="inet")],
                 primary_key=["id"])
        for n in names
    ])


# ---------------------------------------------------------------------------
# 1. The judgement on its own
# ---------------------------------------------------------------------------


def test_catalog_only_leaves_a_table_judged_by_its_ddl_alone() -> None:
    from dsql_migrator.ui.data_migration._models import (
        cdc_network_type_refusal,
        cdc_network_type_tables,
        cdc_network_type_unconfirmed,
    )

    names = ["app.hosts", "app.users"]
    # Not in the catalog: the applied DDL alone says inet.
    assert cdc_network_type_tables(names, applied=_APPLIED) == ["app.hosts"]
    assert cdc_network_type_tables(names, applied=_APPLIED, catalog_only=True) == []
    assert cdc_network_type_refusal(
        names, sink_plugin="v57", applied=_APPLIED, catalog_only=True) is None
    assert cdc_network_type_unconfirmed(names, sink_plugin="v57", applied=_APPLIED) == (
        _UNCONFIRMED)
    # The catalog holds it as inet: refused as before, and no warning for it.
    live = {"app.hosts": {"id": "bigint", "ip": "inet"}}
    assert cdc_network_type_tables(
        names, applied=_APPLIED, live_column_types=live, catalog_only=True) == ["app.hosts"]
    assert cdc_network_type_refusal(
        names, sink_plugin="v57", applied=_APPLIED, live_column_types=live,
        catalog_only=True) == _REFUSAL
    assert cdc_network_type_unconfirmed(
        names, sink_plugin="v57", applied=_APPLIED, live_column_types=live) is None
    # Held as text there: neither.
    text = {"app.hosts": {"id": "bigint", "ip": "text"}}
    assert cdc_network_type_unconfirmed(
        names, sink_plugin="v57", applied=_APPLIED, live_column_types=text) is None
    # A plugin that streams them: nothing to say.
    assert cdc_network_type_unconfirmed(names, sink_plugin="v58", applied=_APPLIED) is None


def test_the_warning_names_several_tables_and_an_unidentified_plugin() -> None:
    from dsql_migrator.core.cdc import network_type_unconfirmed_notice

    text = network_type_unconfirmed_notice(["app.a", "app.b"], sink_plugin=None)
    assert text.startswith("The applied Schema Conversion DDL gives app.a, app.b an inet,")
    assert "does not hold them." in text
    assert "deployed with a sink plugin this version cannot identify." in text
    assert text.endswith(
        "and refuses such a table only if it has such a column there or that read fails.")
    assert network_type_unconfirmed_notice([], sink_plugin="v57") is None


def test_the_unread_stop_names_several_tables_and_an_unidentified_plugin() -> None:
    from dsql_migrator.core.cdc import CDC_NETWORK_TYPE_REDEPLOY, network_type_unread_refusal

    text = network_type_unread_refusal(["app.a", "app.b"], sink_plugin=None)
    assert text.startswith("The applied Schema Conversion DDL gives app.a, app.b an inet,")
    assert "does not hold them." in text
    # No exception named: no empty parentheses.
    assert "Start CDC could not read the column types on Aurora DSQL, so CDC did not start" in text
    assert "Start CDC then refuses such a table only if it has such a column there." in text
    assert text.endswith(CDC_NETWORK_TYPE_REDEPLOY)
    assert network_type_unread_refusal([], sink_plugin="v57") is None
    assert network_type_unread_refusal(["app.a"], sink_plugin="v58") is None


# ---------------------------------------------------------------------------
# 2. A1: the Start section and Retry CDC leave such a table to the live read (PostgreSQL)
# ---------------------------------------------------------------------------


def _start_section(monkeypatch, state, *, session, names=_NAMES, inventory=None):
    from dsql_migrator.core.models import MigrationMode
    from dsql_migrator.ui.data_migration import _cdc_ui

    from tests.test_g12_table_set_after_load import _Jobs
    from tests.test_g128_deploy_review import _inventory
    from tests.test_ui_data_migration import _RecordingUi

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw)
    )
    state.set_prereq_gated_mode(MigrationMode.CDC)
    ui = _RecordingUi()
    _cdc_ui._render_cdc_start_button(
        ui, state, _Jobs({}), lambda: None,
        inventory=inventory if inventory is not None else _inventory(names), session=session,
    )
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    mine = [n for n in notices if n.get("header") in (_HEADER, _WARNING_HEADER)]
    return mine, start, ui


def test_the_start_section_warns_instead_of_holding_a_table_judged_by_its_ddl(
    monkeypatch,
) -> None:
    # FAILS WITHOUT THE FIX: a PostgreSQL table 0.1.591 created as text, absent from the
    # catalog read, was refused on its rebuilt (inet) DDL and Start was disabled, so the
    # dialog's live read -- which would have found text -- never ran.
    from tests.test_g128_deploy_review import _state

    state = _with_applied(_state(_NAMES, phase="infra"))
    state.set_cdc_deployed_plugin_version("v57")
    hits, start, ui = _start_section(monkeypatch, state, session=_pg())
    assert [(h["tone"], h["header"], h["body"]) for h in hits] == [
        ("warning", _WARNING_HEADER, _UNCONFIRMED)]
    assert "disable" not in start.props_seen
    assert not [t for t in ui.tooltips if "inet" in t]


def test_the_start_section_still_holds_a_table_the_catalog_holds_natively(monkeypatch) -> None:
    from tests.test_g128_deploy_review import _state

    state = _with_live(_state(_NAMES, phase="infra"), {"app.hosts": {"id": "bigint", "ip": "inet"}})
    state.set_cdc_deployed_plugin_version("v57")
    hits, start, _ui = _start_section(monkeypatch, state, session=_pg())
    assert [(h["tone"], h["header"]) for h in hits] == [("error", _HEADER)]
    assert hits[0]["body"].startswith(_REFUSAL)
    assert "disable" in start.props_seen


def test_a_mysql_source_keeps_the_applied_ddl_judgement(monkeypatch) -> None:
    # Nothing reads the target again for a MySQL source, so an edited inet column stays held.
    from tests.test_g128_deploy_review import _state

    state = _with_applied(_state(_NAMES, phase="infra"))
    state.set_cdc_deployed_plugin_version("v57")
    hits, start, ui = _start_section(
        monkeypatch, state,
        session=SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.MYSQL)))
    assert [(h["tone"], h["header"]) for h in hits] == [("error", _HEADER)]
    assert "disable" in start.props_seen
    assert hits[0]["body"] in ui.tooltips  # the refusal is the reason Start is disabled


_PG_SESSION = SimpleNamespace(source_config=None, target_config=None, aws_profile=None,
                              restored_source_type=SourceType.POSTGRES, source_password=None)


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
def test_start_and_retry_leave_a_ddl_judged_table_to_the_live_read(monkeypatch, retry) -> None:
    # FAILS WITHOUT THE FIX: Retry CDC (and the Start click after the dialog's live read said
    # text) was refused on the rebuilt DDL before the submit.
    import tests.test_cdc_topic_names as topic_tests

    from tests.test_cdc_topic_names import _Reached, _counts, _loaded_state, _start_click
    from tests.test_g12_table_set_after_load import _Jobs
    from tests.test_g131_table_list_warning import _loaded

    from dsql_migrator.core import cdc as core_cdc

    monkeypatch.setattr(topic_tests, "_SESSION", _PG_SESSION)
    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))})
    state = _with_applied(_loaded_state(_NAMES))
    state.set_cdc_deployed_plugin_version("v57")
    # Past the gate, a PostgreSQL Start checks this deployment can seed the start offset
    # (spied on here), well before the submit.
    monkeypatch.setattr(
        core_cdc, "msk_seed_capability_blocker",
        lambda **_k: (_ for _ in ()).throw(_Reached()))
    with pytest.raises(_Reached):
        _start_click(monkeypatch, state, jobs, _NAMES, retry=retry, header=_HEADER)


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
def test_start_and_retry_still_refuse_a_table_the_catalog_holds_natively(
    monkeypatch, retry,
) -> None:
    import tests.test_cdc_topic_names as topic_tests

    from tests.test_cdc_topic_names import _OPEN, _counts, _loaded_state, _start_click
    from tests.test_g12_table_set_after_load import _Jobs
    from tests.test_g131_table_list_warning import _loaded

    monkeypatch.setattr(topic_tests, "_SESSION", _PG_SESSION)
    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))})
    state = _with_live(_loaded_state(_NAMES), {"app.hosts": {"id": "bigint", "ip": "inet"}})
    state.set_cdc_deployed_plugin_version("v57")
    hits, submitted = _start_click(monkeypatch, state, jobs, _NAMES, retry=retry, header=_HEADER)
    assert [(h["tone"], h["body"]) for h in hits] == [("error", f"{_REFUSAL} {_OPEN}")]
    assert submitted == []


def _uncataloged_state():
    """Full load + CDC on PostgreSQL, v57: app.orders's applied DDL says inet and the target
    catalog the step read does not hold it (0.1.591 created it as text)."""
    from tests.test_cdc_network_type_gate_review import _reloaded_state

    return _reloaded_state(live={})


def test_the_start_dialog_decides_a_table_judged_by_its_ddl_alone(monkeypatch) -> None:
    from tests.test_cdc_network_type_gate_review import _dialog, _target

    # Text on the target: Start goes on.
    _target(monkeypatch, {})
    ui, notices, _events = _dialog(monkeypatch, _uncataloged_state())
    assert not [n for n in notices if n[1] == _HEADER]
    assert ui.buttons["Start CDC"].enabled is True
    # inet on the target: refused before the submit.
    _target(monkeypatch, {"app.orders": {"ip": "inet"}})
    ui, notices, _events = _dialog(monkeypatch, _uncataloged_state())
    assert [tone for tone, header, _b in notices if header == _HEADER] == ["error"]
    assert ui.buttons["Start CDC"].enabled is False


_UNREAD_HEADER = "Could not check network-address columns on Aurora DSQL"
_UNREAD_BODY = (
    "The applied Schema Conversion DDL gives app.orders an inet, cidr, macaddr or macaddr8 "
    "column, but the Aurora DSQL catalog this step last read does not hold it. A CDC sink "
    "plugin older than v58 cannot stream such a column, while a text column (as 0.1.591 and "
    "earlier created these types) streams on any plugin. This CDC infrastructure was deployed "
    "with sink plugin v57. Start CDC could not read the column types on Aurora DSQL (OSError), "
    "so CDC did not start and nothing was changed: run Start CDC (or Retry CDC) again once "
    "Aurora DSQL can be read. Start CDC then refuses the table only if it has such a column "
    "there. CDC infrastructure deployed with this version (sink plugin v58 or later) streams "
    "such a table: Delete CDC infrastructure and deploy it again (on MySQL, CDC then starts "
    "again from the Full Load's start point or your Manual start point; on PostgreSQL the "
    "teardown also drops the replication slot, and the Delete confirmation says what Start CDC "
    "then needs)."
)


def test_the_start_job_decides_and_stops_when_unreadable(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX (the fallback): with the section no longer refusing such a table,
    # an unreadable target let the job stream it on v57 unjudged.
    from tests.test_cdc_network_type_gate_review import _start

    run, _reads = _start(monkeypatch, _uncataloged_state(), {})
    assert run["error"] is None and run["kwargs"]  # text on the target: run_cdc_start called
    run, _reads = _start(monkeypatch, _uncataloged_state(), OSError("unreachable"))
    assert run["kwargs"] == {}  # run_cdc_start never called
    first = str(run["error"]).splitlines()[0]
    assert first.startswith(f"Start CDC blocked: {_UNREAD_HEADER}. Nothing was changed")
    assert len(first) <= 300
    detail = [k["detail"] for a, k in run["events"] if a == "network-type column check unknown"]
    assert detail == [
        "could not read the target's column types (OSError), so Start CDC judged the captured "
        "tables by the applied DDL and the last catalog read"]


def test_an_unreadable_target_is_not_reported_as_a_network_column(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the job judged the table by its applied DDL alone and refused it
    # as a fact ("it has an inet ... column on Aurora DSQL"), offering only the redeploy --
    # which on PostgreSQL drops the replication slot -- for a table that may be text (as
    # 0.1.591 created it) and would stream on v57 once Aurora DSQL could be read.
    from tests.test_cdc_network_type_gate_review import _start

    state = _uncataloged_state()
    run, reads = _start(monkeypatch, state, OSError("unreachable"))
    assert reads == ["connect"]
    _job, tone, _icon, header, body = getattr(state, "cdc_start_refusal_notice")
    assert (tone, header, body) == ("error", _UNREAD_HEADER, _UNREAD_BODY)
    assert "it has an inet, cidr, macaddr or macaddr8 column on Aurora DSQL" not in body
    assert _HEADER not in str(run["error"])


def test_an_unreadable_target_still_refuses_a_table_the_catalog_holds_natively(
    monkeypatch,
) -> None:
    """The last catalog read holds app.orders with inet: that is no guess, so the job refuses
    it with the redeploy as when the read succeeds. (The pre-submit check refuses it on the
    same catalog, so the catalog here is read between the submit and the job.)"""
    from dsql_migrator.ui.data_migration import _cdc_ui

    from tests.test_cdc_network_type_gate_review import _REDEPLOY, _resolver, _start

    state = _uncataloged_state()
    real = _cdc_ui._logged_cdc_lifecycle

    def _lifecycle(action, *, detail, work, residue=None):
        wrapped = real(action, detail=detail, work=work, residue=residue)

        def _job(handle):
            state.set_exclusion_inputs_resolver(
                _resolver({"app.orders": {"id": "integer", "qty": "integer", "ip": "inet"}}))
            return wrapped(handle)

        return _job

    monkeypatch.setattr(_cdc_ui, "_logged_cdc_lifecycle", _lifecycle)
    run, _reads = _start(monkeypatch, state, OSError("unreachable"))
    assert run["submitted"] and run["kwargs"] == {}
    _job, tone, _icon, header, body = getattr(state, "cdc_start_refusal_notice")
    assert (tone, header) == ("error", _HEADER)
    assert body.startswith("CDC cannot stream app.orders on this CDC infrastructure: it has an")
    assert body.endswith(_REDEPLOY)


def test_the_unread_stop_names_only_tables_judged_by_their_ddl_alone() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_network_type_unread

    names = ["app.hosts"]
    assert cdc_network_type_unread(
        names, error="OSError", sink_plugin="v57", applied=_APPLIED
    ).startswith("The applied Schema Conversion DDL gives app.hosts an inet")
    # Held by the catalog (text or inet): the catalog judges it, not this stop.
    for held in ("text", "inet"):
        assert cdc_network_type_unread(
            names, error="OSError", sink_plugin="v57", applied=_APPLIED,
            live_column_types={"app.hosts": {"id": "bigint", "ip": held}},
        ) is None
    # A plugin that streams such a column needs no read at all.
    assert cdc_network_type_unread(
        names, error="OSError", sink_plugin="v58", applied=_APPLIED
    ) is None


# ---------------------------------------------------------------------------
# 3. A2: only the network-address columns CDC sends count
# ---------------------------------------------------------------------------


def test_an_uncaptured_network_column_does_not_count() -> None:
    # FAILS WITHOUT THE FIX: the table was counted whatever CDC sends.
    from dsql_migrator.ui.data_migration._models import (
        cdc_network_type_refusal,
        cdc_network_type_tables,
    )

    live = {"public.visits": {"id": "bigint", "client_ip": "inet"}}
    names = ["public.visits"]
    assert cdc_network_type_tables(names, live_column_types=live) == names
    assert cdc_network_type_tables(
        names, live_column_types=live, uncaptured={"public.visits": {"client_ip"}}) == []
    assert cdc_network_type_tables(
        names, live_column_types=live, uncaptured={"public.visits": {"id"}}) == names
    assert cdc_network_type_refusal(
        names, sink_plugin="v57", live_column_types=live,
        uncaptured={"public.visits": frozenset({"client_ip"})}) is None
    # By the applied DDL, parsed or not.
    applied = {"app.hosts": SimpleNamespace(target_ddl=_ddl("hosts", "inet"))}
    assert cdc_network_type_tables(
        ["app.hosts"], applied=applied, uncaptured={"app.hosts": {"ip"}}) == []
    from tests.test_cdc_network_type_gate_review import _GENERATED_DDL

    unparsed = {"app.hosts": SimpleNamespace(target_ddl=_GENERATED_DDL)}
    assert cdc_network_type_tables(["app.hosts"], applied=unparsed) == ["app.hosts"]
    assert cdc_network_type_tables(
        ["app.hosts"], applied=unparsed, uncaptured={"app.hosts": {"ip"}}) == []
    # A bare name in an unparsed DDL is folded as the catalog stores it.
    bare = {"t": SimpleNamespace(target_ddl=(
        "CREATE TABLE t (id bigint, Mac MACADDR, x boolean GENERATED ALWAYS AS (1 <<= 2) "
        "STORED)"))}
    assert cdc_network_type_tables(["t"], applied=bare, uncaptured={"t": {"mac"}}) == []
    assert cdc_network_type_tables(["t"], applied=bare, uncaptured={"t": {"Mac"}}) == ["t"]


def test_the_uncaptured_columns_are_the_exclusions_and_generated_columns() -> None:
    from dsql_migrator.ui.data_migration._models import (
        CdcCaptureExclusions,
        cdc_uncaptured_columns,
    )

    capture = CdcCaptureExclusions(
        structured={"app.a": ["ip", "note"], "app.b": ["mac"]}, value="", legacy="", sent="",
        inexact=("app.b.mac",),
    )
    # An entry a kept 0.1.561 form may not match exactly still counts as sent.
    assert cdc_uncaptured_columns(capture) == {
        "app.a": frozenset({"ip", "note"}), "app.b": frozenset()}


def _visits_state(*, generated: bool):
    """Full load + CDC on PostgreSQL, v57: public.visits keeps client_ip native on Aurora DSQL;
    it is either excluded from the capture or a STORED generated column."""
    from tests.test_g128_deploy_review import _state

    names = ["public.visits"]
    ddl = (
        'CREATE TABLE "public"."visits" ("id" bigint PRIMARY KEY, "ip_text" text, '
        '"client_ip" inet GENERATED ALWAYS AS (("ip_text")::inet) STORED)'
        if generated
        else 'CREATE TABLE "public"."visits" ("id" bigint PRIMARY KEY, "client_ip" inet)'
    )
    state = _with_applied(_state(names, phase="infra"),
                          {"public.visits": SimpleNamespace(target_ddl=ddl)})
    state.set_cdc_deployed_plugin_version("v57")
    if not generated:
        state.set_lob_exclusion("public.visits", "client_ip", True)
    columns = [ColumnDef(name="id", mysql_type="bigint")]
    if generated:
        columns.append(ColumnDef(name="ip_text", mysql_type="text"))
    columns.append(ColumnDef(name="client_ip", mysql_type="inet"))
    inventory = SourceInventory(tables=[
        TableDef(name="public.visits", columns=columns, primary_key=["id"])])
    return state, inventory


@pytest.mark.parametrize("generated", [False, True], ids=["excluded", "generated"])
@pytest.mark.parametrize("session", ["mysql", "pg"])
def test_the_start_section_streams_a_table_whose_network_column_cdc_never_sends(
    monkeypatch, generated, session,
) -> None:
    # FAILS WITHOUT THE FIX: refused, with a redeploy that drops the replication slot.
    state, inventory = _visits_state(generated=generated)
    hits, start, ui = _start_section(
        monkeypatch, state, inventory=inventory, names=["public.visits"],
        session=_pg() if session == "pg" else None)
    assert hits == []
    assert not [t for t in ui.tooltips if "inet" in t]
    if session == "pg":
        assert "disable" not in start.props_seen


@pytest.mark.parametrize("generated", [False, True], ids=["excluded", "generated"])
def test_the_live_read_and_the_pre_load_warning_leave_it_out(monkeypatch, generated) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui, cdc_pre_load_network_type_warning

    from tests.test_cdc_network_type_gate_review import _target

    state, inventory = _visits_state(generated=generated)
    names = ["public.visits"]
    uncaptured = _cdc_ui._network_uncaptured(state, inventory, inventory.tables)
    assert uncaptured == {"public.visits": frozenset({"client_ip"})}
    # No candidate left: the live target is not even read.
    reads = _target(monkeypatch, {"public.visits": {"client_ip": "inet"}})
    assert _cdc_ui._live_network_type_context(state, _pg(), names, uncaptured=uncaptured) is None
    assert reads == []
    # ...and on the live read's keywords, a native column CDC never sends is not refused.
    from dsql_migrator.ui.data_migration._models import cdc_network_type_refusal

    assert cdc_network_type_refusal(
        names, sink_plugin="v57", applied={},
        live_column_types={"public.visits": {"client_ip": "inet"}}, uncaptured=uncaptured,
    ) is None
    context = _cdc_ui._network_type_context(state, deploy=False, uncaptured=uncaptured)
    assert cdc_pre_load_network_type_warning(
        names, planned=True, table_lock=None, **context) is None
    context["uncaptured"] = None
    assert cdc_pre_load_network_type_warning(
        names, planned=True, table_lock=None, **context) is not None


def test_the_full_load_card_leaves_an_excluded_network_column_out(monkeypatch) -> None:
    # The Full Load card's warning reads the selection's capture: an excluded inet column
    # is not warned about (it is with the exclusion off).
    from dsql_migrator.ui.data_migration import MigrationType, pre_load_network_type_warning

    from tests.test_g12_table_set_after_load import _Jobs

    state, inventory = _visits_state(generated=False)
    state.job_id = None
    assert state.migration_type is MigrationType.FULL_LOAD_AND_CDC
    assert pre_load_network_type_warning(state, _Jobs({}), _pg(), inventory) is None
    state.set_lob_exclusion("public.visits", "client_ip", False)
    warning = pre_load_network_type_warning(state, _Jobs({}), _pg(), inventory)
    assert warning is not None and warning[0] == _HEADER
