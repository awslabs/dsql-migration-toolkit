# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.593 A5: a PostgreSQL ``inet`` primary key held as text on Aurora DSQL is warned about.

Versions up to 0.1.591 created every inet column as text, and Schema Conversion can still
change one to text. Full Load writes such a key's host address with its netmask
(``1.2.3.4/32``, the text form of the source's inet) and CDC without it (``1.2.3.4``), so CDC
does not find the row Full Load wrote: an update inserts a second copy of the row and a delete
leaves it in place. Nothing said so, and it happens exactly on CDC infrastructure that streams
network types (sink plugin v58 and later), where the network-type checks read no column type.

- ``cdc_inet_text_key_tables`` names each such key: a source primary-key column that is inet
  (a domain over inet by its base type) and a character type on Aurora DSQL, judged by the
  target catalog when it holds the table, else by the applied DDL (``either``: by either).
- ``core.cdc.inet_text_key_warning`` words it, for the Start CDC section and for the Full Load
  card before the load.
- With Full load + CDC and a PostgreSQL source, the Start CDC section and the Full Load card
  before the load warn, on every sink plugin, and hold nothing.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import ast
import inspect
from types import SimpleNamespace

import pytest

from dsql_migrator.core import s3_provision
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
)
from dsql_migrator.ui.data_migration import MigrationType

from tests.test_g12_table_set_after_load import _Jobs
from tests.test_g128_deploy_review import _state

_HEADER = "An inet primary key is stored as text on Aurora DSQL"
_NAMES = ["app.hosts", "app.users"]


def _pg():
    return SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES, database="app"))


def _mysql():
    return SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.MYSQL))


def _inventory(*, domain: bool = False) -> SourceInventory:
    """app.hosts keyed on an inet ``ip`` (a domain over inet with ``domain``), with an inet
    column ``seen`` that is not a key; app.users keyed on a bigint with an inet column."""
    ip = (
        ColumnDef(name="ip", mysql_type="ipaddr", type_kind="domain", base_type="inet")
        if domain
        else ColumnDef(name="ip", mysql_type="inet")
    )
    return SourceInventory(tables=[
        TableDef(name="app.hosts", columns=[ip, ColumnDef(name="seen", mysql_type="inet")],
                 primary_key=["ip"]),
        TableDef(name="app.users", columns=[ColumnDef(name="id", mysql_type="bigint"),
                                            ColumnDef(name="ip", mysql_type="inet")],
                 primary_key=["id"]),
    ])


def _ddl(table: str, columns: str) -> SimpleNamespace:
    return SimpleNamespace(target_ddl=f'CREATE TABLE "app"."{table}" ({columns})')


def _applied(ip_type: str = "text") -> dict:
    return {
        "app.hosts": _ddl("hosts", f'"ip" {ip_type} PRIMARY KEY, "seen" text'),
        "app.users": _ddl("users", '"id" bigint PRIMARY KEY, "ip" text'),
    }


_TEXT_CATALOG = {
    "app.hosts": {"ip": "text", "seen": "text"},
    "app.users": {"id": "bigint", "ip": "text"},
}


# ---------------------------------------------------------------------------
# 1. The judgement on its own
# ---------------------------------------------------------------------------


def test_a_source_inet_key_that_is_text_on_the_target_is_counted() -> None:
    # FAILS WITHOUT THE FIX: nothing judged such a key (the helper is new).
    from dsql_migrator.ui.data_migration._models import cdc_inet_text_key_tables

    inv = _inventory()
    # The catalog holds the tables: its types decide, whatever the applied DDL says.
    assert cdc_inet_text_key_tables(
        _NAMES, inventory=inv, applied=_applied("inet"), live_column_types=_TEXT_CATALOG
    ) == [("app.hosts", "ip", "text")]
    native = {"app.hosts": {"ip": "inet", "seen": "text"}, "app.users": _TEXT_CATALOG["app.users"]}
    assert cdc_inet_text_key_tables(
        _NAMES, inventory=inv, applied=_applied("text"), live_column_types=native) == []
    # A text inet column that is not a key (app.hosts.seen, app.users.ip) is never counted:
    # a value written in two forms is Validation's business, not a lost change.
    assert all(column == "ip" and table == "app.hosts" for table, column, _t in
               cdc_inet_text_key_tables(_NAMES, inventory=inv, live_column_types=_TEXT_CATALOG))
    # The other character types count too, as the catalog and the applied DDL spell them.
    for spelled in ("character varying", "character", "varchar", "bpchar"):
        assert cdc_inet_text_key_tables(
            ["app.hosts"], inventory=inv, live_column_types={"app.hosts": {"ip": spelled}}
        ) == [("app.hosts", "ip", spelled)], spelled
    varchar = {"app.hosts": _ddl("hosts", '"ip" varchar(45) PRIMARY KEY')}
    assert cdc_inet_text_key_tables(["app.hosts"], inventory=inv, applied=varchar) == [
        ("app.hosts", "ip", "varchar")]
    # Not selected, no inventory, an unknown table: nothing.
    assert cdc_inet_text_key_tables(
        ["app.users"], inventory=inv, live_column_types=_TEXT_CATALOG) == []
    assert cdc_inet_text_key_tables(
        _NAMES, inventory=None, live_column_types=_TEXT_CATALOG) == []
    assert cdc_inet_text_key_tables(["app.hosts"], inventory=inv) == []


def test_a_table_the_catalog_does_not_hold_is_judged_by_its_applied_ddl() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_inet_text_key_tables

    inv = _inventory()
    assert cdc_inet_text_key_tables(_NAMES, inventory=inv, applied=_applied("text")) == [
        ("app.hosts", "ip", "text")]
    assert cdc_inet_text_key_tables(_NAMES, inventory=inv, applied=_applied("inet")) == []
    # The catalog holds another table only: this one still falls back to its DDL.
    assert cdc_inet_text_key_tables(
        _NAMES, inventory=inv, applied=_applied("text"),
        live_column_types={"app.users": _TEXT_CATALOG["app.users"]},
    ) == [("app.hosts", "ip", "text")]


def test_a_domain_over_inet_is_judged_by_its_base_type() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_inet_text_key_tables

    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=_inventory(domain=True), live_column_types=_TEXT_CATALOG
    ) == [("app.hosts", "ip", "text")]


def test_either_counts_a_key_the_catalog_or_the_ddl_has_as_text() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_inet_text_key_tables

    inv = _inventory()
    native = {"app.hosts": {"ip": "inet"}}
    # The catalog says inet, the DDL a Drop & reload re-creates it from says text.
    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=inv, applied=_applied("text"), live_column_types=native) == []
    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=inv, applied=_applied("text"), live_column_types=native,
        either=True,
    ) == [("app.hosts", "ip", "text")]
    # The catalog says text: counted, with the catalog's type, whatever the DDL says.
    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=inv, applied=_applied("inet"),
        live_column_types={"app.hosts": {"ip": "character varying"}}, either=True,
    ) == [("app.hosts", "ip", "character varying")]
    # Both say inet: nothing.
    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=inv, applied=_applied("inet"), live_column_types=native,
        either=True,
    ) == []


# ---------------------------------------------------------------------------
# 2. The text
# ---------------------------------------------------------------------------


def test_the_start_cdc_text() -> None:
    from dsql_migrator.core.cdc import CDC_INET_TEXT_KEY_HEADER, inet_text_key_warning

    assert CDC_INET_TEXT_KEY_HEADER == _HEADER
    assert inet_text_key_warning([]) is None
    header, body = inet_text_key_warning([("app.hosts", "ip", "text")])
    assert header == _HEADER
    assert body == (
        '"app"."hosts" (key column "ip", text): the source column is inet, but on Aurora DSQL '
        "it is text. Full Load wrote a host address with its netmask (1.2.3.4/32) and CDC "
        "writes it without (1.2.3.4), so CDC does not find the row Full Load wrote: an update "
        "inserts a second copy of the row, a delete leaves it in place, and only Validation "
        "shows it. Keep the key as inet: make sure Schema Conversion's DDL has the column as "
        "inet, then run Full Load again with Drop & reload so the table is re-created from it, "
        "on CDC infrastructure deployed by version 0.1.592 or later."
    )


@pytest.mark.parametrize("text_in, where", [
    ("target", "on Aurora DSQL it is text now"),
    ("ddl", "Schema Conversion's DDL has it as text"),
    ("mixed", "on Aurora DSQL it is text now or Schema Conversion's DDL has it as text"),
])
def test_the_pre_load_text(text_in, where) -> None:
    from dsql_migrator.core.cdc import inet_text_key_warning

    header, body = inet_text_key_warning(
        [("app.hosts", "ip", "text")], before_load=True, text_in=text_in)
    assert header == _HEADER
    assert body == (
        f'"app"."hosts" (key column "ip", text): the source column is inet, but {where}. Full '
        "Load writes a host address with its netmask (1.2.3.4/32) and CDC without it "
        "(1.2.3.4), so CDC would not find the rows this load writes: an update would insert a "
        "second copy of the row and a delete would leave it in place. Keep the key as inet: "
        "make sure Schema Conversion's DDL has the column as inet, and load with Drop & reload "
        "so the table is re-created from it, on CDC infrastructure deployed by version 0.1.592 "
        "or later."
    )


def test_the_names_are_quoted_and_bounded_to_five() -> None:
    from dsql_migrator.core.cdc import inet_text_key_warning

    entries = [(f"app.h{i}", "ip", "text") for i in range(6)]
    for before_load in (False, True):
        _header, body = inet_text_key_warning(entries, before_load=before_load)
        listed = body.split(": the source column", 1)[0]
        assert listed == (
            '"app"."h0" (key column "ip", text), "app"."h1" (key column "ip", text), '
            '"app"."h2" (key column "ip", text), "app"."h3" (key column "ip", text), '
            '"app"."h4" (key column "ip", text) and 1 more'
        )
        assert "1.2.3.4/32" in body and "Drop & reload" in body
    # A quote in a name is doubled; a name is split at its first '.', as the sink splits it.
    _header, body = inet_text_key_warning([('app.my"t.x', 'a"b', "character varying")])
    assert body.startswith('"app"."my""t.x" (key column "a""b", character varying): ')


# ---------------------------------------------------------------------------
# 3. The Start CDC section
# ---------------------------------------------------------------------------


def _text_state(mtype=MigrationType.FULL_LOAD_AND_CDC, *, plugin="v58", phase="infra",
                live=_TEXT_CATALOG, applied=None):
    """``_NAMES`` selected, with the applied DDL and the target catalog (``live``) of the
    screen's exclusion inputs, on a stack deployed with sink plugin ``plugin``."""
    from dsql_migrator.ui.data_migration._models import ExclusionInputs

    state = _state(_NAMES, mtype, phase=phase)
    applied = dict(_applied("inet") if applied is None else applied)
    state.set_exclusion_inputs_resolver(lambda: ExclusionInputs(
        selected=list(_NAMES), applied=applied, preserve_foreign_keys=True,
        live_column_types=live))
    if plugin is not None:
        state.set_cdc_deployed_plugin_version(plugin)
    return state


def _start_section(monkeypatch, state, session):
    from dsql_migrator.ui.data_migration import _cdc_ui

    from tests.test_ui_data_migration import _RecordingUi

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw))
    state.set_prereq_gated_mode(MigrationMode.CDC)
    ui = _RecordingUi()
    _cdc_ui._render_cdc_start_button(
        ui, state, _Jobs({}), lambda: None, inventory=_inventory(), session=session)
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    return [(n["tone"], n["body"]) for n in notices if n.get("header") == _HEADER], start


@pytest.mark.parametrize("plugin", ["v58", "v57"])
def test_the_start_section_warns_about_a_text_inet_key_on_every_plugin(monkeypatch, plugin) -> None:
    # FAILS WITHOUT THE FIX: Start CDC was offered with nothing said, and CDC then inserted
    # a second copy of every updated row and left every deleted one in place.
    from dsql_migrator.ui.data_migration._cdc_ui import _network_type_context

    state = _text_state(plugin=plugin)
    if plugin == "v58":
        # Why the check reads its own inputs: on v58 the network-type context reads no type.
        assert _network_type_context(state, deploy=False)["live_column_types"] is None
    hits, start = _start_section(monkeypatch, state, _pg())
    assert len(hits) == 1
    tone, body = hits[0]
    assert tone == "warning"
    assert body.startswith('"app"."hosts" (key column "ip", text): the source column is inet, '
                           "but on Aurora DSQL it is text.")
    # A warning only: Start CDC stays offered.
    assert "disable" not in start.props_seen


@pytest.mark.parametrize("case", ["cdc only", "mysql", "inet target"])
def test_the_start_section_says_nothing_otherwise(monkeypatch, case) -> None:
    session = _pg()
    if case == "cdc only":
        state = _text_state(MigrationType.CDC_ONLY)
    elif case == "mysql":
        state, session = _text_state(), _mysql()
    else:
        state = _text_state(live={"app.hosts": {"ip": "inet"}})
    hits, _start = _start_section(monkeypatch, state, session)
    assert hits == []


# ---------------------------------------------------------------------------
# 4. The Full Load card before a Full load + CDC load
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("stack", ["deployed v58", "none yet"])
def test_the_pre_load_card_warns_on_a_plugin_that_streams_network_types(
    monkeypatch, stack,
) -> None:
    # FAILS WITHOUT THE FIX: nothing was said before the load (and built on the network-type
    # context's inputs, which are empty on such a plugin, nothing would be).
    from dsql_migrator.ui.data_migration import (
        data_migration_exclusion_block,
        pre_load_inet_text_key_warning,
    )

    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v58")
    state = (
        _text_state() if stack == "deployed v58" else _text_state(plugin=None, phase="absent")
    )
    warning = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert warning is not None
    header, body = warning
    assert header == _HEADER
    assert body.startswith('"app"."hosts" (key column "ip", text): the source column is inet, '
                           "but on Aurora DSQL it is text now.")
    # Never a hold.
    assert data_migration_exclusion_block(state, _Jobs({}), _pg(), _inventory()) is None


def test_the_pre_load_card_says_where_the_key_is_text() -> None:
    from dsql_migrator.ui.data_migration import pre_load_inet_text_key_warning

    # Not on Aurora DSQL yet: the DDL the load creates the table from has it as text.
    state = _text_state(live=None, applied=_applied("text"))
    _header, body = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert "but Schema Conversion's DDL has it as text." in body
    # The catalog says inet, but a Drop & reload would re-create the table as text.
    state = _text_state(live={"app.hosts": {"ip": "inet"}}, applied=_applied("text"))
    _header, body = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert "but Schema Conversion's DDL has it as text." in body


def test_the_pre_load_card_says_nothing_otherwise() -> None:
    from dsql_migrator.ui.data_migration import pre_load_inet_text_key_warning

    inv, jobs = _inventory(), _Jobs({})
    # After the load starts: Start CDC's section speaks instead.
    loaded = _text_state()
    loaded.job_id = "job-1"
    assert pre_load_inet_text_key_warning(loaded, jobs, _pg(), inv) is None
    # A MySQL source, CDC only, Full load only, a key that is inet on both sides.
    assert pre_load_inet_text_key_warning(_text_state(), jobs, _mysql(), inv) is None
    for mtype in (MigrationType.CDC_ONLY, MigrationType.FULL_LOAD_ONLY):
        assert pre_load_inet_text_key_warning(_text_state(mtype), jobs, _pg(), inv) is None
    native = _text_state(live={"app.hosts": {"ip": "inet"}})
    assert pre_load_inet_text_key_warning(native, jobs, _pg(), inv) is None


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
        selected_names=_NAMES, guard_reason=None, pre_load_inet_key_warning=warning,
        start_full_load=noop, retry_failed_load=noop, reload_table=noop,
        accept_quarantine_and_continue=noop, stop_full_load=noop, refresh=noop,
        retry_tables=noop, schema_recreate_candidates=lambda: [],
    )
    return [n for n in notices if n[1] == _HEADER]


def test_the_full_load_card_renders_the_warning_before_the_load(monkeypatch) -> None:
    from tests.test_cdc_topic_names import _counts
    from tests.test_g131_table_list_warning import _loaded

    warning = (_HEADER, "BODY")
    assert _render_card(monkeypatch, job=None, warning=warning) == [("warning", _HEADER, "BODY")]
    assert _render_card(monkeypatch, job=_loaded(_NAMES, _counts(_NAMES)), warning=warning) == []


def test_the_screen_hands_the_inet_key_warning_to_the_full_load_card() -> None:
    import dsql_migrator.ui.data_migration as dm

    tree = ast.parse(inspect.getsource(dm.build_data_migration_screen))
    (step,) = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
               and getattr(n.func, "id", None) == "_render_full_load_step"]
    (kw,) = [k for k in step.keywords if k.arg == "pre_load_inet_key_warning"]
    assert ast.unparse(kw.value) == "_inet_key_warning"
    (assign,) = [n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                 and any(getattr(t, "id", None) == "_inet_key_warning" for t in n.targets)]
    assert ast.unparse(assign.value.func) == "pre_load_inet_text_key_warning"
    # The gate every Full Load entry point reads never judges the key.
    assert "inet_text_key" not in inspect.getsource(dm.data_migration_exclusion_block)


# ---------------------------------------------------------------------------
# 5. The manual names the warning (en, ko, ja)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("language", ["en", "ko", "ja"])
def test_the_type_map_row_names_the_warning(language) -> None:
    from pathlib import Path

    from dsql_migrator.core.cdc import CDC_INET_TEXT_KEY_HEADER

    page = Path(__file__).resolve().parents[1] / "docs" / "manual" / language / (
        "02-evaluation-and-schema-conversion.md")
    (row,) = [line for line in page.read_text(encoding="utf-8").splitlines()
              if line.startswith("| `inet`, `cidr`, `macaddr`, `macaddr8` |")]
    assert f"(*{CDC_INET_TEXT_KEY_HEADER}*)" in row, language
    assert "Full load + CDC" in row and "Start CDC" in row, language


def test_the_pre_load_text_says_mixed_when_keys_are_text_in_both_places() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_pre_load_inet_text_key_warning

    inv = SourceInventory(tables=[
        TableDef(name=n, columns=[ColumnDef(name="ip", mysql_type="inet")], primary_key=["ip"])
        for n in ("app.a", "app.b")
    ])
    applied = {"app.a": _ddl("a", '"ip" inet PRIMARY KEY'),
               "app.b": _ddl("b", '"ip" text PRIMARY KEY')}
    # app.a is text on Aurora DSQL; app.b is not there yet, and its DDL has it as text.
    _header, body = cdc_pre_load_inet_text_key_warning(
        ["app.a", "app.b"], inventory=inv, applied=applied,
        live_column_types={"app.a": {"ip": "text"}})
    assert body.startswith(
        '"app"."a" (key column "ip", text), "app"."b" (key column "ip", text): the source '
        "column is inet, but on Aurora DSQL it is text now or Schema Conversion's DDL has it as "
        "text.")
    assert cdc_pre_load_inet_text_key_warning(["app.a"], inventory=inv, applied=applied) is None
