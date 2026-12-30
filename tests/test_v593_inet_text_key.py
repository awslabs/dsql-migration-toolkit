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
- With Full load + CDC and a PostgreSQL source, the Full Load card before the load and Start
  CDC after it warn, on every sink plugin, and hold nothing: the Start CDC section where the
  catalog read and the applied DDL agree, its dialog by a read of the target as it is now
  (step 5 review follow-up, section 6).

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
        "inet, then reload the table on the Full Load step ('Reload specific tables…') "
        "choosing Drop & reload, so it is re-created from it, on CDC infrastructure deployed "
        "by version 0.1.592 or later."
    )
    # v0.1.593 final review: after the load, "run Full Load again" read as reloading every
    # table; the card names the one-table reload the Validation step names too.
    assert "run Full Load again" not in body, body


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
                live=_TEXT_CATALOG, applied=None, loaded=False):
    """``_NAMES`` selected, with the applied DDL and the target catalog (``live``) of the
    screen's exclusion inputs, on a stack deployed with sink plugin ``plugin``; ``loaded``:
    after a Full Load (job ``job-1``)."""
    from dsql_migrator.ui.data_migration._models import ExclusionInputs

    state = _state(_NAMES, mtype, phase=phase)
    applied = dict(_applied("inet") if applied is None else applied)
    state.set_exclusion_inputs_resolver(lambda: ExclusionInputs(
        selected=list(_NAMES), applied=applied, preserve_foreign_keys=True,
        live_column_types=live))
    if plugin is not None:
        state.set_cdc_deployed_plugin_version(plugin)
    if loaded:
        state.job_id = "job-1"
    return state


def _start_section(monkeypatch, state, session):
    from dsql_migrator.ui.data_migration import _cdc_ui

    from tests.test_cdc_topic_names import _counts
    from tests.test_g131_table_list_warning import _loaded
    from tests.test_ui_data_migration import _RecordingUi

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw))
    state.set_prereq_gated_mode(MigrationMode.CDC)
    ui = _RecordingUi()
    # The Full Load the state records (``loaded``): a finished one.
    jobs = _Jobs({"job-1": _loaded(_NAMES, _counts(_NAMES))} if state.job_id else {})
    _cdc_ui._render_cdc_start_button(
        ui, state, jobs, lambda: None, inventory=_inventory(), session=session)
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    return [(n["tone"], n["body"]) for n in notices if n.get("header") == _HEADER], start


@pytest.mark.parametrize("plugin", ["v58", "v57"])
def test_the_start_section_warns_about_a_text_inet_key_on_every_plugin(monkeypatch, plugin) -> None:
    # FAILS WITHOUT THE FIX: Start CDC was offered with nothing said, and CDC then inserted
    # a second copy of every updated row and left every deleted one in place.
    from dsql_migrator.ui.data_migration._cdc_ui import _network_type_context

    # DELIBERATE step 5 review update: after a Full Load (before it, the Full Load card
    # warns), and with the applied DDL agreeing with the catalog read: where they disagree,
    # only the dialog's read of the target can tell (section 6).
    state = _text_state(plugin=plugin, applied=_applied("text"), loaded=True)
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
    # DELIBERATE step 5 review update: after a Full Load with a DDL that has the key as text,
    # so each case says nothing for its own reason only.
    session = _pg()
    loaded = {"applied": _applied("text"), "loaded": True}
    if case == "cdc only":
        # Rows another tool wrote; after this tool's Full Load it warns (test_v602_inet_text_key).
        state = _text_state(MigrationType.CDC_ONLY, applied=_applied("text"))
    elif case == "mysql":
        state, session = _text_state(**loaded), _mysql()
    else:
        state = _text_state(live={"app.hosts": {"ip": "inet"}}, **loaded)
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


def test_the_network_type_card_agrees_with_the_inet_key_card() -> None:
    """v0.1.593 final review. FAILS WITHOUT THE FIX: on a stack deployed with an older sink
    plugin, a table whose target holds its inet key as text while the applied DDL has inet
    got two cards that disagreed -- the network-type card said "load it without re-creating
    it", the inet-key card that a Drop & reload must re-create it as inet."""
    from dsql_migrator.ui.data_migration import (
        pre_load_inet_text_key_warning,
        pre_load_network_type_warning,
    )

    state = _text_state(plugin="v57", applied=_applied("inet"))
    _h, network = pre_load_network_type_warning(state, _Jobs({}), _pg(), _inventory())
    _h, inet_key = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert "load with Drop & reload" in inet_key, inet_key
    assert "without re-creating" not in network, network
    assert (
        "app.hosts cannot stay as it is: its inet primary key needs the Drop & reload that "
        f"the warning '{_HEADER}' describes, which CDC streams only on CDC infrastructure "
        "deployed again, so Delete CDC infrastructure and deploy it again before the load."
    ) in network, network


def test_the_network_type_card_still_offers_the_plain_tables_their_route() -> None:
    """A reloaded table without such a key keeps "load it without re-creating it" beside
    one that has it."""
    from dsql_migrator.ui.data_migration import pre_load_network_type_warning
    from dsql_migrator.ui.data_migration._models import cdc_pre_load_network_type_warning

    applied = {"app.hosts": _ddl("hosts", '"ip" inet PRIMARY KEY, "seen" text'),
               "app.users": _ddl("users", '"id" bigint PRIMARY KEY, "ip" inet')}
    state = _text_state(plugin="v57", applied=applied)
    _h, body = pre_load_network_type_warning(state, _Jobs({}), _pg(), _inventory())
    assert (
        "On Aurora DSQL now, app.users has no such column that CDC captures, so CDC can "
        "stream it as it is: load it without re-creating it. app.hosts cannot stay as it is:"
    ) in body, body
    # Without the inventory (a MySQL source has no inet), the card is as it was.
    plain = cdc_pre_load_network_type_warning(
        _NAMES, planned=True, table_lock=None, sink_plugin="v57", applied=applied,
        live_column_types=_TEXT_CATALOG)
    assert "cannot stay as" not in plain[1]
    assert "CDC can stream them as they are: load them without re-creating them." in plain[1]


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
    heading = {"en": "##### Network addresses with CDC\n",
               "ko": "##### CDC를 쓸 때의 네트워크 주소\n",
               "ja": "##### CDC でのネットワークアドレス\n"}.get(language)
    if heading:  # the page keeps this under its own heading, not in the row
        row = page.read_text(encoding="utf-8").split(heading, 1)[1].split("\n#", 1)[0]
        row = " ".join(row.split())
    assert f"(*{CDC_INET_TEXT_KEY_HEADER}*)" in row, language
    assert ("Full load + CDC" in row or heading) and "Start CDC" in row, language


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


# ---------------------------------------------------------------------------
# 6. Step 5 review follow-up: Start CDC judges the key as it is after the load
# ---------------------------------------------------------------------------
#
# The target catalog the Start section reads is the one Evaluation or Schema Conversion read,
# and nothing reads it again after a load: a Drop & reload re-creates the table from the
# applied DDL, an append keeps it. So the section warns only where that catalog and the DDL
# agree, and the Start CDC dialog reads the target for the rest. Before any load, the Full
# Load card warns, in the words for a load not run yet, and the section says nothing.


def test_both_counts_a_key_the_catalog_and_the_ddl_agree_about() -> None:
    from dsql_migrator.ui.data_migration._models import (
        cdc_inet_key_columns,
        cdc_inet_text_key_tables,
    )

    inv = _inventory()

    def judged(live, applied):
        return cdc_inet_text_key_tables(
            ["app.hosts"], inventory=inv, applied=applied, live_column_types=live, both=True)

    text, native = {"app.hosts": {"ip": "text"}}, {"app.hosts": {"ip": "inet"}}
    # Both text: counted, with the catalog's type.
    assert judged(text, _applied("text")) == [("app.hosts", "ip", "text")]
    assert judged({"app.hosts": {"ip": "character varying"}}, _applied("text")) == [
        ("app.hosts", "ip", "character varying")]
    # FAILS WITHOUT THE FIX (the catalog alone decided): the catalog read text, the DDL a
    # Drop & reload re-creates the table from says inet -- the load may have done either.
    assert judged(text, _applied("inet")) == []
    assert cdc_inet_text_key_tables(
        ["app.hosts"], inventory=inv, applied=_applied("inet"), live_column_types=text,
    ) == [("app.hosts", "ip", "text")]
    # The catalog read inet: nothing, whatever the DDL says (the dialog reads the target).
    assert judged(native, _applied("text")) == []
    # No DDL for the table: nothing could have re-created it, the catalog stands.
    assert judged(text, {}) == [("app.hosts", "ip", "text")]
    # The catalog does not hold the table: its DDL decides, as before.
    assert judged(None, _applied("text")) == [("app.hosts", "ip", "text")]
    assert judged(None, _applied("inet")) == []
    # The key columns the dialog's read asks for: inet source keys only, in key order.
    assert cdc_inet_key_columns(_NAMES, inventory=inv) == {"app.hosts": ["ip"]}
    assert cdc_inet_key_columns(_NAMES, inventory=None) == {}


def test_the_start_section_says_nothing_before_a_full_load(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: with the CDC infrastructure deployed before the load, the section
    # said Full Load "wrote" rows and to run it "again", beside the Full Load card's warning
    # for a load not run yet.
    from dsql_migrator.ui.data_migration import pre_load_inet_text_key_warning

    state = _text_state(applied=_applied("text"))
    assert state.job_id is None
    hits, start = _start_section(monkeypatch, state, _pg())
    assert hits == []
    assert "disable" not in start.props_seen
    # The Full Load card says it, in its own words.
    _header, body = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert "so CDC would not find the rows this load writes" in body


@pytest.mark.parametrize("live, ddl", [("text", "inet"), ("inet", "text")])
def test_the_start_section_leaves_a_disagreement_to_the_dialog(monkeypatch, live, ddl) -> None:
    # FAILS WITHOUT THE FIX (text, inet): the catalog read before a Drop & reload said text,
    # and the section kept telling the operator to Drop & reload, which they had just done.
    state = _text_state(live={"app.hosts": {"ip": live}}, applied=_applied(ddl), loaded=True)
    hits, start = _start_section(monkeypatch, state, _pg())
    assert hits == []
    assert "disable" not in start.props_seen


def _dialog(monkeypatch, state, found, *, session=None):
    """The REAL Start CDC dialog over ``_inventory()``, with the target's column types
    ``found`` (``{table: {column: type}}``, or raised). Returns ``(ui, hits, reads)``: the
    inet-key notices as ``(tone, body)`` and what each read of the target asked for."""
    import asyncio

    import nicegui

    from dsql_migrator.core import target_introspector
    from dsql_migrator.ui.data_migration import _cdc_ui

    from dsql_migrator.core.models import Watermark

    from tests.test_cdc_topic_names import _counts
    from tests.test_g25_pg import AT_START, CAPTURED
    from tests.test_ui_data_migration import _DialogUi

    ui = _DialogUi()
    notices: list = []
    reads: list = []

    def _notice(_ui, *, tone="info", icon=None, header="", body=""):
        ui.notices.append((tone, header))
        notices.append((tone, header, body))

    def _read(columns, *, connection_factory):
        reads.append({name: list(cols) for name, cols in columns.items()})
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
    monkeypatch.setattr(target_introspector, "target_column_types", _read)
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: "connect")
    # No trigger on the captured tables (the dialog reads them too, v0.1.596).
    monkeypatch.setattr(_cdc_ui, "_read_target_triggers", lambda *_a, **_k: {})
    monkeypatch.setattr(_cdc_ui, "_render_notice", _notice)
    for name in ("cdc_deploy_connection_blocker", "_probe_binlog_resume_gap",
                 "_probe_cdc_blocking_foreign_keys", "_pg_objects_gate_block",
                 "_live_network_type_context", "_table_lock", "_log_cdc_event"):
        monkeypatch.setattr(_cdc_ui, name, lambda *_a, **_k: None)
    monkeypatch.setattr(
        _cdc_ui, "_current_job", lambda _jm, job_id: fl_job if job_id == "job-1" else None)
    monkeypatch.setattr(nicegui, "run", _Run, raising=False)
    asyncio.run(_cdc_ui._open_cdc_start_dialog(
        ui, state, lambda: None, session=session or _pg(), job_manager=object(),
        inventory=_inventory(),
    ))
    return ui, [(tone, body) for tone, header, body in notices if header == _HEADER], reads


@pytest.mark.parametrize("live, ddl, now, shown", [
    ("text", "inet", "inet", False),   # Drop & reload re-created it from the DDL
    ("text", "inet", "text", True),    # appended into the table 0.1.591 created as text
    ("inet", "text", "text", True),    # Drop & reload re-created it from a DDL edited to text
    ("inet", "text", "inet", False),   # appended into the inet table
])
def test_the_start_dialog_judges_the_key_by_the_target_now(monkeypatch, live, ddl, now, shown) -> None:
    # FAILS WITHOUT THE FIX: the dialog read nothing, so a Drop & reload from a DDL edited to
    # text (the catalog read inet) was never warned about, and an append into a text key
    # only by the section, whatever the load had done.
    state = _text_state(live={"app.hosts": {"ip": live}}, applied=_applied(ddl), loaded=True)
    ui, hits, reads = _dialog(monkeypatch, state, {"app.hosts": {"ip": now}})
    # One read, of the inet key columns only.
    assert reads == [{"app.hosts": ["ip"]}]
    if shown:
        assert len(hits) == 1
        tone, body = hits[0]
        assert tone == "warning"
        assert body.startswith(f'"app"."hosts" (key column "ip", {now}): the source column is '
                               "inet, but on Aurora DSQL it is text. Full Load wrote ")
    else:
        assert hits == []
    # A warning only: Start CDC stays offered.
    assert ui.buttons["Start CDC"].enabled is not False


def test_the_start_dialog_says_nothing_when_the_target_cannot_be_read(monkeypatch) -> None:
    state = _text_state(applied=_applied("text"), loaded=True)
    ui, hits, reads = _dialog(monkeypatch, state, OSError("unreachable"))
    assert reads == [{"app.hosts": ["ip"]}]
    assert hits == []
    assert ui.buttons["Start CDC"].enabled is not False


@pytest.mark.parametrize("case", ["no load", "mysql", "cdc only", "no inet key", "no target"])
def test_the_start_dialog_reads_nothing_when_there_is_nothing_to_judge(monkeypatch, case) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    session = _pg()
    state = _text_state(applied=_applied("text"), loaded=case != "no load")
    if case == "mysql":
        session = _mysql()
    elif case == "cdc only":
        state = _text_state(MigrationType.CDC_ONLY, applied=_applied("text"))
    if case == "no inet key":
        names = ["app.users"]
    else:
        names = list(_NAMES)
    reads: list = []
    from dsql_migrator.core import target_introspector

    monkeypatch.setattr(target_introspector, "target_column_types",
                        lambda columns, **_k: reads.append(columns) or {})
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory",
                        lambda _s: None if case == "no target" else "connect")
    assert _cdc_ui._live_inet_text_key_notice(state, session, _inventory(), names) is None
    assert reads == []


def test_the_target_read_asks_for_the_key_columns_in_one_query() -> None:
    from dsql_migrator.core.target_introspector import COLUMN_TYPES_QUERY, target_column_types

    executed: list = []
    closed: list = []

    class _Cursor:
        def execute(self, statement, params=None):
            executed.append((statement, params))

        def fetchall(self):
            # The query's bounds are a superset: app.users.ip and other.hosts.ip match them
            # too, and are not kept.
            return [("app", "hosts", "ip", "inet", None), ("app", "users", "ip", "text", None),
                    ("other", "hosts", "ip", "text", None),
                    ("other", "users", "id", "timestamp without time zone", 3)]

        def close(self):
            closed.append("cursor")

    class _Connection:
        def cursor(self):
            return _Cursor()

        def close(self):
            closed.append("connection")

    asked = {"app.hosts": ["ip"], "other.users": ["id"], "bare": ["ip"], "app.none": []}
    assert target_column_types(asked, connection_factory=_Connection) == {
        "app.hosts": {"ip": "inet"}, "other.users": {"id": "timestamp without time zone"}}
    assert executed == [(COLUMN_TYPES_QUERY, {
        "schemas": ["app", "other"], "tables": ["hosts", "users"], "columns": ["id", "ip"]})]
    assert "information_schema.columns" in COLUMN_TYPES_QUERY
    assert closed == ["cursor", "connection"]
    # A type of the same name can keep fewer digits of a second.
    assert target_column_types(asked, connection_factory=_Connection, with_precision=True) == {
        "app.hosts": {"ip": "inet"}, "other.users": {"id": "timestamp without time zone(3)"}}
    # Nothing to ask for: no connection at all.
    assert target_column_types({"bare": ["ip"]}, connection_factory=lambda: 1 / 0) == {}

    def _down():
        raise OSError("unreachable")

    with pytest.raises(OSError):
        target_column_types({"app.hosts": ["ip"]}, connection_factory=_down)
