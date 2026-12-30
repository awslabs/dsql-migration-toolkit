"""A PostgreSQL inet primary key held as text on Aurora DSQL, from sink plugin v60 on.

An older plugin's CDC writes a host address as 1.2.3.4 where Full Load wrote 1.2.3.4/32, so an
update inserts a second row and a delete removes none. From v60 on CDC writes the netmask too
(connectors/dsql-sink DebeziumEventsInetTest), for a column whose own type is inet; from v63 on
for a domain over inet too. So:

- the warnings stop for a key that is itself inet on such a plugin, and for a domain on v63;
- Start CDC still says, as information, that a row written without the netmask before is not
  found (a table an older plugin's CDC, or another tool, wrote is reloaded first);
- with CDC only, where another tool loaded the rows, Start CDC says so from v60 on; where
  this tool's Full Load did, it warns as Full load + CDC does. CDC only copies every row again
  when it first starts, and both say so;
- on an older or unknown plugin the warnings stay and also name the redeploy.
"""

from __future__ import annotations

import pytest

from tests.test_v593_inet_text_key import (
    _HEADER,
    _NAMES,
    _applied,
    _dialog,
    _inventory,
    _pg,
    _start_section,
    _text_state,
)
from tests.test_cdc_topic_names import _Jobs

_REDEPLOY = "Delete CDC infrastructure and deploy it again with this version"
_COPY = ("copies every row again, unless it continues from the replication slot of an earlier "
         "Full load + CDC run")
_REMEDY = "Keep the key as inet: make sure Schema Conversion's DDL has the column as inet"


def test_which_plugins_write_the_netmask() -> None:
    from dsql_migrator.core.cdc import plugin_writes_inet_netmask

    for plugin in ("v60", "v61", "v100", " v60 "):
        assert plugin_writes_inet_netmask(plugin), plugin
    for plugin in ("v59", "v9", None, "", "latest", "60"):
        assert not plugin_writes_inet_netmask(plugin), plugin


@pytest.mark.parametrize("domain", [False, True])
@pytest.mark.parametrize("plugin", ["v58", "v59", None])
def test_an_older_or_unknown_plugin_keeps_the_warning(monkeypatch, plugin, domain) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    state = _text_state(plugin=plugin, applied=_applied("text"), loaded=True)
    ((tone, header, body),) = _cdc_ui._inet_text_key_notice(
        state, _pg(), _inventory(domain=domain), _NAMES)
    assert (tone, header) == ("warning", _HEADER)
    assert _REMEDY in body
    # FAILS WITHOUT THE FIX: the redeploy was not a way out.
    assert _REDEPLOY in body
    assert "CDC then writes the netmask too." in body


def test_from_v60_the_start_section_says_it_as_information(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: a warning that CDC does not find the rows Full Load wrote, which
    # is no longer true.
    state = _text_state(plugin="v60", applied=_applied("text"), loaded=True)
    ((tone, body),), start = _start_section(monkeypatch, state, _pg())
    assert tone == "info"
    assert body.startswith('"app"."hosts" (key column "ip", text): the source column is inet.')
    assert "CDC finds the rows Full Load wrote" in body
    # Not silent: a row written without the netmask before is still not found.
    assert "(1.2.3.4)" in body and "Drop & reload" in body and "before you start CDC" in body
    assert "inserts a second copy" in body and "leaves it in place" in body
    assert "disable" not in start.props_seen


def test_from_v60_the_dialog_says_it_as_information_too(monkeypatch) -> None:
    state = _text_state(plugin="v60", live={"app.hosts": {"ip": "inet"}},
                        applied=_applied("text"), loaded=True)
    ui, hits, reads = _dialog(monkeypatch, state, {"app.hosts": {"ip": "text"}})
    assert reads == [{"app.hosts": ["ip"]}]
    assert [tone for tone, _body in hits] == ["info"]
    assert ui.buttons["Start CDC"].enabled is not False


@pytest.mark.parametrize("plugin", ["v60", "v62"])
def test_before_v63_a_domain_over_inet_is_still_warned_about(plugin) -> None:
    # Guard: Debezium's type name for such a column is the domain's, so it gets no netmask.
    from dsql_migrator.ui.data_migration import _cdc_ui, pre_load_inet_text_key_warning

    state = _text_state(plugin=plugin, applied=_applied("text"), loaded=True)
    ((tone, _header, body),) = _cdc_ui._inet_text_key_notice(
        state, _pg(), _inventory(domain=True), _NAMES)
    assert tone == "warning" and _REMEDY in body and _REDEPLOY in body
    before = _text_state(plugin=plugin, applied=_applied("text"))
    _header, body = pre_load_inet_text_key_warning(
        before, _Jobs({}), _pg(), _inventory(domain=True))
    assert _REMEDY in body and _REDEPLOY in body


def test_from_v63_a_domain_over_inet_is_information_too() -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui, pre_load_inet_text_key_warning

    state = _text_state(plugin="v63", applied=_applied("text"), loaded=True)
    ((tone, _header, body),) = _cdc_ui._inet_text_key_notice(
        state, _pg(), _inventory(domain=True), _NAMES)
    assert tone == "info" and "CDC finds the rows Full Load wrote" in body
    before = _text_state(plugin="v63", applied=_applied("text"))
    assert pre_load_inet_text_key_warning(
        before, _Jobs({}), _pg(), _inventory(domain=True)) is None


@pytest.mark.parametrize("plugin, warned", [("v59", True), ("v60", False)])
def test_the_full_load_card_judges_the_plugin_cdc_will_run_on(plugin, warned) -> None:
    from dsql_migrator.ui.data_migration import pre_load_inet_text_key_warning

    state = _text_state(plugin=plugin, applied=_applied("text"))
    found = pre_load_inet_text_key_warning(state, _Jobs({}), _pg(), _inventory())
    assert (found is not None) is warned
    if found:
        assert _REMEDY in found[1] and _REDEPLOY in found[1]


def test_a_key_of_each_kind_gets_its_own_notice() -> None:
    from dsql_migrator.core.models import ColumnDef, SourceInventory, TableDef
    from dsql_migrator.ui.data_migration._models import split_inet_key_entries

    inventory = SourceInventory(tables=[TableDef(
        name="app.pairs", primary_key=["a", "b"],
        columns=[ColumnDef(name="a", mysql_type="inet"),
                 ColumnDef(name="b", mysql_type="ipaddr", type_kind="domain",
                           base_type="inet")])])
    a, b = ("app.pairs", "a", "text"), ("app.pairs", "b", "text")
    assert split_inet_key_entries([a, b], inventory=inventory, sink_plugin="v60") == (
        [b], [a], True)
    assert split_inet_key_entries([a, b], inventory=inventory, sink_plugin="v63") == (
        [], [a, b], False)
    assert split_inet_key_entries([a, b], inventory=inventory, sink_plugin="v59") == (
        [a, b], [], True)
    assert split_inet_key_entries([], inventory=inventory, sink_plugin="v59") == ([], [], False)


def _cdc_only(plugin, **over):
    from dsql_migrator.ui.data_migration import MigrationType

    return _text_state(MigrationType.CDC_ONLY, plugin=plugin,
                       **{"applied": _applied("text"), **over})


def _assert_cdc_only_words(body: str) -> None:
    """The notice in the words for rows another tool wrote: no Full Load to point at."""
    assert body.startswith('"app"."hosts" (key column "ip", text): the source column is inet.')
    assert "pg_dump and COPY write it without (1.2.3.4)" in body
    assert "load it again with the netmask" in body and "before you start CDC" in body
    assert "inserts a second copy" in body and "leaves it in place" in body
    # FAILS WITHOUT THE FIX: only an updated or deleted row was said to be at risk.
    assert _COPY in body and "each such row then gets a second copy at once" in body
    assert "If CDC will copy every row, emptying the table" in body
    assert "Full Load" not in body and "Drop & reload" not in body


def test_from_v60_cdc_only_says_it_in_the_start_section(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: nothing said that a key stored as 1.2.3.4 is no longer found.
    ((tone, body),), start = _start_section(monkeypatch, _cdc_only("v60"), _pg())
    assert tone == "info"
    _assert_cdc_only_words(body)
    assert "disable" not in start.props_seen


def test_from_v60_cdc_only_reads_the_target_when_starting(monkeypatch) -> None:
    from dsql_migrator.core import target_introspector
    from dsql_migrator.ui.data_migration import _cdc_ui

    # The earlier catalog read and the applied DDL disagree: only a read of the target tells.
    state = _cdc_only("v60", live={"app.hosts": {"ip": "inet"}})
    assert _cdc_ui._inet_text_key_notice(state, _pg(), _inventory(), _NAMES) is None
    monkeypatch.setattr(target_introspector, "target_column_types",
                        lambda columns, **_k: {"app.hosts": {"ip": "text"}})
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: "connect")
    ((tone, header, body),) = _cdc_ui._live_inet_text_key_notice(
        state, _pg(), _inventory(), _NAMES)
    assert (tone, header) == ("info", _HEADER)
    _assert_cdc_only_words(body)


@pytest.mark.parametrize("plugin, domain", [("v59", False), (None, False), ("v60", True)])
def test_cdc_only_says_nothing_where_cdc_still_writes_no_netmask(plugin, domain) -> None:
    # Guard: CDC then finds the 1.2.3.4 a dump wrote, and no Full Load wrote another form.
    from dsql_migrator.ui.data_migration import _cdc_ui

    assert _cdc_ui._inet_text_key_notice(
        _cdc_only(plugin), _pg(), _inventory(domain=domain), _NAMES) is None


@pytest.mark.parametrize("read", ["section", "dialog"])
@pytest.mark.parametrize("plugin, domain", [("v59", False), (None, False), ("v60", True)])
def test_cdc_only_after_this_tools_full_load_warns(monkeypatch, plugin, domain, read) -> None:
    # FAILS WITHOUT THE FIX: silent, although Full Load wrote 1.2.3.4/32 and CDC writes 1.2.3.4.
    from dsql_migrator.core import target_introspector
    from dsql_migrator.ui.data_migration import _cdc_ui

    state = _cdc_only(plugin, loaded=True)
    monkeypatch.setattr(target_introspector, "target_column_types",
                        lambda columns, **_k: {"app.hosts": {"ip": "text"}})
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _s: "connect")
    judge = (_cdc_ui._inet_text_key_notice if read == "section"
             else _cdc_ui._live_inet_text_key_notice)
    ((tone, header, body),) = judge(state, _pg(), _inventory(domain=domain), _NAMES)
    assert (tone, header) == ("warning", _HEADER)
    assert _REMEDY in body and _COPY in body
    assert "each host address then gets a second copy at once" in body
    # CDC only has no Full Load step to reload on.
    assert "switch the migration type to Full load + CDC" in body
    assert _REDEPLOY in body


def test_cdc_only_after_a_full_load_from_v60_stays_information() -> None:
    # Guard: CDC finds the rows this tool's Full Load wrote.
    from dsql_migrator.ui.data_migration import _cdc_ui

    ((tone, _header, body),) = _cdc_ui._inet_text_key_notice(
        _cdc_only("v60", loaded=True), _pg(), _inventory(), _NAMES)
    assert tone == "info"
    _assert_cdc_only_words(body)


def test_full_load_and_cdc_says_nothing_about_the_cdc_only_copy() -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    for plugin in ("v59", "v60"):
        state = _text_state(plugin=plugin, applied=_applied("text"), loaded=True)
        ((_tone, _header, body),) = _cdc_ui._inet_text_key_notice(
            state, _pg(), _inventory(), _NAMES)
        assert "copies every row again" not in body and "CDC only" not in body


@pytest.mark.parametrize("lang, limits, type_map", [
    ("en", ("as `pg_dump` and `COPY` do", "when it first starts it copies every row again",
            "emptying the table first is enough"),
     ()),  # chapter 6 says who is told
    ("ko", ("`pg_dump`나 `COPY`처럼 다른 도구가 썼습니다", "처음 시작할 때 모든 행을 다시 복사합니다",
            "테이블을 먼저 비우는 것으로 충분합니다"),
     ()),  # chapter 6 says who is told
    ("ja", ("`pg_dump` や `COPY` など、別のツールが書き込んだもの",
            "最初に開始したときに、すべての行をもう一度コピーします",
            "テーブルを空にするだけで十分です"),
     ()),  # chapter 6 says who is told
])
def test_the_manual_says_who_is_told_and_what_cdc_only_does(lang, limits, type_map) -> None:
    from pathlib import Path

    pages = Path(__file__).resolve().parents[1] / "docs" / "manual" / lang
    text = " ".join((pages / "06-limitations.md").read_text(encoding="utf-8").split())
    for sentence in limits:
        assert sentence in text
    row = (pages / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8")
    for sentence in type_map:
        assert sentence in row
