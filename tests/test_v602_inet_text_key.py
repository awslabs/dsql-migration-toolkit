"""A PostgreSQL inet primary key held as text on Aurora DSQL, from sink plugin v60 on.

An older plugin's CDC writes a host address as 1.2.3.4 where Full Load wrote 1.2.3.4/32, so an
update inserts a second row and a delete removes none. From v60 on CDC writes the netmask too
(connectors/dsql-sink DebeziumEventsInetTest), for a column whose own type is inet; a domain
over inet still arrives without it. So:

- the warnings stop for a key that is itself inet on such a plugin, and stay for a domain;
- Start CDC still says, as information, that a row written without the netmask before is not
  found (a table an older plugin's CDC, or another tool, wrote is reloaded first);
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
    # FAILS WITHOUT THE FIX: the redeploy was not a way out. It is not one for a domain.
    assert (_REDEPLOY in body) is not domain
    if not domain:
        assert "except for a column whose type is a domain over inet" in body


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


def test_from_v60_a_domain_over_inet_is_still_warned_about() -> None:
    # Guard: Debezium's type name for such a column is the domain's, so it gets no netmask.
    from dsql_migrator.ui.data_migration import _cdc_ui, pre_load_inet_text_key_warning

    state = _text_state(plugin="v60", applied=_applied("text"), loaded=True)
    ((tone, _header, body),) = _cdc_ui._inet_text_key_notice(
        state, _pg(), _inventory(domain=True), _NAMES)
    assert tone == "warning" and _REMEDY in body and _REDEPLOY not in body
    before = _text_state(plugin="v60", applied=_applied("text"))
    _header, body = pre_load_inet_text_key_warning(
        before, _Jobs({}), _pg(), _inventory(domain=True))
    assert _REMEDY in body and _REDEPLOY not in body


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
        [b], [a], False)
    assert split_inet_key_entries([a, b], inventory=inventory, sink_plugin="v59") == (
        [a, b], [], True)
    assert split_inet_key_entries([], inventory=inventory, sink_plugin="v59") == ([], [], False)
