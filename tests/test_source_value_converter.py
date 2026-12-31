# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The source value converter: the source connector sends a value in the source database's own
text (cdc-stack parameters SourceValueConverter and SourceTextColumns).

The converter is a jar in the source plugin ZIPs from plugin v63 on. A connector configured with
it on an earlier ZIP fails, and every stack that is deployed before v63 has an earlier ZIP, so:

- the template adds no key to a connector while SourceValueConverter is empty, its default;
- Start CDC sends the two parameters only to a stack whose PluginVersion is v63 or later.

Then what is sent: the converter for the MySQL version, and the PostgreSQL columns that Aurora
DSQL holds as text, within CloudFormation's limit for one parameter.
Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.cdc import (
    CDC_PARAMETER_BYTE_LIMIT,
    CDC_SOURCE_TEXT_COLUMNS_PARAM,
    CDC_SOURCE_VALUE_CONVERTER_PARAM,
    choose_source_text,
    mysql_value_converter,
    plugin_value_tier,
    plugin_writes_as_bundled,
    plugin_writes_source_text,
    source_text_size_refusal,
    with_source_text,
)
from dsql_migrator.core.cdc_deployer import CdcDeployError, run_cdc_start
from dsql_migrator.core.cdc_postgres import source_text_candidates, source_text_columns
from dsql_migrator.core.models import ColumnDef, SourceInventory, SourceType, TableDef
from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_status, _cdc_ui
from tests.test_cdc_deploy_stages import (
    SINK,
    SRC,
    STACK,
    _FakeDeployer,
    _FakeHandle,
    _start_params,
    _watermark,
)
from tests.test_sink_plugin_v60 import _advisories

yaml = pytest.importorskip("yaml")

_TEMPLATE = yaml.safe_load(
    (Path(__file__).resolve().parents[1] / "deploy/cdc-stack/cdc-stack.yaml").read_text(
        encoding="utf-8"
    )
)
_BOTH = (CDC_SOURCE_VALUE_CONVERTER_PARAM, CDC_SOURCE_TEXT_COLUMNS_PARAM)
_MYSQL, _POSTGRES = "DebeziumSourceConnector", "PostgresSourceConnector"
_LIST = r"^(cdc_demo\.orders\.(flags|rate))$"


# ---------------------------------------------------------------------------
# 1. The template
# ---------------------------------------------------------------------------

_NO_VALUE = object()


def _holds(node: dict, params: dict) -> bool:
    ((fn, args),) = node.items()
    if fn == "Condition":
        return _holds(_TEMPLATE["Conditions"][args], params)
    if fn == "Fn::Equals":
        left, right = (_resolved(arg, params) for arg in args)
        return left == right
    if fn == "Fn::Not":
        return not _holds(args[0], params)
    return {"Fn::And": all, "Fn::Or": any}[fn](_holds(arg, params) for arg in args)


def _resolved(node, params: dict):
    """``node`` with its conditions and parameters resolved; every other function is kept."""
    if isinstance(node, list):
        found = [_resolved(item, params) for item in node]
        return [item for item in found if item is not _NO_VALUE]
    if not isinstance(node, dict):
        return node
    if set(node) == {"Fn::If"}:
        condition, when_true, when_false = node["Fn::If"]
        holds = _holds(_TEMPLATE["Conditions"][condition], params)
        return _resolved(when_true if holds else when_false, params)
    if node == {"Ref": "AWS::NoValue"}:
        return _NO_VALUE
    if set(node) == {"Ref"} and node["Ref"] in _TEMPLATE["Parameters"]:
        return params.get(node["Ref"], _TEMPLATE["Parameters"][node["Ref"]].get("Default"))
    found = {key: _resolved(value, params) for key, value in node.items()}
    return {key: value for key, value in found.items() if value is not _NO_VALUE}


def _connector(name: str, params: dict) -> dict:
    return _resolved(_TEMPLATE["Resources"][name], params)["Properties"]["ConnectorConfiguration"]


def _converter_keys(config: dict) -> dict:
    return {key: value for key, value in config.items()
            if key == "converters" or key.startswith("dsqltext.")}


def test_the_parameters_are_empty_by_default() -> None:
    converter, columns = (_TEMPLATE["Parameters"][name] for name in _BOTH)
    assert converter["Default"] == "" and columns["Default"] == ""
    assert converter["AllowedValues"] == ["", "mysql57", "mysql80", "postgres"]
    assert columns["MaxLength"] == CDC_PARAMETER_BYTE_LIMIT


@pytest.mark.parametrize("name", [_MYSQL, _POSTGRES])
def test_a_source_connector_has_no_converter_key_while_the_parameter_is_empty(name) -> None:
    # A stack deployed before the parameters existed: the defaults. SourceTextColumns alone
    # turns nothing on.
    for params in ({}, {CDC_SOURCE_TEXT_COLUMNS_PARAM: _LIST}):
        assert _converter_keys(_connector(name, params)) == {}


@pytest.mark.parametrize("name, converter, added", [
    (_MYSQL, "mysql57", {"dsqltext.type": "dev.dsqlmigrator.source.MySqlValueConverter",
                         "dsqltext.server.version": "5.7"}),
    (_MYSQL, "mysql80", {"dsqltext.type": "dev.dsqlmigrator.source.MySqlValueConverter",
                         "dsqltext.server.version": "8.0"}),
    (_POSTGRES, "postgres", {"dsqltext.type": "dev.dsqlmigrator.source.PostgresValueConverter",
                             "dsqltext.text.columns": _LIST}),
])
def test_the_converter_adds_its_keys_and_changes_no_other(name, converter, added) -> None:
    config = _connector(name, {
        CDC_SOURCE_VALUE_CONVERTER_PARAM: converter, CDC_SOURCE_TEXT_COLUMNS_PARAM: _LIST})
    assert _converter_keys(config) == {"converters": "dsqltext", **added}
    others = {key: value for key, value in config.items() if key not in _converter_keys(config)}
    before = _connector(name, {})
    if name == _POSTGRES:
        # An array sent as text needs its own text also when it is read again.
        assert others.pop("driver.binaryTransfer") == "false"
        assert others.pop("reselector.type") == "dev.dsqlmigrator.source.ReselectTextColumns"
        assert before.pop("reselector.type").startswith("io.debezium.")
    assert others == before


def test_only_the_source_connectors_use_the_parameters() -> None:
    users = [name for name, resource in _TEMPLATE["Resources"].items()
             if any(f"'{word}'" in str(resource) for word in (*_BOTH, "UseSourceValueConverter"))]
    assert users == [_MYSQL, _POSTGRES]


# ---------------------------------------------------------------------------
# 2. The plugin version
# ---------------------------------------------------------------------------


@pytest.fixture
def _bundled_v63(monkeypatch):
    """This tool as it bundled v63 (v64: tests/test_postgres_plugin_driver.py)."""
    bumps = cdc.SINK_PLUGIN_BUMPS
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v63")
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", bumps[: bumps.index(("v63", None)) + 1])


def test_the_v63_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v63 (", 1)[1].split("\n# v64 (", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("SourceValueConverter", "needs Delete + Deploy CDC infrastructure"):
        assert fact in note, fact
    assert ("v63", None) in cdc.SINK_PLUGIN_BUMPS


@pytest.mark.parametrize("deployed, tier", [
    ("v63", "v63"), ("v64", "v63"), ("v100", "v63"), ("v62", "v62"), ("v61", ""), ("v7", ""),
    (None, ""), ("", ""), ("latest", ""), ("63", ""),
])
def test_the_tier_of_a_plugin_version(deployed, tier) -> None:
    assert plugin_value_tier(deployed) == tier
    assert plugin_writes_source_text(deployed) is (tier == "v63")
    assert plugin_writes_as_bundled(deployed) is (tier == "v63")


@pytest.mark.parametrize("source_type, cases", [
    (SourceType.MYSQL, ("a JSON column that SQL built",)),
    (SourceType.POSTGRES, ("a bit varying column stored as text",
                           "a numeric column without a precision stored as text",
                           "an array or a money column stored as text",
                           "a column of a domain over bit(1), char(n), inet or hstore stored as "
                           "text", "an interval column changed to time")),
])
def test_a_v62_stack_is_told_what_a_redeploy_changes(
    monkeypatch, _bundled_v63, source_type, cases
) -> None:
    (hit,) = _advisories(monkeypatch, "v62", source_type)
    assert hit["tone"] == "warning"
    assert hit["header"] == "This CDC infrastructure runs older CDC plugins"
    body = hit["body"]
    assert "deployed with CDC plugins v62" in body and "registers v63" in body
    for case in (*cases, "a key column changed to a type that keeps less of its value"):
        assert case in body, case
    # What v62 already writes as Full Load does.
    for older in ("ENUM", "an hstore", "ASCII", "held as jsonb", "FLOAT"):
        assert older not in body, older
    assert _advisories(monkeypatch, "v63", source_type) == []


# ---------------------------------------------------------------------------
# 3. The parameter values
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version, converter", [
    ("5.7.12-log", "mysql57"), ("5.7.44", "mysql57"), ("5.6.51", "mysql57"),
    ("8.0.46", "mysql80"), ("8.0.mysql_aurora.3.10.0", "mysql80"), ("8.4.7", "mysql80"),
    ("9.1.0", "mysql80"), ("10.0", "mysql80"),
    (None, None), ("", None), ("unknown", None), ("8", None),
])
def test_the_converter_of_a_mysql_version(version, converter) -> None:
    assert mysql_value_converter(version) == converter


def _params(converter: str = "mysql80", columns: str = ""):  # noqa: ANN202
    return with_source_text(_start_params(), converter, columns)


def test_the_values_replace_earlier_ones_and_leave_the_others() -> None:
    twice = with_source_text(_params("mysql57", "a"), "postgres", _LIST)
    assert twice.filled == [
        *_start_params().filled,
        (CDC_SOURCE_VALUE_CONVERTER_PARAM, "postgres"), (CDC_SOURCE_TEXT_COLUMNS_PARAM, _LIST),
    ]


def test_older_plugins_get_neither_parameter() -> None:
    params = _params("postgres", _LIST)
    assert choose_source_text(params, "v63") is params
    for deployed in ("v62", None, "", "latest"):
        assert choose_source_text(params, deployed) == _start_params(), deployed


# ---------------------------------------------------------------------------
# 4. Start CDC on each kind of stack
# ---------------------------------------------------------------------------


def _start(plugin, *, state: str, converter: str, columns: str = "", external: bool = False,
           live=()):  # noqa: ANN001, ANN202
    """The stack updates and the log of one Start on a stack in ``state``."""
    current = {
        **{key: value for key, value in _start_params().filled},
        "DeploySink": "false" if state == "never started" else "true",
        "MskBootstrapServers": "b-1:9098" if state.startswith("running") else "",
        **dict(live),
    }
    if plugin is not None:
        current["PluginVersion"] = plugin
    if state == "running, other tables":
        current["TableIncludeList"] = "cdc_demo.other"
    states = ["RUNNING"] if state.startswith("running") else ["CREATING", "RUNNING"]
    deployer = _FakeDeployer(
        connector_states={SRC: list(states), SINK: list(states)}, discovery_params=current)
    log: list = []
    run_cdc_start(
        _FakeHandle(), stack_name=STACK, params=_params(converter, columns), deployer=deployer,
        on_log=lambda _ts, message: log.append(message), sleep=lambda _s: None,
        template_body="BUNDLED", connector_timeout_seconds=5.0, poll_interval_seconds=0.0,
        watermark=None if external else _watermark(),
        **({"seed_mode": "external", "seed_fn": lambda **_k: "true"} if external else {}),
    )
    return [dict(update) for update in deployer.updates], log


_ENGINES = [("mysql57", "", False), ("mysql80", "", True), ("postgres", _LIST, True)]


@pytest.mark.parametrize("converter, columns, external", _ENGINES)
@pytest.mark.parametrize("state", ["never started", "stopped", "running", "running, other tables"])
@pytest.mark.parametrize("plugin", [None, "v57", "v62"])
def test_an_older_stack_is_never_sent_the_converter(
    plugin, state, converter, columns, external
) -> None:
    updates, log = _start(
        plugin, state=state, converter=converter, columns=columns, external=external)
    assert bool(updates) is (state != "running")  # unchanged and running: left alone
    for update in updates:
        assert not set(_BOTH) & set(update)
    assert not any(CDC_SOURCE_VALUE_CONVERTER_PARAM in line for line in log)


@pytest.mark.parametrize("converter, columns, external", _ENGINES)
@pytest.mark.parametrize("state", ["never started", "stopped"])
def test_a_stack_of_this_version_is_started_with_the_converter(
    state, converter, columns, external
) -> None:
    updates, log = _start(
        "v63", state=state, converter=converter, columns=columns, external=external)
    assert updates
    for update in updates:
        assert [update[name] for name in _BOTH] == [converter, columns]
    (line,) = [line for line in log if CDC_SOURCE_VALUE_CONVERTER_PARAM in line]
    assert f"({CDC_SOURCE_VALUE_CONVERTER_PARAM}={converter})" in line


@pytest.mark.parametrize("converter, columns, external", _ENGINES)
def test_a_running_stack_is_updated_only_when_a_value_changed(converter, columns, external) -> None:
    same = dict(zip(_BOTH, (converter, columns)))
    updates, _log = _start("v63", state="running", converter=converter, columns=columns,
                           external=external, live=same)
    assert updates == []
    changed = _start("v63", state="running", converter=converter, columns=r"^(a\.b\.(c))$",
                     external=external, live=same)[0]
    assert [update[CDC_SOURCE_TEXT_COLUMNS_PARAM] for update in changed] == [r"^(a\.b\.(c))$"]


def test_start_refuses_a_list_that_cloudformation_would_refuse() -> None:
    largest = "x" * CDC_PARAMETER_BYTE_LIMIT
    assert source_text_size_refusal(_params("postgres", largest)) is None
    refusal = source_text_size_refusal(_params("postgres", largest + "x"))
    assert "4,097 bytes" in refusal and "4,096-byte limit" in refusal
    assert "Schema Conversion" in refusal and "Start over with fewer" in refusal
    with pytest.raises(CdcDeployError, match="4,096-byte limit"):
        _start("v63", state="stopped", converter="postgres", columns=largest + "x", external=True)
    # An older stack is not sent the list, so its size does not matter there.
    assert _start("v62", state="stopped", converter="postgres", columns=largest + "x",
                  external=True)[0]


# ---------------------------------------------------------------------------
# 5. The PostgreSQL columns sent as text
# ---------------------------------------------------------------------------


def _table(name: str, columns: dict, key=("id",)) -> TableDef:  # noqa: ANN001
    """``columns``: ``{name: source type, or a ColumnDef's fields}``; ``id bigint`` is added."""
    fields = {"id": "bigint", **columns}
    return TableDef(name=name, primary_key=list(key), columns=[
        ColumnDef(name=column, **({"mysql_type": of} if isinstance(of, str) else of))
        for column, of in fields.items()
    ])


def _matches(value: str, name: str) -> bool:
    """As the converter matches it: the whole ``schema.table.column``. ``\\x{h}`` is Java's."""
    python = re.sub(r"\\x\{([0-9a-f]+)\}", lambda m: re.escape(chr(int(m[1], 16))), value)
    return re.fullmatch(python, name) is not None


def test_the_list_groups_the_columns_of_a_table_and_is_sorted() -> None:
    tables = [
        _table("public.b", {"n": "numeric"}),
        _table("public.a", {"v": "bit varying(8)", "n": "numeric", "bits": "bit varying",
                            "one": "bit varying(1)"}),
    ]
    targets = {"public.a": {"n": "text", "v": "varchar"}, "public.b": {"n": "character varying"}}
    value, left_out = source_text_columns(tables, targets)
    assert value == r"^(public\.a\.(bits|n|one|v)|public\.b\.(n))$"
    assert left_out == []
    # The same whatever order the tables and columns come in: a running stack is not updated.
    assert source_text_columns(tables[::-1], targets)[0] == value


@pytest.mark.parametrize("source, target, listed", [
    # Schema Conversion makes text of a bit varying; a numeric stays a number unless changed.
    ("bit varying", None, True), ("bit varying(8)", None, True), ("numeric", None, False),
    # As the applied DDL and as information_schema spell the type.
    ("numeric", "text", True), ("numeric", "varchar", True), ("numeric", "character varying", True),
    ("numeric", "char", True), ("numeric", "bpchar", True), ("numeric", "character", True),
    # Another type: the connector sends the value as before.
    ("numeric", "numeric", False), ("numeric", "decimal", False),
    ("numeric", "double precision", False), ("bit varying(8)", "integer", False),
    # A precision fixes the scale, so the value has one text already.
    ("numeric(10,2)", "text", False), ("bit(8)", "text", False), ("bit(1)", "text", False),
    ("text", "text", False),
    # An array of any type is jsonb unless changed.
    ("numeric[]", "text", True), ("integer[]", "varchar", True), ("bytea[]", "char", True),
    ("app.mood[]", "text", True), ("integer[]", None, False), ("text[]", "jsonb", False),
    # The sink itself writes an hstore's own text.
    ("hstore", "text", False), ("interval", "time", False), ("time with time zone", "text", False),
])
def test_a_column_is_listed_for_its_types_on_both_sides(source, target, listed) -> None:
    types = {"public.t": {"v": target}} if target else {}
    value, _left_out = source_text_columns([_table("public.t", {"v": source})], types)
    assert value == (r"^(public\.t\.(v))$" if listed else "")


def test_a_domain_counts_by_its_base_type_and_a_generated_column_not_at_all() -> None:
    table = _table("public.t", {
        "d": {"mysql_type": "public.amount", "type_kind": "domain", "base_type": "numeric"},
        "g": {"mysql_type": "numeric", "generated": True},
        "e": {"mysql_type": "public.mood", "type_kind": "enum"},
        "a": {"mysql_type": "public.scores", "type_kind": "domain", "base_type": "integer[]"},
        "h": {"mysql_type": "public.tags", "type_kind": "domain", "base_type": "ext.hstore"},
    })
    assert source_text_candidates([table, _table("public.u", {})]) == {
        "public.t": ["d", "a", "h"]}
    held = {"public.t": dict.fromkeys("dgeah", "text")}
    assert source_text_columns([table], held)[0] == r"^(public\.t\.(a|d|h))$"
    assert source_text_columns([table], {"public.t": dict.fromkeys("ah", "jsonb")})[0] == ""


def test_money_is_listed_only_when_the_source_prints_it_in_the_form_the_connector_makes() -> None:
    price = {"mysql_type": "public.price", "type_kind": "domain", "base_type": "money"}
    held = {"public.t": {"m": "text", "p": "varchar"}}

    def table(text):  # noqa: ANN001, ANN202
        return _table("public.t", {
            "m": {"mysql_type": "money", "money_text": text}, "p": {**price, "money_text": text}})

    dollars = table("-$1,234.50")
    assert source_text_columns([dollars], held)[0] == r"^(public\.t\.(m|p))$"
    assert source_text_columns([dollars], {"public.t": {"m": "numeric"}})[0] == ""
    for text in (None, "-£1,234.50", "-1.234,50 €"):
        assert source_text_candidates([table(text)]) == {}, text


@pytest.mark.parametrize("schema, table, column", [
    ("public", "Mixed.Case", "a.b"), ("app-1", "t$1", "c$"), ("public", "${env:HOME}", "${a:b}"),
    ("public", "say \"hi\"", "it's"), ("public", "a|b", "c)|(d"), ("public", "\\Qx\\E", "[a-z]"),
    ("caf\u00e9", "\uc8fc\ubb38", "\U0001f600"), ("public", "with space", "tab\there"),
])
def test_a_name_matches_itself_and_nothing_else(schema, table, column) -> None:
    value, _left_out = source_text_columns(
        [_table(f"{schema}.{table}", {column: "bit varying(8)"})], {})
    assert value.isascii()
    name = f"{schema}.{table}.{column}"
    assert _matches(value, name)
    for other in (name + "x", "x" + name, name.upper(), name.replace(".", "_", 1)):
        assert other == name or not _matches(value, other), other


def _wide(name: str, count: int, *, key: int = 0) -> TableDef:
    names = [f"flag_{index:03d}_{'x' * 40}" for index in range(count)]
    return _table(name, dict.fromkeys(names, "bit varying(8)"), key=names[:key] or ("id",))


def test_a_full_list_leaves_out_the_columns_of_whole_tables_but_no_key() -> None:
    first, keyed, last = _wide("public.a", 70), _wide("public.b", 70, key=1), _wide("public.c", 2)
    value, left_out = source_text_columns([last, keyed, first], {})
    assert len(value) <= CDC_PARAMETER_BYTE_LIMIT
    held = [c.name for c in keyed.columns[1:]]
    for listed in (*[f"public.a.{c.name}" for c in first.columns[1:]], f"public.b.{held[0]}",
                   *[f"public.c.{c.name}" for c in last.columns[1:]]):
        assert _matches(value, listed), listed
    assert left_out == [f"public.b.{name}" for name in held[1:]]
    assert not any(_matches(value, name) for name in left_out)
    params = with_source_text(_start_params(), "postgres", value)
    assert source_text_size_refusal(params) is None


def test_a_column_whose_rows_are_set_aside_comes_before_every_other_non_key_column() -> None:
    """CDC sets a row aside when such a column is not listed, and any other value is only
    written in another form."""
    tables = [
        _table(f"public.t{i:02}", {
            **{f"rate_{'x' * 40}_{j:02}": "numeric" for j in range(12)}, "zz": "bit varying",
            "zz_domain": {"mysql_type": "public.flags", "type_kind": "domain",
                          "base_type": "bit varying"},
            "zz_long": "bit varying(65536)", "zz_array": "bytea[]", "zz_num": "numeric[]",
            # NULL when it is not listed, which the column refuses, or the source connector.
            "zz_days": {"mysql_type": "interval[]", "nullable": False},
            "zz_bits": {"mysql_type": "public.flag_list", "type_kind": "domain",
                        "base_type": "bit(3)[]", "domain_not_null": True},
            "short": "bit varying(65535)", "plain": "integer[]", "days": "interval[]"})
        for i in range(24)
    ]
    held = {t.name: {c.name: "text" for c in t.columns} for t in tables}
    value, left_out = source_text_columns(tables, held)
    assert len(value) <= CDC_PARAMETER_BYTE_LIMIT
    for table in tables:
        for column in ("zz", "zz_domain", "zz_long", "zz_array", "zz_num", "zz_days", "zz_bits"):
            assert _matches(value, f"{table.name}.{column}")
    # The rest of the room goes to whole tables, in the order of their names.
    assert _matches(value, "public.t00.short") and "public.t23.short" in left_out
    assert len(left_out) % 15 == 0 and not any(".zz" in name for name in left_out)


def test_the_note_tells_the_columns_whose_rows_are_lost_from_the_others() -> None:
    table = _table("public.t", {
        "days": {"mysql_type": "interval[]", "nullable": False}, "later": "interval[]",
        "blobs": "bytea[]", "tags": "text[]"})
    note = _cdc_ui._source_text_left_out_note(
        [table], [f"public.t.{c.name}" for c in table.columns[1:]])
    lost, other = note.split("To avoid that")
    assert "or it stops the source connector, and with it CDC for every table: " \
        "public.t.days, public.t.blobs." in lost
    assert "or as NULL, and Validation reports the difference: public.t.later, public.t.tags." in other


def test_the_list_is_filled_up_to_the_last_byte() -> None:
    def fits(length: int) -> bool:
        table = _table("public.t", {"c" * length: "bit varying(8)"})
        value, left_out = source_text_columns([table], {})
        assert (len(value) == length + len(r"^(public\.t\.())$")) is not bool(left_out)
        return not left_out

    room = CDC_PARAMETER_BYTE_LIMIT - len(r"^(public\.t\.())$")
    assert fits(room) and not fits(room + 1)


def test_the_key_columns_stay_when_they_alone_are_too_many() -> None:
    table = _wide("public.t", 92, key=82)
    value, left_out = source_text_columns([table], {})
    assert len(value) > CDC_PARAMETER_BYTE_LIMIT and len(left_out) == 10
    assert source_text_size_refusal(with_source_text(_start_params(), "postgres", value))


def test_a_key_that_schema_conversion_chose_is_a_key_here() -> None:
    table = _wide("public.t", 90)
    column = table.columns[-1].name
    value, left_out = source_text_columns([table], {}, {"public.t": [column, "id"]})
    assert value == rf"^(public\.t\.({column}))$"
    assert column not in " ".join(left_out) and len(left_out) == 89


# ---------------------------------------------------------------------------
# 6. Start CDC's worker and the parameter preview
# ---------------------------------------------------------------------------

_ORDERS = _table("public.orders", {"flags": "bit varying(8)", "rate": "numeric"})
_V63, _V62 = {"PluginVersion": "v63"}, {"PluginVersion": "v62"}


def _session(source_type: SourceType, version=None) -> SimpleNamespace:  # noqa: ANN001
    return SimpleNamespace(
        source_config=SimpleNamespace(source_type=source_type), source_password=None,
        source_server_version=version, target_config=None, aws_profile=None)


def _applied(rate: str) -> dict:
    return {"public.orders": SimpleNamespace(target_ddl=(
        f"CREATE TABLE public.orders (id bigint PRIMARY KEY, flags text, rate {rate})"))}


@pytest.fixture
def worker(monkeypatch):
    """``_live_source_text`` for one captured table: ``run(...)`` returns the two values it
    sends, ``events`` holds the activity log's details."""
    events: list = []
    monkeypatch.setattr(
        _cdc_ui, "_log_cdc_event", lambda action, **kw: events.append((action, kw["detail"])))

    def run(  # noqa: ANN202
        *, live=None, applied=None, tables=(_ORDERS,), stack=_V63, uncaptured=None  # noqa: ANN001
    ):
        state = DataMigrationState()
        if applied:
            state.set_applied_conversions(applied, preserve_foreign_keys=True)
        params = _cdc_ui._live_source_text(
            state, _session(SourceType.POSTGRES), list(tables), _start_params(), stack, "job-1",
            live, uncaptured)
        run.state = state
        return [dict(params.filled).get(name) for name in _BOTH]

    return SimpleNamespace(run=run, events=events)


def test_the_types_on_aurora_dsql_win_over_the_applied_ddl(worker) -> None:
    both = r"^(public\.orders\.(flags|rate))$"
    # Changed on Aurora DSQL since the DDL was applied, in either direction.
    live = {"public.orders": {"flags": "text", "rate": "text"}}
    assert worker.run(live=live, applied=_applied("numeric")) == ["postgres", both]
    live = {"public.orders": {"flags": "integer", "rate": "numeric"}}
    assert worker.run(live=live, applied=_applied("text")) == ["postgres", ""]
    # A table that Aurora DSQL does not have yet.
    assert worker.run(live={}, applied=_applied("text")) == ["postgres", both]
    assert worker.events == []


def test_the_target_is_asked_for_the_key_and_the_columns_sent_as_text(monkeypatch) -> None:
    asked: list = []
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _session: "connect")
    monkeypatch.setattr(
        "dsql_migrator.core.target_introspector.target_column_types",
        lambda columns, **how: asked.append((columns, how)) or {})
    state = DataMigrationState()
    monkeypatch.setattr(
        state, "cdc_message_key_columns", lambda: {"public.orders": ["rate", "id"]})
    tables = [_ORDERS, _table("public.plain", {"t": "text"})]
    _cdc_ui._live_decided_types(state, _session(SourceType.POSTGRES), tables)
    assert asked == [(
        {"public.orders": ["id", "rate", "flags", "rate"], "public.plain": ["id"]},
        {"connection_factory": "connect", "with_precision": True})]


def test_an_unreadable_conversion_leaves_it_to_the_default_one(monkeypatch) -> None:
    def _fail(_self):  # noqa: ANN001, ANN202
        raise RuntimeError("no conversion to read")

    monkeypatch.setattr(DataMigrationState, "applied_conversions", _fail)
    params, left_out = _cdc_ui._with_source_text(
        DataMigrationState(), _session(SourceType.POSTGRES), [_ORDERS], _start_params())
    assert dict(params.filled)[CDC_SOURCE_TEXT_COLUMNS_PARAM] == r"^(public\.orders\.(flags))$"
    assert left_out == []


def test_an_older_stack_is_sent_nothing(worker) -> None:
    for stack in (_V62, {}, None):
        assert worker.run(stack=stack) == [None, None]


def test_the_columns_that_do_not_fit_are_named_in_both_logs(worker) -> None:
    assert len(worker.run(tables=[_wide("public.t", 90)])[1]) == 0
    logged = " ".join(detail for _action, detail in worker.events)
    shown = " ".join(line for _at, line in worker.run.state.get_cdc_deploy_log())
    for text in (logged, shown):
        assert "Validation reports the difference" in text
        assert text.count("public.t.flag_") == 90
        assert "dead-letter" not in text


def test_a_left_out_column_whose_rows_are_set_aside_is_named_with_the_way_out(worker) -> None:
    names = [f"bits_{index:03d}_{'x' * 40}" for index in range(90)]
    table = _table("public.t", {**dict.fromkeys(names, "bit varying"), "rate": "bit varying(8)"})
    assert worker.run(tables=[table]) == ["postgres", r"^(public\.t\.(rate))$"]
    (_at, note), = worker.run.state.get_cdc_deploy_log()
    assert "Every insert and update with a value in one of these columns goes to the " in note
    assert "dead-letter queue" in note and note.count("public.t.bits_") == 90
    # The exclusions are locked while the infrastructure exists, also after Stop CDC.
    assert "delete the CDC infrastructure, exclude these columns in Exclude tables & columns" in note
    assert "another form" not in note  # nothing else was left out


def test_an_excluded_column_takes_no_room_in_the_list(worker) -> None:
    first, last = _wide("public.a", 60), _wide("public.z", 40)
    names = {t.name: [c.name for c in t.columns[1:]] for t in (first, last)}

    def listed(uncaptured):  # noqa: ANN001, ANN202
        worker.events.clear()
        value = worker.run(tables=[first, last], uncaptured=uncaptured)[1]
        return [sum(_matches(value, f"{t}.{c}") for c in names[t]) for t in names]

    assert listed(None) == [60, 0] and worker.events
    assert listed({"public.a": frozenset(names["public.a"])}) == [0, 40] and not worker.events
    assert listed({"public.z": frozenset(names["public.z"])}) == [60, 0] and not worker.events


def test_an_excluded_key_column_stays_in_the_list(worker) -> None:
    table = _wide("public.t", 2, key=1)
    key, other = (c.name for c in table.columns if c.name.startswith("flag_"))
    value = worker.run(tables=[table], uncaptured={"public.t": frozenset({key, other})})[1]
    assert _matches(value, f"public.t.{key}") and not _matches(value, f"public.t.{other}")


def test_the_preview_and_start_leave_out_the_excluded_columns(monkeypatch) -> None:
    seen: list = []
    monkeypatch.setattr(
        _cdc_ui, "_with_source_text",
        lambda _state, _session, _tables, params, **kw: seen.append(kw) or (params, []))
    _cdc_ui._cdc_start_connector_params(
        DataMigrationState(), _session(SourceType.POSTGRES), [_ORDERS], watermark=None, seed=None,
        start_facts=None, exclude_list=None, uncaptured={"public.orders": frozenset({"flags"})})
    assert seen == [{"uncaptured": {"public.orders": frozenset({"flags"})}}]
    source = Path(_cdc_ui.__file__).read_text(encoding="utf-8")
    both = "exclude_list=exclude_list,\n        uncaptured=cdc_uncaptured_columns(_capture),\n"
    assert source.count(both) == 2
    assert "_live_types, cdc_uncaptured_columns(_capture),\n" in source


@pytest.mark.parametrize("old_type, plugin, is_pg, named", [
    ("bit varying", "v63", True, True), ("numeric", None, True, True),
    ("domain", "v63", True, True), ("numeric(12,2)", "v63", True, False),
    ("text", "v63", True, False), ("bit varying", "v62", True, False),
    ("integer[]", "v63", True, True), ("money", "v63", True, False),
    ("bit varying", "v63", False, False),
])
def test_a_renamed_column_sent_as_text_needs_a_new_start(old_type, plugin, is_pg, named) -> None:
    """The running source connector still has the old name in its list."""
    from dsql_migrator.core.cdc_schema_evolve import AddColumnPlan, RenameColumnStep
    from dsql_migrator.ui.data_migration import MigrationType
    from dsql_migrator.ui.data_migration import _cdc_drift_fix as fix

    spec = ({"mysql_type": "public.flags", "type_kind": "domain", "base_type": "bit varying"}
            if old_type == "domain" else old_type)
    plan = AddColumnPlan(table="public.orders", steps=(RenameColumnStep(
        column="bits", old="flags", source_type=spec if isinstance(spec, str) else "public.flags",
        ddl="ALTER", evidence="inventory"),))
    inputs = fix._FixInputs(
        baseline=_table("public.orders", {"flags": spec}) if old_type == "domain" else None,
        sink_plugin=plugin)
    found = fix._fix_named_at_start(plan, inputs, is_pg=is_pg)
    assert found == (["bits"] if named else [])
    # After Step 1 is run again, the inventory has the new name.
    again = inputs._replace(baseline=_table("public.orders", {"bits": spec}))
    assert fix._fix_named_at_start(plan, again, is_pg=is_pg) == found
    text = fix._fix_runbook(
        plan, migration_type=MigrationType.CDC_ONLY, named_at_start=found)
    assert ("holds bits as text, also choose Stop CDC, then Start CDC after Step 1" in text) is named


def test_too_many_key_columns_stop_the_start_with_the_reason_on_the_card(worker) -> None:
    with pytest.raises(RuntimeError, match="Too many key columns to send as text"):
        worker.run(tables=[_wide("public.t", 82, key=82)])


@pytest.mark.parametrize("known, read, sent", [
    ("5.7.44-log", None, "mysql57"), ("8.0.46", None, "mysql80"),
    (None, "5.7.44", "mysql57"), (None, "8.4.7", "mysql80"),
])
def test_the_mysql_version_is_the_sessions_else_read_from_the_source(
    monkeypatch, known, read, sent
) -> None:
    reads: list = []
    monkeypatch.setattr(
        _cdc_status, "read_source_version_once", lambda _session: reads.append(1) or read)
    state, session = DataMigrationState(), _session(SourceType.MYSQL, known)
    params, _left_out = _cdc_ui._with_source_text(state, session, [_ORDERS], _start_params())
    params = _cdc_ui._live_source_text(state, session, [_ORDERS], params, _V63, "job-1", {})
    assert [dict(params.filled)[name] for name in _BOTH] == [sent, ""]
    assert bool(reads) is (known is None)


def test_an_unknown_mysql_version_is_never_guessed(monkeypatch) -> None:
    monkeypatch.setattr(_cdc_status, "read_source_version_once", lambda _session: None)
    session = _session(SourceType.MYSQL)

    def run(stack: dict):  # noqa: ANN202
        return _cdc_ui._live_source_text(
            DataMigrationState(), session, [_ORDERS], _start_params(), stack, "job-1", {})

    with pytest.raises(RuntimeError, match="MySQL version of the source could not be read"):
        run(_V63)
    # Started before: the update keeps the value the stack has. An older stack needs none.
    for stack in ({**_V63, CDC_SOURCE_VALUE_CONVERTER_PARAM: "mysql57"}, _V62):
        assert run(stack) == _start_params()


def test_the_version_read_closes_its_engine_and_never_raises(monkeypatch) -> None:
    closed: list = []

    class _Engine:
        def __init__(self, answer) -> None:  # noqa: ANN001
            self.answer = answer

        def connect(self):  # noqa: ANN202
            return self

        def __enter__(self):  # noqa: ANN204
            return self

        def __exit__(self, *_exc) -> None:  # noqa: ANN002
            pass

        def execute(self, statement):  # noqa: ANN001, ANN202
            assert str(statement) == "SELECT VERSION()"
            if isinstance(self.answer, Exception):
                raise self.answer
            return SimpleNamespace(scalar=lambda: self.answer)

        def dispose(self) -> None:
            closed.append(self.answer)

    session = _session(SourceType.MYSQL)
    assert _cdc_status.read_source_version_once(session) is None  # no password: no connection
    session.source_password = "pw"
    for answer, expected in (("8.0.46", "8.0.46"), (RuntimeError("gone"), None)):
        monkeypatch.setattr(
            _cdc_status, "make_source_engine_factory",
            lambda _password, answer=answer, **_kw: lambda _config: _Engine(answer))
        assert _cdc_status.read_source_version_once(session) == expected
    assert len(closed) == 2


def _start_job(monkeypatch, read, **stack: str) -> dict:  # noqa: ANN001
    """The Start CDC click's job on a PostgreSQL stack. ``read``: the target's column types."""
    from tests.test_ui_data_migration import _run_start_cdc_capture

    from dsql_migrator.core.models import Watermark

    monkeypatch.setattr("dsql_migrator.core.target_introspector.target_column_types", read)
    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _session: object())
    monkeypatch.setattr(_cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_pg_objects_gate_block", lambda *_a, **_k: None)
    return _run_start_cdc_capture(
        monkeypatch, source_type=SourceType.POSTGRES, catch=True,
        job_watermark=Watermark(
            wal_lsn="0/16B3748", slot_name="s",
            snapshot_timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc)),
        inventory=SourceInventory(tables=[_ORDERS]), selected=["public.orders"],
        describe_params={"DeploySink": "false", "MskBootstrapServers": "",
                         "EngineType": "postgres", **stack})


def test_the_start_job_sends_what_the_worker_read(monkeypatch) -> None:
    run = _start_job(
        monkeypatch, lambda *_a, **_k: {"public.orders": {"flags": "text", "rate": "text"}},
        PluginVersion="v63")
    assert run["error"] is None and run["submitted"], run["notices"]
    sent = dict(run["kwargs"]["params"].filled)
    assert [sent[name] for name in _BOTH] == [
        "postgres", r"^(public\.orders\.(flags|rate))$"]


@pytest.mark.parametrize("stack", [
    {}, {CDC_SOURCE_VALUE_CONVERTER_PARAM: "postgres",
         CDC_SOURCE_TEXT_COLUMNS_PARAM: r"^(public\.orders\.(flags|rate))$"},
])
def test_a_start_that_cannot_read_the_types_changes_nothing(monkeypatch, stack) -> None:
    """A list made without them can lack a key column, and CDC then does not find the rows that
    Full Load wrote. The list of an earlier Start can be out of date in the same way."""
    def _fail(*_a, **_k):  # noqa: ANN002, ANN003, ANN202
        raise RuntimeError("could not connect to private-host")

    run = _start_job(monkeypatch, _fail, PluginVersion="v63", **stack)
    assert run["kwargs"] == {}, "nothing was sent"
    error = str(run["error"])
    assert "The column types on Aurora DSQL could not be read" in error
    assert "(RuntimeError)" in error and "Start CDC again" in error
    assert "private-host" not in error + str(run["details"])
    # Older plugins do not use the types.
    run = _start_job(monkeypatch, _fail, PluginVersion="v62", **stack)
    assert run["error"] is None and run["kwargs"], run["notices"]


@pytest.mark.parametrize("phase, plugin, shown", [
    ("absent", None, True),  # a deploy comes first, with this version's plugins
    ("infra", "v63", True), ("infra", "v62", False), ("infra", None, False),
])
def test_the_parameter_preview_has_what_start_would_send(
    monkeypatch, phase, plugin, shown
) -> None:
    from dsql_migrator.ui.data_migration import MigrationType
    from tests.test_cdc_restart_start_point import _CardUi
    from tests.test_rr_a6_cdc_params_preview import (
        _FullLoadJobs, _inventory, _rekeyed_state, _session as _mysql_session)

    files: list = []
    monkeypatch.setattr(
        _cdc_ui, "_render_cdc_params_file", lambda _ui, params: files.append(params))
    state, session = _rekeyed_state(), _mysql_session()
    session.source_server_version = "5.7.44"
    state.set_cdc_stack_phase(phase, status=None if phase == "absent" else "CREATE_COMPLETE")
    state.set_cdc_deployed_plugin_version(plugin)
    _cdc_ui._render_cdc_source_config_card(
        _CardUi(), state, _FullLoadJobs(), lambda: None, inventory=_inventory(),
        migration_type=MigrationType.FULL_LOAD_AND_CDC, session=session)
    (params,) = files
    values = [dict(params.filled).get(name) for name in _BOTH]
    assert values == (["mysql57", ""] if shown else [None, None])


# ---------------------------------------------------------------------------
# 7. The PostgreSQL end-to-end script
# ---------------------------------------------------------------------------


def test_the_end_to_end_script_sends_the_same_values(monkeypatch) -> None:
    """The script's start-cdc stage alone, with doubles: the module reads .env on import."""
    script = Path(__file__).resolve().parents[1] / "scripts" / "run_pg_cdc_e2e.py"
    text = script.read_text(encoding="utf-8")
    stage = text[text.index("def stage_start_cdc("):text.index("\ndef stage_cdc_check(")]
    monkeypatch.setattr(
        "dsql_migrator.core.target_introspector.target_column_types",
        lambda asked, *, connection_factory: {"public.orders": {"flags": "text", "rate": "text"}})
    sent: list = []
    monkeypatch.setattr(
        "dsql_migrator.core.cdc_deployer.run_cdc_start",
        lambda _handle, **kwargs: sent.append(dict(kwargs["params"].filled)))
    monkeypatch.setattr(
        "dsql_migrator.core.cdc_postgres.dispatch_cdc_stack_params",
        lambda *_a, **_k: _start_params())
    monkeypatch.setattr(
        "dsql_migrator.core.target_connection.DsqlConnector",
        lambda *_a, **_k: SimpleNamespace(connect=None))
    source = SimpleNamespace(message_key_columns={})
    scope = {
        "_build_pg_configs": lambda **_k: (source, None, [_ORDERS], None),
        "_run_cdc_job": lambda _name, work, **_k: work(None),
        "_args_excluded": lambda *_a: {}, "cfg": lambda _key, default="": default,
        "STACK_NAME": STACK, "TEMPLATE": str(script), "log": lambda _line: None,
        **{name: lambda: None for name in (
            "_require_creds", "_deployer", "_target_config", "_source_config", "_profile",
            "_password")},
    }
    exec(compile(stage, str(script), "exec"), scope)  # noqa: S102 - this repository's own file
    scope["stage_start_cdc"](SimpleNamespace(yes=True, connector_timeout=1))
    (values,) = sent
    assert [values[name] for name in _BOTH] == [
        "postgres", r"^(public\.orders\.(flags|rate))$"]
