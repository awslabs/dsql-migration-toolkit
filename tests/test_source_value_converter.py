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
from pathlib import Path

import pytest

from dsql_migrator.core import s3_provision
from dsql_migrator.core.cdc import (
    CDC_PARAMETER_BYTE_LIMIT,
    CDC_SOURCE_TEXT_COLUMNS_PARAM,
    CDC_SOURCE_VALUE_CONVERTER_PARAM,
    SINK_PLUGIN_BUMPS,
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
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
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
    assert others == _connector(name, {})


def test_only_the_source_connectors_use_the_parameters() -> None:
    users = [name for name, resource in _TEMPLATE["Resources"].items()
             if any(f"'{word}'" in str(resource) for word in (*_BOTH, "UseSourceValueConverter"))]
    assert users == [_MYSQL, _POSTGRES]


# ---------------------------------------------------------------------------
# 2. The plugin version
# ---------------------------------------------------------------------------


def test_the_v63_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v63 (", 1)[1].split("\nPLUGIN_VERSION", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("SourceValueConverter", "needs Delete + Deploy CDC infrastructure"):
        assert fact in note, fact
    assert s3_provision.PLUGIN_VERSION == "v63" and SINK_PLUGIN_BUMPS[-1] == ("v63", None)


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
                           "a column of a domain over bit(1), char(n) or inet stored as text")),
])
def test_a_v62_stack_is_told_what_a_redeploy_changes(monkeypatch, source_type, cases) -> None:
    (hit,) = _advisories(monkeypatch, "v62", source_type)
    assert hit["tone"] == "warning"
    assert hit["header"] == "This CDC infrastructure runs older CDC plugins"
    body = hit["body"]
    assert "deployed with CDC plugins v62" in body and "registers v63" in body
    for case in (*cases, "a key column changed to a type that keeps less of its value"):
        assert case in body, case
    # What v62 already writes as Full Load does.
    for older in ("ENUM", "hstore", "ASCII", "held as jsonb", "FLOAT"):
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
    assert "Schema Conversion" in refusal and "Select fewer" in refusal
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
    ("text", "text", False), ("numeric[]", "text", False),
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
    })
    assert source_text_candidates([table, _table("public.u", {})]) == {"public.t": ["d"]}
    held = {"public.t": {"d": "text", "g": "text", "e": "text"}}
    assert source_text_columns([table], held)[0] == r"^(public\.t\.(d))$"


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
