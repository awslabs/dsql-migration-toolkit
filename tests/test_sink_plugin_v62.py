# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Sink plugin v62: CDC writes a value the way Full Load does, and a driver failure costs one row.

v63 moved past it (tests/test_source_value_converter.py), so what a tool that bundles v62 says is
checked with the bundled version set back (``_bundled_v62``).

The Java tests cover what the sink writes. Here:

- the bump, its history note, and what a stack on an older plugin is told;
- the column check, which names a column that CDC still stores in another form than Full Load
  because of its type on Aurora DSQL, or that only an older plugin does.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteReport,
    PrerequisiteStatus,
    SchemaDriftSummary,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.prerequisites_postgres import (
    UNCARRYABLE_COLUMN_ARRIVES_NULL as LOST,
    UNCARRYABLE_COLUMN_ARRIVES_WRONG as WRONG,
    UNCARRYABLE_CONNECTOR_STOPS as STOPS,
    UNCARRYABLE_ROW_DEAD_LETTERS as REFUSED,
    PostgresCdcFacts,
    UncarryableCdcColumn,
    altered_columns_of,
    check_columns_replicable,
    check_postgres_cdc_prerequisites,
    uncarryable_columns_of,
)
from dsql_migrator.ui.data_migration import DataMigrationState
from dsql_migrator.ui.data_migration import _cdc_monitoring as cm
from dsql_migrator.ui.data_migration._models import MigrationType, cdc_edited_type_columns
from tests.test_cdc_dlq import _AiBannerUi
from tests.test_sink_plugin_v60 import _advisories

_NOTHING_FOUND = PostgresCdcFacts(cdc_uncarryable_columns={})


# ---------------------------------------------------------------------------
# 1. The bump, and what a stack on an older plugin is told
# ---------------------------------------------------------------------------


@pytest.fixture
def _bundled_v62(monkeypatch):
    """This tool as it bundled v62: the constants its older-plugin notice is told from."""
    bumps = cdc.SINK_PLUGIN_BUMPS
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v62")
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", bumps[: bumps.index(("v62", None)) + 1])
    monkeypatch.setattr(cdc, "BUNDLED_WRITES_MIN_PLUGIN_VERSION", "v62")


def test_the_v62_history_note() -> None:
    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v62 (", 1)[1].split("\n# v63 (", 1)[0]
    note = " ".join(line.lstrip("# ") for line in note.splitlines())
    for fact in ("Connection.isValid", "not valid bytea input", "an ENUM or SET label",
                 "in a NO_BACKSLASH_ESCAPES session", "a JSON document has MySQL's spaces",
                 "A DECIMAL is left alone", "Still not MySQL's text: a BINARY or BIT value",
                 "shortest decimal", "hstore's own text", "has no padding",
                 "datatype.propagate.source.type", "the number its bits mean",
                 "A v61 sink ignores the source types", "altered_columns_of",
                 "needs Delete + Deploy CDC infrastructure", "restarts the stream"):
        assert fact in note, fact


def test_an_older_plugin_does_not_write_as_v62_does(_bundled_v62) -> None:
    assert cdc.SINK_PLUGIN_BUMPS[-1] == ("v62", None)
    assert cdc.BUNDLED_WRITES_MIN_PLUGIN_VERSION == "v62"
    for deployed in ("v58", "v61", None, "", "latest"):
        assert not cdc.plugin_writes_full_load_forms(deployed), deployed
        assert not cdc.plugin_writes_as_bundled(deployed), deployed
    assert cdc.plugin_writes_full_load_forms("v62") and cdc.plugin_writes_as_bundled("v62")
    assert cdc.plugin_writes_full_load_forms(s3_provision.PLUGIN_VERSION)
    assert cdc.dead_letter_changes_since("v61", "v62") is None


_BYTEA_STOP = "one value that is not valid there stops CDC for every table"


@pytest.mark.parametrize("deployed, bytea", [("v60", False), ("v61", True)])
def test_a_mysql_stack_is_told_when_the_redeploy_matters(
    monkeypatch, _bundled_v62, deployed, bytea
) -> None:
    (hit,) = _advisories(monkeypatch, deployed, SourceType.MYSQL)
    assert hit["tone"] == "warning"
    body = hit["body"]
    assert "registers v62" in body
    for case in ("an ENUM or SET label with a comma, a backslash or a line break",
                 "a JSON column (held as json or text, every document: the spaces are missing",
                 "held as jsonb, a number with a fraction below 0.001 or from 10,000,000 up",
                 "a FLOAT or DOUBLE column changed to numeric",
                 "a BIT(1) column changed to numeric, real or double precision"):
        assert case in body, case
    # An older sink than v61 sent the text of such a column as varchar, which Aurora DSQL refused.
    assert (_BYTEA_STOP in body) is bytea
    for other_engine in ("inet", "hstore", "char(n)", "array", "ASCII"):
        assert other_engine not in body


def test_a_postgresql_stack_is_told_its_own_cases(monkeypatch, _bundled_v62) -> None:
    (hit,) = _advisories(monkeypatch, "v61", SourceType.POSTGRES)
    assert hit["tone"] == "warning"
    for case in ("a column whose name has a character outside ASCII (every insert and update)",
                 "a bit(1) column, or an hstore or char(n) column stored as text",
                 "a real, double precision, bit or boolean column changed to a number type",
                 "an array inside an array", _BYTEA_STOP):
        assert case in hit["body"], case
    for other in ("ENUM", "JSON column", "whose type you changed in Schema Conversion"):
        assert other not in hit["body"]
    assert _advisories(monkeypatch, "v62", SourceType.POSTGRES) == []
    assert _advisories(monkeypatch, "v62", SourceType.MYSQL) == []


_FLOAT_KEYS = [
    ("float", SourceType.MYSQL), ("float(7,2)", SourceType.MYSQL), ("real", SourceType.POSTGRES),
]


def _float_key(declared: str, target: str = "TEXT") -> "tuple[SourceInventory, dict]":
    ddl = f"CREATE TABLE app.items (id INTEGER, v {target} PRIMARY KEY)"
    return SourceInventory(tables=[_table(declared, key=True)]), {
        "app.items": SimpleNamespace(target_ddl=ddl)}


@pytest.mark.parametrize("declared, source_type", _FLOAT_KEYS)
def test_a_v61_stack_is_told_that_it_deletes_by_no_single_precision_key(
    monkeypatch, declared, source_type
) -> None:
    # Such a sink binds the key as a real: "operator does not exist: text = real" (42883).
    (hit,) = _advisories(monkeypatch, "v61", source_type)
    name = "FLOAT" if source_type is SourceType.MYSQL else "real"
    assert f"a {name} key column changed to text (every delete)" in hit["body"]

    inventory, applied = _float_key(declared)
    entries = cdc_edited_type_columns(["app.items"], inventory=inventory, applied=applied)
    assert entries == [("app.items", "v", "text", cdc.SINGLE_FLOAT_KEY)]
    for older in ("v60", "v61", None):
        _header, body = cdc.edited_type_warning(entries, sink_plugin=older)
        assert '"app"."items" (key column "v", text)' in body
        assert "its source type is FLOAT or real. A sink plugin older than v62 cannot find a row" in body
        assert "every delete would go to the dead-letter queue" in body
    assert cdc.edited_type_warning(entries, sink_plugin="v62") is None


def test_v61_finds_a_row_by_every_other_number_held_as_text() -> None:
    for declared in ("double", "double precision", "int", "numeric(10,2)"):
        inventory, applied = _float_key(declared)
        entries = cdc_edited_type_columns(["app.items"], inventory=inventory, applied=applied)
        assert [kind for *_rest, kind in entries] == [True], declared
        assert cdc.edited_type_warning(entries, sink_plugin="v61") is None
    inventory, applied = _float_key("real", "REAL")
    assert cdc_edited_type_columns(["app.items"], inventory=inventory, applied=applied) == []


def test_the_runbook_of_a_refused_delete_names_the_single_precision_key() -> None:
    from dsql_migrator.ui.data_migration._cdc_drift_fix import _edited_type_runbook

    inventory, applied = _float_key("real")

    def text(plugin: str) -> str:
        state = DataMigrationState()
        state.set_cdc_deployed_plugin_version(plugin)
        state.applied_conversions = lambda: (applied, None)
        state.cdc_catalog_baseline = lambda: SimpleNamespace(inventory=inventory)
        return _edited_type_runbook(
            "app.items", state, tables={"app.items"}, is_pg=True, cdc_only=False)

    assert "older than v62 cannot delete by a FLOAT or real key changed to text, so" in text("v61")
    assert "Delete CDC infrastructure" not in text("v62")


_ADDED = "column added or renamed at the source"


def _missing_column_banner(*groups, plugin="v61", postgres=True, cdc_only=False) -> _AiBannerUi:
    """The banner over 42703 groups. `app.items` has columns named outside ASCII, `app.plain`
    has none, and the only one of `app.keyed` is its key."""
    def table(name: str, *columns: str, key: str = "id") -> TableDef:
        return TableDef(
            name=name, primary_key=[key],
            columns=[ColumnDef(name=column, mysql_type="text") for column in columns])

    inventory = SourceInventory(tables=[
        table("app.items", "id", "이름", "값"), table("app.plain", "id", "name"),
        table("app.keyed", "키", "name", key="키"),
    ])
    state = DataMigrationState()
    state.set_cdc_deployed_plugin_version(plugin)
    state.cdc_catalog_baseline = lambda: SimpleNamespace(inventory=inventory)
    engine = SourceType.POSTGRES if postgres else SourceType.MYSQL
    ui = _AiBannerUi()
    cm._render_cdc_schema_drift_banner(
        ui,
        SimpleNamespace(schema_drift=[
            SchemaDriftSummary(table=name, kind="add-column", count=2, codes=["42703"])
            for name in groups
        ]),
        session=SimpleNamespace(source_config=SimpleNamespace(source_type=engine)),
        migration_type=MigrationType.CDC_ONLY if cdc_only else MigrationType.FULL_LOAD_AND_CDC,
        migration_state=state,
        cdc_ai_opener=lambda *_args: None,
    )
    return ui


@pytest.mark.parametrize("cdc_only", [False, True])
def test_a_missing_column_that_an_older_plugin_misnames_is_no_source_change(cdc_only) -> None:
    ui = _missing_column_banner("app.items", cdc_only=cdc_only)
    text = " ".join(ui.texts)
    assert "Rows are being lost — the sink plugin cannot write a column name" in text
    assert "app.items: a column name the sink plugin cannot write (이름, 값) — sink plugin v61" in text
    assert "without any change on the source" in text
    assert "do not add a column on Aurora DSQL. Delete CDC infrastructure and deploy it" in text
    # An ALTER TABLE would add a column with the misread name.
    for wrong in (_ADDED, "ALTER TABLE", "Source schema change", "Drop & reload"):
        assert wrong not in text, wrong
    assert "Fix target schema…" not in ui.clicks and "Ask AI DBA" not in ui.clicks


@pytest.mark.parametrize("table, kwargs", [
    ("app.items", {"plugin": "v62"}), ("app.items", {"plugin": None}),
    ("app.items", {"postgres": False}), ("app.plain", {}), ("app.keyed", {}),
])
def test_any_other_missing_column_is_still_a_source_change(table, kwargs) -> None:
    ui = _missing_column_banner(table, **kwargs)
    text = " ".join(ui.texts)
    assert "Source schema change detected" in text and f"{table}: {_ADDED}" in text
    assert "ALTER TABLE" in text and "cannot write a column" not in text
    assert "Fix target schema…" in ui.clicks


def test_a_banner_with_both_gives_each_table_its_own_repair() -> None:
    ui = _missing_column_banner("app.items", "app.plain")
    text = " ".join(ui.texts)
    assert "Source schema change detected" in text and f"app.plain: {_ADDED}" in text
    assert "Apply the matching change to the target schema" in text
    assert "For app.items (a column name the sink plugin cannot write): do not add" in text
    assert "app.items: a column name the sink plugin cannot write (이름, 값)" in text


def test_the_stack_sends_the_source_types_the_sink_reads() -> None:
    root = Path(__file__).resolve().parents[1]
    template = (root / "deploy/cdc-stack/cdc-stack.yaml").read_text("utf-8")
    (line,) = [text for text in template.splitlines() if "datatype.propagate.source.type:" in text]
    for name in ("inet", "hstore", "bit", "bpchar"):
        assert name in line, name
    readme = (root / "connectors/dsql-sink/README.md").read_text("utf-8")
    assert "also of `hstore`, `bit` and `char(n)` columns" in " ".join(readme.split())


# ---------------------------------------------------------------------------
# 2. The columns CDC stores in another form than Full Load
# ---------------------------------------------------------------------------


def _table(declared: str, *, key: bool = False, **column) -> TableDef:
    return TableDef(
        name="app.items",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="v", mysql_type=declared, nullable=not key, **column),
        ],
        primary_key=["v"] if key else ["id"],
    )


def _ddl(target: str) -> str:
    return f'CREATE TABLE "app"."items" ("id" INTEGER NOT NULL, "v" {target})'


def _domain(base: str) -> dict:
    return {"type_kind": "domain", "base_type": base}


def _verdicts(table: TableDef, ddl: str) -> tuple:
    """What the plugins do to column ``v`` from v63 on, on v62, and on an older version."""
    out = []
    for tier in ("v63", "v62", ""):
        found = altered_columns_of(table, ddl, plugin_tier=tier)
        out.append(found[0].reason if found else None)
    return tuple(out)


# source type, type on Aurora DSQL, then the plugins from v63 on, v62, and an older version
_FORMS = [
    # Written as Full Load does since v62.
    ("hstore", "TEXT", None, None, WRONG),
    ("ext.hstore", "VARCHAR(50)", None, None, WRONG),
    ("hstore", "JSONB", None, None, None),
    ("bit(1)", "TEXT", None, None, WRONG),
    ("bit", "CHAR(3)", None, None, WRONG),
    ("bit(1)", "SMALLINT", None, None, None),
    ("bit(1)", "NUMERIC(3,0)", None, None, REFUSED),
    ("boolean", "DOUBLE PRECISION", None, None, REFUSED),
    ("boolean", "TEXT", None, None, None),
    ("character(5)", "TEXT", None, None, WRONG),
    ("character(5)", "VARCHAR(9)", None, None, WRONG),
    ("character(5)", "CHAR(5)", None, None, None),
    ("bit(8)", "INTEGER", None, None, WRONG),
    ("bit(8)", "TEXT", None, None, None),
    ("bit varying(8)", "BIGINT", None, None, WRONG),
    ("real", "NUMERIC(12,4)", None, None, WRONG),
    ("double precision", "NUMERIC", None, None, WRONG),
    ("double precision", "TEXT", None, None, None),
    # Written as Full Load does since v63.
    ("bit varying(8)", "TEXT", None, WRONG, WRONG),
    ("bit varying(1)", "TEXT", None, WRONG, WRONG),
    ("bit varying", "TEXT", None, REFUSED, REFUSED),
    ("bit varying(70000)", "TEXT", None, REFUSED, REFUSED),
    ("numeric", "TEXT", None, WRONG, WRONG),
    ("numeric(10,2)", "TEXT", None, None, None),
    ("numeric", "NUMERIC(20,4)", None, None, None),
    ("integer[]", "TEXT", None, WRONG, WRONG),
    ("text[]", "VARCHAR(100)", None, WRONG, WRONG),
    ("text[]", "JSONB", None, None, None),
    ("interval", "TIME", None, REFUSED, REFUSED),
    ("interval(3)", "INTERVAL", None, None, None),
    # Another value than Full Load's, or refused, on every version. Money: when it is not known
    # how the source prints it.
    ("money", "TEXT", WRONG, WRONG, WRONG),
    ("money", "NUMERIC(20,2)", None, None, None),
    ("time with time zone", "TEXT", WRONG, WRONG, WRONG),
    ("time(3) with time zone", "TIME", WRONG, WRONG, WRONG),
]


@pytest.mark.parametrize("source, target, v63, v62, older", _FORMS)
def test_each_source_and_target_type(source, target, v63, v62, older) -> None:
    assert _verdicts(_table(source), _ddl(target)) == (v63, v62, older)


@pytest.mark.parametrize("base, target, v63, v62", [
    # The event of a domain's value names the domain, not the type it is built on. Since v63 the
    # source sends that type too.
    ("hstore", "TEXT", None, WRONG),
    ("bit(1)", "TEXT", None, WRONG),
    ("character(5)", "TEXT", None, WRONG),
    ("inet", "TEXT", None, WRONG),
    # These need no source type.
    ("real", "NUMERIC(12,4)", None, None),
    ("bit(8)", "INTEGER", None, None),
    # Sent as text by the source, a domain or not.
    ("numeric", "TEXT", None, WRONG),
    ("bit varying(8)", "TEXT", None, WRONG),
    ("bit varying", "TEXT", None, REFUSED),
    ("integer[]", "TEXT", None, WRONG),
])
def test_a_domain_is_judged_by_its_base_type(base, target, v63, v62) -> None:
    table = _table("app.d1", **_domain(base))
    assert _verdicts(table, _ddl(target))[:2] == (v63, v62)


def test_money_that_the_source_prints_in_dollars_is_written_as_full_load_does() -> None:
    dollars = {"money_text": "-$1,234.50"}
    assert _verdicts(_table("money", **dollars), _ddl("TEXT")) == (None, WRONG, WRONG)
    price = _table("app.price", **_domain("money"), **dollars)
    assert _verdicts(price, _ddl("VARCHAR(30)")) == (None, WRONG, WRONG)


@pytest.mark.parametrize("printed, stops", [
    ("-£1,234.50", False), ("-R1,234.50", False), ("￥-1,234.50", False), ("₩-1,235", False),
    ("($1,234.50)", False), ("$-1,234.50", False),
    ("-1.234,50 €", True), ("€ -1.234,50", True), ("-R$ 1.234,50", True), ("-$ 1 234.50", True),
    ("-1\u202f234,50 kr", True), ("(HK$1,234.50)", True), ("฿ -1,234.50", True),
    ("₪ 1,234.50-", True), ("-₫1.235", True), ("-1,234.50", True),
])
def test_money_the_connector_cannot_read_stops_it_whatever_the_target_type(printed, stops) -> None:
    table = _table("money", money_text=printed)
    assert _verdicts(table, _ddl("TEXT")) == ((STOPS if stops else WRONG),) * 3
    assert _verdicts(table, _ddl("NUMERIC(23,4)")) == ((STOPS if stops else None),) * 3
    assert _verdicts(table, "") == ((STOPS if stops else None),) * 3


def test_such_money_holds_the_migration_also_when_it_is_excluded() -> None:
    table = _table("money", money_text="-1.234,50 €")
    for excluded in ((), ("v",)):
        result = check_columns_replicable(
            table, _NOTHING_FOUND, applied_ddl=_ddl("NUMERIC(23,4)"), excluded=excluded)
        assert (result.status, result.required) == (PrerequisiteStatus.FAIL, True)
        assert "The source prints `v` (money) in a form that Debezium cannot read" in result.detail
        assert "STOPS the PostgreSQL source connector" in result.detail
        assert "ALTER ROLE ... SET lc_monetary = 'C'" in result.remediation
        assert "run Evaluation again" in result.remediation
        assert "Exclude tables & columns" not in result.remediation
        assert "Do not accept it as it is" in result.remediation
    (found,) = uncarryable_columns_of(table)
    assert found.reason == STOPS


@pytest.mark.parametrize("printed, two_decimals", [
    ("-1.234,50 €", True), ("(HK$1,234.50)", True), ("-$ 1 234.50", True), ("₪ 1,234.50-", True),
    ("-₫1.235", False), ("د.ك. 1,234.500-", False),
])
def test_lc_monetary_c_is_the_way_out_only_with_two_decimals(printed, two_decimals) -> None:
    # PostgreSQL reads 1,235 of a currency without decimals as 12.35 after that statement.
    result = check_columns_replicable(
        _table("money", money_text=printed), _NOTHING_FOUND, applied_ddl=_ddl("NUMERIC(23,4)"))
    assert result.status is PrerequisiteStatus.FAIL
    assert ("lc_monetary" in result.remediation) is two_decimals
    assert ("run Evaluation again" in result.remediation) is two_decimals
    assert "remodel the column on the source" in result.remediation
    assert "migrate it with Full Load only" in result.remediation


def test_what_is_not_judged() -> None:
    nothing = (None, None, None)
    assert _verdicts(_table("integer"), _ddl("TEXT")) == nothing
    assert _verdicts(_table("app.money", type_kind="enum"), _ddl("TEXT")) == nothing
    # A plain inet has a warning of its own, and v60 writes it.
    assert _verdicts(_table("inet"), _ddl("TEXT")) == nothing
    # Never sent, so CDC writes nothing for it.
    assert _verdicts(_table("numeric", generated=True), _ddl("TEXT")) == nothing
    # An unedited column with no applied DDL is judged by the default conversion.
    assert _verdicts(_table("numeric"), "") == nothing
    assert _verdicts(_table("bit(1)"), "") == (None, None, WRONG)
    assert _verdicts(_table("bit varying(8)"), "") == (None, WRONG, WRONG)


def test_evaluation_names_only_what_this_version_changes() -> None:
    assert uncarryable_columns_of(_table("hstore")) == []
    assert uncarryable_columns_of(_table("bit(1)")) == []
    assert uncarryable_columns_of(_table("app.flag", **_domain("bit(1)"))) == []
    assert uncarryable_columns_of(_table("bit varying")) == []
    assert uncarryable_columns_of(_table("app.settings", **_domain("hstore"))) == []


_REDEPLOY = (
    "delete the CDC infrastructure, re-run the checks and deploy it again with this version of "
    "the tool"
)
# The checks hold the load of such a key until they are run again.
_RETYPE = (
    "apply it, re-run the checks and load the table (with Drop & reload if it was loaded before)"
)


def test_the_check_names_the_column_both_types_and_a_way_out() -> None:
    result = check_columns_replicable(_table("money"), _NOTHING_FOUND, applied_ddl=_ddl("TEXT"))
    assert (result.status, result.required) == (PrerequisiteStatus.WARN, False)
    assert "`v` (money, text on Aurora DSQL)" in result.detail
    assert "arrives with a different value than Full Load" in result.detail
    assert f"that is the same on both paths (`v` numeric(23,4)), {_RETYPE}" in result.remediation
    assert _REDEPLOY not in result.remediation

    fits = check_columns_replicable(
        _table("money"), _NOTHING_FOUND, applied_ddl=_ddl("NUMERIC(20,2)"))
    assert fits is None or fits.status is PrerequisiteStatus.PASS


def test_an_older_stack_is_told_to_redeploy() -> None:
    table, ddl = _table("hstore"), _ddl("TEXT")
    now = check_columns_replicable(table, _NOTHING_FOUND, applied_ddl=ddl)
    assert now is None or now.status is PrerequisiteStatus.PASS
    older = check_columns_replicable(table, _NOTHING_FOUND, applied_ddl=ddl, plugin_tier="")
    assert older.status is PrerequisiteStatus.WARN
    assert _REDEPLOY in older.remediation
    assert "whose CDC plugins write `v` as Full Load does" in older.remediation


@pytest.mark.parametrize("source, target, tier, redeploy", [
    ("bit(1)", "TEXT", "", True),
    ("character(5)", "TEXT", "", True),
    ("numeric", "TEXT", "v62", True),
    ("money", "TEXT", "v63", False),
])
def test_such_a_key_column_holds_the_table(source, target, tier, redeploy) -> None:
    result = check_columns_replicable(
        _table(source, key=True), _NOTHING_FOUND, applied_ddl=_ddl(target), plugin_tier=tier)
    assert (result.status, result.required) == (PrerequisiteStatus.FAIL, True)
    assert "is part of the primary key" in result.detail
    assert (_REDEPLOY in result.remediation) is redeploy
    assert "that is the same on both paths (`v` " in result.remediation
    assert f"{_RETYPE}." in result.remediation
    assert "then re-run the checks" not in result.remediation.partition(" Or ")[2]


@pytest.mark.parametrize("declared, reason", [
    ("bytea[]", REFUSED), ("interval[]", LOST), ("app.d1[]", LOST),
])
@pytest.mark.parametrize("key", [True, False])
def test_an_array_that_cdc_cannot_carry_is_carried_as_text(declared, reason, key) -> None:
    # What the probe found by the source type, whatever the type on Aurora DSQL.
    facts = PostgresCdcFacts(cdc_uncarryable_columns={
        "app.items": [UncarryableCdcColumn("v", declared, reason, nullable=not key)]})

    def result(target: str, tier: str):  # noqa: ANN202
        return check_columns_replicable(
            _table(declared, key=key), facts, applied_ddl=_ddl(target), plugin_tier=tier)

    assert result("TEXT", "v63") is None
    older = result("TEXT", "v62")
    assert older.required is key
    assert f"`v` ({declared}, text on Aurora DSQL)" in older.detail
    assert _REDEPLOY in older.remediation and "same on both paths" not in older.remediation
    if not key:
        assert f"(`v` text), {_RETYPE}" in result("JSONB", "v63").remediation
    # As jsonb it is what it was.
    as_jsonb = result("JSONB", "v63")
    assert as_jsonb.required is key and _REDEPLOY not in as_jsonb.remediation


@pytest.mark.parametrize("key", [True, False])
def test_a_numeric_held_as_text_needs_a_precision_and_a_scale(key) -> None:
    # Aurora DSQL rounds the value of a numeric without them to 6 decimals.
    result = check_columns_replicable(
        _table("numeric", key=key), _NOTHING_FOUND, applied_ddl=_ddl("TEXT"), plugin_tier="v62")
    assert (
        "(`v` numeric(p,s); give it enough decimals, because numeric alone keeps 6)"
        in result.remediation
    )


def test_the_check_promises_no_mismatch_for_a_column_that_the_checksum_leaves_out() -> None:
    def text(*columns: "tuple[str, str]") -> str:
        table = TableDef(name="app.items", primary_key=["id"], columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            *(ColumnDef(name=f"c{i}", mysql_type=source) for i, (source, _t) in enumerate(columns)),
        ])
        types = "".join(f", c{i} {target}" for i, (_s, target) in enumerate(columns))
        result = check_columns_replicable(
            table, _NOTHING_FOUND, plugin_tier="",
            applied_ddl=f"CREATE TABLE app.items (id INTEGER PRIMARY KEY{types})")
        return f"{result.detail} {result.remediation}"

    left_out = text(("bit varying(8)", "INTEGER"))
    assert "and Validation does not compare `c0`." in left_out
    assert "Validation does not show the difference" in left_out
    assert "CHECKSUM" not in left_out and "as a mismatch" not in left_out
    compared = text(("bit(8)", "INTEGER"))
    assert "only a Validation CHECKSUM can see it." in compared
    assert "Validation will report this one as a mismatch" in compared
    both = text(("bit(8)", "INTEGER"), ("bit varying(8)", "INTEGER"))
    assert "only a Validation CHECKSUM can see it, which does not compare `c1`." in both
    assert "Validation will report this one as a mismatch" in both


def test_a_char_key_is_not_held_by_this_versions_sink() -> None:
    for source in ("character(5)", "bit(1)", "hstore"):
        result = check_columns_replicable(
            _table(source, key=True), _NOTHING_FOUND, applied_ddl=_ddl("TEXT"))
        assert result is None or result.status is PrerequisiteStatus.PASS, source


def test_an_excluded_column_is_not_named() -> None:
    result = check_columns_replicable(
        _table("money"), _NOTHING_FOUND, applied_ddl=_ddl("TEXT"), excluded=["v"])
    assert result is None or result.status is PrerequisiteStatus.PASS


def test_the_applied_type_is_judged_when_the_catalog_cannot_be_read() -> None:
    unread = PostgresCdcFacts()
    result = check_columns_replicable(_table("money"), unread, applied_ddl=_ddl("TEXT"))
    assert result.status is PrerequisiteStatus.WARN
    assert "`v` (money, text on Aurora DSQL)" in result.detail
    assert "could not be read, so no other type was checked" in result.detail


def test_the_postgresql_checks_pass_the_plugin_tier_on() -> None:
    def status(tier: str) -> "set[PrerequisiteStatus]":
        return {
            r.status for r in check_postgres_cdc_prerequisites(
                _NOTHING_FOUND, [_table("hstore")], applied_ddls={"app.items": _ddl("TEXT")},
                plugin_tier=tier)
            if r.check_id is PrerequisiteCheckId.COLUMN_REPLICABLE
        }

    assert PrerequisiteStatus.WARN in status("")
    assert PrerequisiteStatus.WARN not in status("v62")


# ---------------------------------------------------------------------------
# 3. The Data Migration step says which sink the stack runs
# ---------------------------------------------------------------------------


def _screen(monkeypatch):
    """A PostgreSQL Full load + CDC screen whose Full Load ran, with verified connections."""
    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g16_full_load_and_cdc_narrowing import _fc_screen
    from tests.test_g25_fl_r6 import NEVER_STARTED, _probe

    s = _fc_screen(monkeypatch, job=_loaded(), selected=["app.a"], pg=True, render=False)
    s.session.set_source_verified(True)
    s.session.set_target_verified(True)
    _probe(monkeypatch, s.state, NEVER_STARTED)
    return s


def _set_stack(state, case: str, plugin=None) -> None:
    """What the read-only probe found, or that it has not reported or failed."""
    if case in ("not probed", "probe failed"):
        state.cdc_stack_phase, state.cdc_stack_phase_checked = None, False
        if case == "probe failed":
            state.set_cdc_probe_error("AccessDenied")
        return
    phase, status = {
        "deployed": ("infra", "CREATE_COMPLETE"),
        "being deleted": ("unstable", "DELETE_IN_PROGRESS"),
        "none": ("absent", None),
        "another stack": ("absent", None),
    }[case]
    state.set_cdc_stack_phase(phase, status=status)
    state.set_cdc_deployed_plugin_version(plugin)
    if case == "another stack":
        state.set_cdc_other_stacks([("dsql-cdc-other", "CREATE_COMPLETE")])


@pytest.mark.parametrize("case, plugin, tier", [
    ("deployed", "v61", ""),
    ("deployed", "v62", "v62"),
    ("deployed", "v63", "v63"),
    ("deployed", None, ""),         # its version is not known
    ("not probed", None, ""),
    ("probe failed", None, ""),
    ("none", None, "v63"),          # the next deploy registers this version's plugins
    ("being deleted", "v61", "v63"),
    ("another stack", None, "v63"),  # not this migration's before an Attach
])
def test_run_checks_says_which_plugins_cdc_runs(monkeypatch, case, plugin, tier) -> None:
    from types import SimpleNamespace

    from dsql_migrator.ui import data_migration as dm

    s = _screen(monkeypatch)
    _set_stack(s.state, case, plugin)
    applied = {"app.a": SimpleNamespace(target_ddl='CREATE TABLE "app"."a" ("id" BIGINT)')}
    monkeypatch.setattr(s.state, "applied_conversions", lambda: (applied, True))
    captured: dict = {}
    real_panel = dm._render_prerequisites_panel

    def _spy(ui_, state, run_checks, *a, **k):
        captured["run_checks"] = run_checks
        return real_panel(ui_, state, run_checks, *a, **k)

    calls: list = []

    class _Checker:
        def check(self, request, **kwargs):
            calls.append(kwargs)
            return PrerequisiteReport.build(request.mode, [])

    monkeypatch.setattr(dm, "_render_prerequisites_panel", _spy)
    monkeypatch.setattr(dm, "build_prerequisite_checker", lambda **k: _Checker())
    s.content(lambda: None)
    asyncio.run(captured["run_checks"](MigrationMode.CDC))
    (kwargs,) = calls
    assert kwargs["plugin_tier"] == tier


@pytest.mark.parametrize("source, target, tier, judged", [
    ("hstore", "TEXT", "v63", "v63"),
    ("hstore", "TEXT", "", ""),
    ("hstore", "JSONB", "v63", None),
    ("numeric", "TEXT", "v62", "v62"),
    ("bit varying", "TEXT", "v63", "v63"),
    ("money", "TEXT", "", None),  # the same with every plugin
])
def test_the_report_says_which_plugins_a_column_was_judged_for(
    source, target, tier, judged
) -> None:
    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

    table = _table(source, key=True)
    report = PrerequisiteChecker(
        source_probe=_FakeSource(cdc_facts=_pg_facts_healthy()),
        target_probe=_FakeTarget(existing={table.name}),
        msk_probe=_FakeMsk(),
    ).check(
        PrerequisiteCheckRequest(
            mode=MigrationMode.CDC, tables=[table.name], source_type=SourceType.POSTGRES),
        tables=[table], applied_ddls={table.name: _ddl(target)}, plugin_tier=tier,
    )
    assert report.plugin_tier == judged


def _report(tier) -> PrerequisiteReport:
    from dsql_migrator.core.models import PrerequisiteResult

    report = PrerequisiteReport.build(MigrationMode.CDC, [
        PrerequisiteResult(
            check_id=PrerequisiteCheckId.WAL_LEVEL_LOGICAL, title="wal_level is logical",
            status=PrerequisiteStatus.PASS, required=True)
    ])
    report.plugin_tier = tier
    return report


@pytest.mark.parametrize("judged, plugin, again", [
    ("v63", "v61", True),   # passed for this version's plugins; the attached stack is older
    ("v63", "v62", True),
    ("v63", None, True),    # not probed yet after the Attach
    ("v63", "v63", False),
    ("", "v63", True),      # failed for older plugins, which this stack does not have
    ("", "v62", True),
    ("", "v61", False),
    ("v62", "v62", False),
    (None, "v61", False),   # no column depends on it
])
def test_an_attach_to_a_stack_with_other_plugins_asks_for_the_checks_again(
    monkeypatch, judged, plugin, again
) -> None:
    from dsql_migrator.ui import data_migration as dm
    from dsql_migrator.ui.data_migration._cdc_ui import cdc_plugin_tier

    s = _screen(monkeypatch)
    state = s.state
    _set_stack(state, "another stack")
    assert cdc_plugin_tier(state, s.jobs) == "v63"
    state.set_prereq_report(MigrationMode.CDC, _report(judged))
    assert state.adopt_cdc_stack("dsql-cdc-other")
    if plugin is not None:
        _set_stack(state, "deployed", plugin)

    tier = cdc_plugin_tier(state, s.jobs)
    report = state.get_prereq_report(MigrationMode.CDC)
    start = dm.cdc_prerequisite_block_reason(
        report, cdc_checks_already_passed=True, plugin_tier=tier)
    load = dm.full_load_run_guard_reason(
        state, SourceInventory(tables=[_table("hstore", key=True)]),
        prereq_mode=MigrationMode.CDC, has_run=True, plugin_tier=tier)
    assert start == load
    assert ("Run the checks again" in (start or "")) is again
    header = dm.cdc_prerequisite_block_header(
        report, cdc_checks_already_passed=True, plugin_tier=tier)
    assert (header == "Run the CDC prerequisite checks again") is again


@pytest.mark.parametrize("plugin, again", [("v61", True), ("v62", True), ("v63", False)])
def test_start_cdc_asks_for_the_checks_again_after_the_attach(monkeypatch, plugin, again) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    s = _screen(monkeypatch)
    s.state.set_prereq_report(MigrationMode.CDC, _report("v63"))
    _set_stack(s.state, "deployed", plugin)
    headers: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice",
        lambda ui, *a, **k: headers.append(k.get("header")) or real(ui, *a, **k))
    s.state.set_active_substep("cdc")
    s.content(lambda: None)
    assert ("Run the CDC prerequisite checks again" in headers) is again
