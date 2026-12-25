"""A PostgreSQL domain over ``character varying`` with no length.

Schema Conversion creates such a plain column as text, because Aurora DSQL holds at most
65,535 bytes in a varchar value and 1 MiB in a text one; the notes on a domain over one still
said to create the domain over varchar, and the size checks kept varchar's limit whatever the
user had created. Now:

- the CREATE DOMAIN the notes give is over text, with the reason (the innermost domain only);
- Evaluation and the conversion note give both limits;
- the prerequisite check and the exclusion popup take the limit of the type Aurora DSQL holds
  the domain as, once its catalog has the table. A type edited in the DDL still wins, and an
  unknown table keeps 65,535 bytes.
"""

from __future__ import annotations

import dataclasses

import pytest

from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import ColumnDef, SourceInventory, SourceType, TableDef
from tests.test_v594_domains_varchar import _docs, _dom, _pg_popup

_REASON = (
    "(text instead of character varying: on Aurora DSQL a varchar value holds at most 65,535 "
    "bytes, a text one 1 MiB)"
)
_BOTH = "limit 65,535 bytes, or 1 MiB if you create the domain over text"


def _note(column: ColumnDef) -> str:
    table = TableDef(name="app.docs", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False), column])
    warnings = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).warnings
    (note,) = [w for w in warnings if w.column_name == column.name]
    return note.message


def _evaluation(column: ColumnDef) -> str:
    from dsql_migrator.core.assessor import CompatibilityAssessor

    table = TableDef(name="app.docs", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False), column])
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table]))
    return report.model_dump_json().replace('\\"', '"')


def test_the_notes_create_the_domain_over_text() -> None:
    # FAILS WITHOUT THE FIX: "CREATE DOMAIN app.longstr AS character varying CHECK (...)".
    column = _dom("body", "app.longstr", "character varying")
    for text in (_note(column), _evaluation(column)):
        assert f"CREATE DOMAIN app.longstr AS text CHECK (...) {_REASON}." in text, text
        assert "AS character varying" not in text


def test_only_the_innermost_domain_of_a_chain_changes() -> None:
    column = _dom("body", "app.outer", "character varying").model_copy(
        update={"inner_domains": ["app.inner"]})
    for text in (_note(column), _evaluation(column)):
        assert (
            "CREATE DOMAIN app.inner AS text CHECK (...); "
            f"CREATE DOMAIN app.outer AS app.inner CHECK (...) {_REASON}. Or "
        ) in text, text
        assert "character varying, the type" not in text  # the column's own way out agrees


@pytest.mark.parametrize("base", [
    "character varying(200)", "bpchar", "text", "jsonb", "bytea", "integer",
])
def test_a_domain_over_any_other_type_keeps_its_base(base: str) -> None:
    # Guard: a declared length, and bpchar's blank trimming, are the domain's own.
    column = _dom("body", "app.d", base)
    for text in (_note(column), _evaluation(column)):
        assert f"CREATE DOMAIN app.d AS {base} CHECK (...)" in text, text
        assert "text instead of" not in text and "if you create the domain" not in text


def test_evaluation_gives_both_limits() -> None:
    assert _BOTH in _evaluation(_dom("body", "app.longstr", "character varying"))
    # Guard: a plain column has one limit, that of the text it is created as.
    plain = _evaluation(ColumnDef(name="body", mysql_type="character varying"))
    assert "created as text, limit 1 MiB)" in plain and "if you create" not in plain


_OWN = 'CREATE TABLE "app"."docs" ("id" bigint PRIMARY KEY, "dvc" app.dvc)'


@pytest.mark.parametrize("ddl_type, live, limit", [
    ("app.dvc", "text", 1048576),               # FAILS WITHOUT THE FIX: 65,535
    ("", "text", 1048576),                      # no applied DDL (a restored session)
    ("app.dvc", "character varying", 65535),
    ("app.dvc", None, 65535),                   # not on Aurora DSQL yet, or not read
    ("varchar", "text", 65535),                 # an edited type wins: a reload creates it
    ("text", "character varying", 1048576),
])
def test_the_limit_follows_the_type_aurora_dsql_holds(ddl_type, live, limit) -> None:
    from types import SimpleNamespace

    from dsql_migrator.core.prerequisites import dsql_value_limit_bytes, value_limit_type
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog
    from dsql_migrator.ui.data_migration._models import target_limit_types

    table = _docs(_dom("dvc", "app.dvc", "character varying"))
    ddl = _OWN.replace("app.dvc)", f"{ddl_type})") if ddl_type else None
    held = {"app.docs": {"id": "bigint", "dvc": live}} if live else {"app.other": {"dvc": "text"}}
    # The prerequisite check's types, judged as it judges them.
    types = target_limit_types(table, ddl, held)
    assert dsql_value_limit_bytes(value_limit_type(table.columns[-1], types.get("dvc", ""))) == limit
    # The exclusion popup's row and its cached-verdict check.
    ctx, inventory, inputs, resolution = _pg_popup(table, applied_ddl=False)
    applied = {"app.docs": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[],
                                           preserved_foreign_keys=[], index_ddls=[])}
    inputs = dataclasses.replace(inputs, applied=applied if ddl else {}, live_column_types=held)
    (row,) = [r for r in dialog.lob_rows(ctx, inventory, inputs, resolution)
              if r["column"] == "dvc"]
    assert row["limit_bytes"] == limit
    assert row["target"] == ddl_type  # shown as the DDL has it
    assert dialog._current_value_limit(inventory, inputs, "app.docs", "dvc") == limit


@pytest.mark.parametrize("base, limit, compressed", [
    ("character varying", 65535, True),         # FAILS WITHOUT THE FIX: 1 MiB
    ("text", 1048576, True),                    # FAILS WITHOUT THE FIX: not compressed
    ("bytea", 1048576, False),
])
def test_a_domain_over_a_domain_keeps_the_source_bases_limit(base, limit, compressed) -> None:
    """The catalog reports such a column as USER-DEFINED, which says nothing about its base."""
    from types import SimpleNamespace

    from dsql_migrator.core.prerequisites import dsql_value_limit_bytes, value_limit_type
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog
    from dsql_migrator.ui.data_migration._models import target_limit_types

    column = _dom("dvc", "app.dvc", base).model_copy(update={"inner_domains": ["app.inner"]})
    table = _docs(column)
    held = {"app.docs": {"id": "bigint", "dvc": "USER-DEFINED"}}
    for ddl in (_OWN, None):
        # The prerequisite check.
        types = target_limit_types(table, ddl, held)
        assert dsql_value_limit_bytes(value_limit_type(column, types.get("dvc", ""))) == limit
        # The exclusion popup.
        ctx, inventory, inputs, resolution = _pg_popup(table, applied_ddl=False)
        applied = {"app.docs": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[],
                                               preserved_foreign_keys=[], index_ddls=[])}
        inputs = dataclasses.replace(
            inputs, applied=applied if ddl else {}, live_column_types=held)
        (row,) = [r for r in dialog.lob_rows(ctx, inventory, inputs, resolution)
                  if r["column"] == "dvc"]
        assert row["limit_bytes"] == limit
        assert row["compressed"] is compressed
        assert dialog._current_value_limit(inventory, inputs, "app.docs", "dvc") == limit


def test_a_verdict_measured_at_varchars_limit_is_not_kept_at_texts() -> None:
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog

    entry = ("over", "12:00", 65535)
    assert dialog._verdict_for_limit(entry, 65535) == ("over", "12:00")
    table = _docs(_dom("dvc", "app.dvc", "character varying"))
    _ctx, inventory, inputs, _resolution = _pg_popup(table, applied_ddl=True)
    inputs = dataclasses.replace(
        inputs, live_column_types={"app.docs": {"dvc": "text"}})
    limit = dialog._current_value_limit(inventory, inputs, "app.docs", "dvc")
    assert dialog._verdict_for_limit(entry, limit) is None


def test_other_columns_are_not_judged_by_the_catalog() -> None:
    # Guard: only a domain's base can differ from what the source or the DDL says.
    from dsql_migrator.ui.data_migration._models import target_limit_types

    table = TableDef(name="shop.docs", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint"), ColumnDef(name="body", mysql_type="longtext")])
    held = {"shop.docs": {"id": "bigint", "body": "character varying"}}
    assert target_limit_types(table, None, held) == {}
    ddl = 'CREATE TABLE "shop"."docs" ("id" bigint PRIMARY KEY, "body" text)'
    assert target_limit_types(table, ddl, held) == {"id": "bigint", "body": "text"}
    assert target_limit_types(table, ddl, None) == {"id": "bigint", "body": "text"}
    assert target_limit_types(None, None, held) == {}


def test_a_long_name_is_looked_up_as_aurora_dsql_stores_it() -> None:
    from dsql_migrator.core.pg_names import pg_stored_name
    from dsql_migrator.ui.data_migration._models import target_limit_types

    name, column = "t" * 64, "c" * 64
    table = TableDef(name=f"app.{name}", primary_key=[], columns=[
        _dom(column, "app.dvc", "character varying")])
    held = {f"app.{pg_stored_name(name)}": {pg_stored_name(column): "text"}}
    assert target_limit_types(table, None, held) == {column: "text"}


def test_the_prerequisite_run_uses_the_same_types() -> None:
    import inspect

    from dsql_migrator.ui import data_migration as dm

    source = inspect.getsource(dm)
    block = source.split("_prereq_limit_types = {", 1)[1].split("\n                }", 1)[0]
    assert "target_limit_types(" in block and "_live_types" in block
    assert "_live_types = migration_state.live_target_column_types()" in source


@pytest.mark.parametrize("lang, phrase", [
    ("en", "**A domain over `character varying` with no length:** create it over `text`."),
    ("ko", "**길이 없는 `character varying`의 도메인**은 `text`를 기반으로 만드세요."),
    ("ja", "**長さの指定がない `character varying` に基づくドメイン** は、`text` に基づくドメインとして作成してください"),
])
def test_the_manual_says_to_create_it_over_text(lang: str, phrase: str) -> None:
    from pathlib import Path

    page = Path(__file__).resolve().parents[1] / "docs" / "manual" / lang / (
        "02-evaluation-and-schema-conversion.md")
    (row,) = [line for line in page.read_text(encoding="utf-8").splitlines()
              if line.startswith("| ") and " (`CREATE DOMAIN`) |" in line]
    heading = {"en": "##### Domains\n", "ko": "##### 도메인\n", "ja": "##### ドメイン\n"}.get(lang)
    if heading:  # the page keeps this under its own heading, not in the row
        row = page.read_text(encoding="utf-8").split(heading, 1)[1].split("\n#", 1)[0]
        row = " ".join(row.split())
    assert phrase in row and "65,535" in row and "1 MiB" in row
