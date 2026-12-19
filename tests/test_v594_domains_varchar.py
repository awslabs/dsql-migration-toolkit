# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.594: PostgreSQL domains.

* Validation reconciles the keys of a table whose primary key is a PostgreSQL domain over an
  integer type. The record-level reconcile is limited to a single integer key, and it judged
  the key by the domain's NAME (``app.order_id``), so such a table was compared by count
  (and checksum) only: a mismatch never listed the missing and extra keys, and the report
  called the table not eligible. The key is now judged by the domain's base type
  (``base_type``, set only for a domain), as the Full Load reader's shard-key check already
  is. A domain over a non-integer type is still not reconciled.
* A domain over a domain is graded by the type it is finally built on. The inventory read a
  domain's base one level deep, so ``app.work_email`` (over ``app.email``, over text) carried
  the base ``app.email``: Evaluation called it a type the tool did not read (Unsupported),
  Schema Conversion left its indexes out, and Full Load read a chain over jsonb or interval
  natively (a JSON null became SQL NULL, months became days). The enrich query now follows
  the chain (bounded at 16 levels) to the innermost base, records the domains in between
  (``inner_domains``, innermost first) and whether any domain of the chain is NOT NULL
  (``domain_not_null``); the findings give the CREATE DOMAIN statements inner first. The
  query was run read-only on PostgreSQL 13 and 18 (finch containers).

Doubles only: no database, no AWS.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.assessor_postgres import UnsupportedPostgresTypeRule
from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    IndexDef,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect, _pg_enrich_columns
from dsql_migrator.core.validation_sql import integer_pk_column
from tests.test_g138_composite_validation import (
    _PG_SOURCE,
    _TARGET,
    PgDouble,
    _PgSqla,
    _Table,
    _validator,
)


def _keyed(key_type: str, base_type: Optional[str]) -> TableDef:
    return TableDef(
        name="app.orders",
        columns=[
            ColumnDef(name="id", mysql_type=key_type, base_type=base_type),
            ColumnDef(name="note", mysql_type="text"),
        ],
        primary_key=["id"],
    )


# ---------------------------------------------------------------------------
# Test 20: the key is judged by the domain's base type
# ---------------------------------------------------------------------------


def test_a_domain_over_an_integer_type_is_an_integer_key() -> None:
    assert integer_pk_column(_keyed("app.order_id", "bigint")) == "id"
    assert integer_pk_column(_keyed("app.line_no", "integer")) == "id"
    assert integer_pk_column(_keyed("app.small_id", "smallint")) == "id"


def test_a_domain_over_a_non_integer_type_is_not_an_integer_key() -> None:
    assert integer_pk_column(_keyed("app.sku", "text")) is None
    assert integer_pk_column(_keyed("app.code", "character varying(20)")) is None
    assert integer_pk_column(_keyed("app.amount", "numeric(12,2)")) is None
    assert integer_pk_column(_keyed("app.ids", "bigint[]")) is None


def test_a_column_that_is_not_a_domain_is_judged_by_its_own_type() -> None:
    # ``base_type`` is None for every column that is not a domain (a MySQL source's always).
    assert integer_pk_column(_keyed("bigint", None)) == "id"
    assert integer_pk_column(_keyed("bigint(20) unsigned", None)) == "id"
    assert integer_pk_column(_keyed("text", None)) is None


# ---------------------------------------------------------------------------
# Test 21: the reconcile runs and lists the missing key
# ---------------------------------------------------------------------------


def test_a_domain_over_bigint_key_is_reconciled_and_lists_the_missing_key() -> None:
    types = {"id": "bigint", "note": "text"}  # as the server parses a bound key: its base type
    rows = [{"id": i, "note": f"n{i}"} for i in (1, 2, 3)]
    source = _Table("app.orders", ("id",), rows, types=types)
    target = _Table("app.orders", ("id",), [rows[0], rows[2]], types=types)
    report = _validator(_PgSqla(PgDouble(source)), PgDouble(target), reconcile_page_size=2
                        ).validate(_PG_SOURCE, _TARGET, [_keyed("app.order_id", "bigint")],
                                   reconcile=True)
    item = report.items[0]
    assert item.error is None
    assert item.reconcile_applicable is True
    assert item.reconcile is not None
    assert (item.reconcile.missing_on_target, item.reconcile.extra_on_target) == (1, 0)
    assert item.reconcile.missing_sample == ["2"]
    assert (item.source_row_count, item.target_row_count) == (3, 2)
    assert item.matched is False


def test_a_domain_over_text_key_is_still_compared_by_count_only() -> None:
    types = {"id": "text", "note": "text"}
    rows = [{"id": f"k{i}", "note": f"n{i}"} for i in (1, 2, 3)]
    source = _Table("app.orders", ("id",), rows, types=types)
    target = _Table("app.orders", ("id",), rows, types=types)
    item = _validator(_PgSqla(PgDouble(source)), PgDouble(target), reconcile_page_size=2
                      ).validate(_PG_SOURCE, _TARGET, [_keyed("app.sku", "text")],
                                 reconcile=True).items[0]
    assert item.error is None
    assert item.reconcile is None and item.reconcile_applicable is False
    assert item.matched is True


# ---------------------------------------------------------------------------
# The manual says a domain over an integer type is reconciled (all three languages)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lang, needle", [
    ("en", "**Reconcile applies to single-column integer PKs** (a PostgreSQL domain over an "
           "integer type counts)"),
    ("ko", "**대조는 단일 컬럼 정수 PK에 적용됩니다**(정수 타입 위의 PostgreSQL 도메인도 포함)"),
    ("ja", "**Reconcile は単一カラムの整数 PK に適用されます**（整数型の上の PostgreSQL ドメインも"
           "含みます）"),
])
def test_the_manual_says_a_domain_over_an_integer_key_is_reconciled(lang, needle) -> None:
    page = (Path(__file__).resolve().parents[1] / f"docs/manual/{lang}/05-validation.md"
            ).read_text(encoding="utf-8")
    assert needle in re.sub(r"\s+", " ", page), lang


# ---------------------------------------------------------------------------
# Test 14: the enrich query reads the whole domain chain
# ---------------------------------------------------------------------------


class _EnrichResult:
    def __init__(self, rows: list) -> None:
        self._rows = rows

    def mappings(self) -> list:
        return self._rows


class _EnrichConnection:
    """Answers the enrich query with what PostgreSQL 13 and 18 return for it (finch check):
    ``inner_domains`` outermost first, as the recursion appends them."""

    def __init__(self, rows: list) -> None:
        self.rows = rows
        self.sql = ""

    def execute(self, statement, params):  # noqa: ANN001, ANN201
        self.sql = " ".join(str(statement).split())
        return _EnrichResult(self.rows)


def _row(col: str, typ: str, **extra: object) -> dict:
    return {"col": col, "typ": typ, "gen": "", "ident": "", **extra}


def test_the_enrich_query_reads_a_domain_chain_down_to_its_base() -> None:
    connection = _EnrichConnection([
        _row("id", "integer"),
        _row("top", "app.top", typkind="d", base_typ="text",
             inner_domains=["app.mid", "app.inner"], domain_not_null=False),
        _row("nn", "app.nn_outer", typkind="d", base_typ="text",
             inner_domains=["app.nn_inner"], domain_not_null=True),
        _row("email", "app.email", typkind="d", base_typ="text", inner_domains=[],
             domain_not_null=False),
        _row("doc", "app.doc2", typkind="d", base_typ="jsonb", inner_domains=["app.doc"],
             domain_not_null=False),
        _row("note", "text", typkind=None, base_typ=None, inner_domains=None,
             domain_not_null=None),
    ])
    table = TableDef(
        name="t",
        columns=[ColumnDef(name=n, mysql_type="x") for n in
                 ("id", "top", "nn", "email", "doc", "note")],
        primary_key=["id"],
    )
    _pg_enrich_columns(connection, "app", [table])
    by_name = {c.name: c for c in table.columns}
    # Innermost first: the order the domains are created in.
    assert by_name["top"].base_type == "text"
    assert by_name["top"].inner_domains == ("app.inner", "app.mid")
    assert by_name["top"].domain_not_null is False
    assert by_name["nn"].inner_domains == ("app.nn_inner",)
    assert by_name["nn"].domain_not_null is True
    assert by_name["nn"].nullable is True  # the column's own NOT NULL is another matter
    assert by_name["email"].inner_domains == ()
    assert (by_name["note"].base_type, by_name["note"].inner_domains) == (None, ())
    assert by_name["note"].domain_not_null is False
    # The query follows the chain, bounded, and reads every domain's NOT NULL.
    sql = connection.sql
    assert "LEFT JOIN LATERAL ( WITH RECURSIVE chain(" in sql, sql
    assert "chain.depth < 16" in sql
    assert "ORDER BY depth DESC LIMIT 1) dom ON true" in sql
    assert "chain.not_null OR d.typnotnull" in sql
    assert "CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype" not in sql
    # Full Load reads a chain over jsonb by that type, with the text cast that keeps a JSON
    # null (read natively, psycopg's jsonb loader turned it into SQL NULL).
    assert PostgresSourceDialect().select_column_sql(by_name["doc"]) == (
        'CAST("doc" AS text) AS "doc"'
    )


# ---------------------------------------------------------------------------
# Tests 15-17: Evaluation and Schema Conversion grade a chain by its base
# ---------------------------------------------------------------------------


def _chain(name: str, typ: str, base: str, *inner: str) -> ColumnDef:
    return ColumnDef(name=name, mysql_type=typ, type_kind="domain", base_type=base,
                     inner_domains=inner)


def _users(*columns: ColumnDef, indexes: "list[IndexDef] | None" = None) -> TableDef:
    return TableDef(
        name="app.users",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False), *columns],
        primary_key=["id"],
        indexes=indexes or [],
    )


def _type_finding(*columns: ColumnDef):
    (finding,) = UnsupportedPostgresTypeRule().evaluate(
        SourceInventory(tables=[_users(*columns)])
    )
    return finding


def test_a_domain_over_a_domain_over_text_is_review_needed_with_the_domains_inner_first() -> None:
    f = _type_finding(_chain("work_email", "app.work_email", "text", "app.email"))
    assert f.classification is Classification.MANUAL
    assert '"work_email" (app.work_email, a domain over app.email, itself a domain over text)' \
        in f.risk, f.risk
    assert (
        "Before you apply the schema, create each domain on Aurora DSQL, inner first, with its "
        "definition from the source (psql's \\dD+ shows it), in its schema, which a new Aurora "
        "DSQL cluster does not have until the Apply creates it: for example CREATE SCHEMA IF "
        "NOT EXISTS app; CREATE DOMAIN app.email AS text CHECK (...); CREATE DOMAIN "
        "app.work_email AS app.email CHECK (...)."
    ) in f.recommendation, f.recommendation
    assert "did not read" not in f.risk + f.recommendation
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[_users(_chain("work_email", "app.work_email", "text",
                                              "app.email"))])
    )
    (item,) = report.items
    assert item.classification is Classification.MANUAL


def test_a_chains_other_option_is_the_type_it_is_built_on_with_every_check() -> None:
    """Step 11 review: Evaluation's other option for a domain over a domain said "change the
    column to the domain's base type ... and re-add its CHECK". psql's \\dD+ shows app.jd2's
    base as app.jd, which Aurora DSQL does not have, and re-adding app.jd2's CHECK alone
    loses app.jd's. It now says what the Schema Conversion note for the column says."""
    f = _type_finding(_chain("j", "app.jd2", "jsonb", "app.jd"))
    assert f.recommendation.endswith(
        "CREATE DOMAIN app.jd AS jsonb CHECK (...); CREATE DOMAIN app.jd2 AS app.jd CHECK "
        '(...). Or change "j" to jsonb, the type its domains are built on, in Schema '
        "Conversion and re-add their CHECKs on the column."
    ), f.recommendation
    assert "the domain's base type" not in f.recommendation
    warnings = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        _users(_chain("j", "app.jd2", "jsonb", "app.jd"))
    ).warnings
    assert any(
        "replace the column's type with jsonb, the type they are built on, and re-add their "
        "CHECKs on the column" in w.message for w in warnings if w.column_name == "j"
    ), warnings


def test_a_three_level_chain_names_every_domain_and_creates_them_inner_first() -> None:
    f = _type_finding(_chain("v", "app.top", "integer", "app.inner", "app.mid"))
    assert f.classification is Classification.MANUAL
    assert (
        "(app.top, a domain over app.mid, itself a domain over app.inner, itself a domain over "
        "integer)"
    ) in f.risk, f.risk
    assert (
        "CREATE SCHEMA IF NOT EXISTS app; CREATE DOMAIN app.inner AS integer CHECK (...); "
        "CREATE DOMAIN app.mid AS app.inner CHECK (...); CREATE DOMAIN app.top AS app.mid "
        "CHECK (...)."
    ) in f.recommendation, f.recommendation


def test_each_schema_of_a_chain_is_created_once_in_order_and_none_for_an_unqualified_one() -> None:
    f = _type_finding(_chain("v", "app.work_email", "text", "core.email", "app.mid"))
    assert (
        "for example CREATE SCHEMA IF NOT EXISTS core; CREATE SCHEMA IF NOT EXISTS app; "
        "CREATE DOMAIN core.email AS text CHECK (...); CREATE DOMAIN app.mid AS core.email "
        "CHECK (...); CREATE DOMAIN app.work_email AS app.mid CHECK (...)."
    ) in f.recommendation, f.recommendation
    plain = _type_finding(_chain("v", "work_email", "text", "email"))
    assert (
        "create each domain on Aurora DSQL, inner first, with its definition from the source "
        "(psql's \\dD+ shows it), for example CREATE DOMAIN email AS text CHECK (...); CREATE "
        "DOMAIN work_email AS email CHECK (...)."
    ) in plain.recommendation, plain.recommendation
    assert "CREATE SCHEMA" not in plain.recommendation


def test_the_example_is_the_domain_over_a_domain_when_a_table_has_both() -> None:
    f = _type_finding(
        ColumnDef(name="a", mysql_type="app.code", type_kind="domain", base_type="text"),
        _chain("b", "app.work_email", "text", "app.email"),
    )
    assert "inner first" in f.recommendation
    assert "CREATE DOMAIN app.work_email AS app.email CHECK (...)" in f.recommendation
    assert "CREATE DOMAIN app.code" not in f.recommendation


def test_a_domain_column_with_no_chain_keeps_its_0_1_593_text() -> None:
    f = _type_finding(ColumnDef(name="email", mysql_type="app.email", type_kind="domain",
                                base_type="text"))
    assert f.recommendation == (
        "Before you apply the schema, create each domain on Aurora DSQL with its definition "
        "from the source (psql's \\dD+ shows it), in its schema, which a new Aurora DSQL "
        "cluster does not have until the Apply creates it: for example CREATE SCHEMA IF NOT "
        "EXISTS app; CREATE DOMAIN app.email AS text CHECK (...). Or change the column to the "
        "domain's base type in Schema Conversion and re-add its CHECK on the column."
    )
    assert '"email" (app.email, a domain over text)' in f.risk


def test_schema_conversion_keeps_a_domain_chain_and_emits_its_index() -> None:
    table = _users(_chain("work_email", "app.work_email", "text", "app.email"),
                   indexes=[IndexDef(name="users_work_email", columns=["work_email"])])
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert '"work_email" app.work_email' in result.target_ddl, result.target_ddl
    (note,) = [w for w in result.warnings if w.column_name == "work_email"]
    assert note.classification is Classification.MANUAL
    assert note.message.startswith(
        "'app.work_email' is a user-defined DOMAIN over another domain."
    ), note.message
    assert (
        "Create each domain on Aurora DSQL before you apply, inner first, with its definition"
    ) in note.message
    assert "CREATE DOMAIN app.email AS text CHECK (...); CREATE DOMAIN app.work_email AS " \
        "app.email CHECK (...)" in note.message
    assert "replace the column's type with text, the type they are built on" in note.message
    assert any(
        "CREATE INDEX ASYNC" in ddl and "users_work_email" in ddl for ddl in result.index_ddls
    ), result.index_ddls
    assert not any("NOT emitted" in w.message for w in result.warnings), result.warnings


def test_a_domain_chain_over_money_is_unsupported_and_names_the_chain() -> None:
    column = _chain("price", "app.list_price", "money", "app.m1")
    f = _type_finding(column)
    assert f.classification is Classification.UNSUPPORTED
    assert (
        "(a domain over app.m1, itself a domain over money, which Aurora DSQL does not "
        "support, so the domain cannot be created there)"
    ) in f.risk, f.risk
    assert "(for example to numeric(23,4))" in f.recommendation
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_users(column))
    (note,) = [w for w in result.warnings if w.column_name == "price"]
    assert note.classification is Classification.UNSUPPORTED
    assert "itself a domain over money" in note.message


_NOT_KNOWN = (
    "which Aurora DSQL does not support, or which is a domain deeper than the 16 levels this "
    "tool reads: change the column's type in Schema Conversion"
)


@pytest.mark.parametrize("column", [
    # A chain over an enum: the inventory read the chain down to it, so it is no domain,
    # and Aurora DSQL has no CREATE TYPE.
    _chain("x", "app.top", "app.mood", "app.mid"),
    # A chain of 20 domains: the inventory stops after 16 (app.c20 down to app.c5) with the
    # base app.c4, which is not the innermost.
    _chain("v", "app.c20", "app.c4", *(f"app.c{i}" for i in range(5, 20))),
], ids=["over-an-enum", "deeper-than-16"])
def test_a_chain_over_a_base_this_tool_does_not_know_is_told_to_change_the_type(
    column: ColumnDef,
) -> None:
    """Step 11 review: the one-level "a type this tool did not read: if <base> is itself a
    domain ..., create both domains there, <base> first" followed the chain, so it said
    "both" for three or more domains and called an enum, or a domain that is not the
    innermost, the first to create."""
    over = "a domain over " + ", itself a domain over ".join(
        [*reversed(column.inner_domains), column.base_type]
    )
    f = _type_finding(column)
    assert f.classification is Classification.UNSUPPORTED
    assert f"({over}, {_NOT_KNOWN})" in f.risk, f.risk
    assert f"'{column.mysql_type}' is {over}, {_NOT_KNOWN} (for example to text)." \
        in f.recommendation, f.recommendation
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_users(column))
    (note,) = [w for w in result.warnings if w.column_name == column.name]
    assert note.classification is Classification.UNSUPPORTED
    assert _NOT_KNOWN in note.message, note.message
    for text in (f.risk, f.recommendation, note.message):
        assert "create both domains" not in text and "did not read" not in text


@pytest.mark.parametrize("lang, needles", [
    ("en", ("graded by the type it is finally built on: create the domains inner first, or "
            "change the column to that type and re-add every domain's CHECK.",
            "(for a domain over a domain, the type it is finally built on and every domain's "
            "CHECK)")),
    ("ko", ("최종적으로 기반이 되는 타입으로 판정됩니다: domain을 안쪽부터 만들거나, 컬럼을 그 "
            "타입으로 바꾸고 모든 domain의 CHECK를 다시 추가하세요.",
            "(다른 domain을 기반으로 한 domain이면 최종적으로 기반이 되는 타입과 모든 domain의 "
            "CHECK로)")),
    ("ja", ("最終的に基になっている型で分類されます: domain を内側から作成するか、列をその型に"
            "変更してすべての domain の CHECK を追加し直してください。",
            "(別の domain を基にした domain の場合は、最終的に基になっている型とすべての domain "
            "の CHECK に)")),
])
def test_the_manual_gives_a_chains_other_option_with_every_check(lang, needles) -> None:
    """Section 2.3's domain row and section 2.4's: changing the column of a domain over a
    domain means the type it is finally built on and every domain's CHECK."""
    page = (Path(__file__).resolve().parents[1]
            / f"docs/manual/{lang}/02-evaluation-and-schema-conversion.md"
            ).read_text(encoding="utf-8")
    flat = re.sub(r"\s+", " ", page)
    for needle in needles:
        assert needle in flat, (lang, needle)


# ---------------------------------------------------------------------------
# Test 18: the new fields stay out of the payload while empty
# ---------------------------------------------------------------------------


def test_inner_domains_and_domain_not_null_are_left_out_while_empty_and_round_trip() -> None:
    plain = ColumnDef(name="email", mysql_type="app.email", type_kind="domain",
                      base_type="text")
    dumped = plain.model_dump()
    assert "inner_domains" not in dumped and "domain_not_null" not in dumped
    assert "inner_domains" not in plain.model_dump_json()
    chained = ColumnDef(name="v", mysql_type="app.work_email", type_kind="domain",
                        base_type="text", inner_domains=("app.email",), domain_not_null=True)
    again = ColumnDef.model_validate_json(chained.model_dump_json())
    assert again == chained
    assert again.inner_domains == ("app.email",) and again.domain_not_null is True
