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
* A domain column gets the 1 MiB size checks of its base type. The oversized-LOB predicate
  judged a domain by its NAME, so a domain over text, bytea, json or jsonb had no
  ``OVERSIZED_LOB`` finding, no Schema Conversion note, no offer in the Data Migration
  exclusion popup and no size check. They now read the type the domain is stored as, with
  that type's limit and compression (also when the applied DDL names the domain itself),
  and a domain over json/jsonb is measured as text. A column whose domain is NOT NULL is not
  offered for exclusion: the exclusion drops the column's own NOT NULL, not the domain's.
  Step 12 review follow-up: such a column is still MEASURED by the prerequisite size check
  (``lob_exclusion_candidates(offerable=False)``), a typed rule or a saved entry for it is
  refused (``column_exclusion`` B5, "NOT NULL domain"), and the oversized-LOB advice says it
  cannot be excluded. Step 17 review follow-up: the Schema Conversion note lists each column
  with the label and limit Evaluation gives it (a domain over a bare varchar 65,535 bytes,
  a bare bpchar 4,096), not a flat 1 MiB. Final review follow-up: the refusal, the offer and
  the size check's advice follow the applied DDL, so a column an edit gives the type its
  domain is built on can be excluded, and the advice says how.
* A ``character varying`` with no length is created as ``text``. Aurora DSQL caps a value
  at 65,535 bytes in such a varchar and at 1 MiB in a text (live-verified), so a value in
  between was quarantined by Full Load and dead-lettered by CDC, though PostgreSQL treats
  the two types the same way. One RECOMMENDATION per table says so, ``OVERSIZED_LOB`` gives
  such a column text's limit, and Fix target schema adds one as text too. A declared length,
  an array, a bare ``bpchar`` and a domain over a bare varchar keep their type. Step 14
  review follow-up: Fix target schema shows its note as info (``AddColumnStep.informational``),
  both notes say a PL/pgSQL ``RETURN QUERY`` into a varchar result needs a cast, and the
  manual's summaries (chapter 2, FAQ Q19) say the type changes.

Doubles only: no database, no AWS.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor, pg_oversized_lob_column_names
from dsql_migrator.core.assessor_postgres import PgOversizedLobRule, UnsupportedPostgresTypeRule
from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    ConversionNoteKind,
    IndexDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteStatus,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect, _pg_enrich_columns
from dsql_migrator.core.validation_sql import integer_pk_column
from dsql_migrator.ui.data_migration._exclusion_models import lob_exclusion_candidates
from dsql_migrator.ui.prerequisite_probes import SessionSourceProbe
from tests.test_g138_composite_validation import (
    _PG_SOURCE,
    _TARGET,
    PgDouble,
    _PgSqla,
    _Table,
    _validator,
)
from tests.test_prerequisites import _FakeSource as _PrereqFakeSource
from tests.test_prerequisites import _FakeTarget as _PrereqFakeTarget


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


# ---------------------------------------------------------------------------
# Step 12, tests 1-5: a domain column gets the size checks of its base type
# ---------------------------------------------------------------------------


def _dom(name: str, typ: str, base: str, **extra: object) -> ColumnDef:
    return ColumnDef(name=name, mysql_type=typ, type_kind="domain", base_type=base, **extra)


def _docs(*columns: ColumnDef) -> TableDef:
    return TableDef(
        name="app.docs",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False), *columns],
        primary_key=["id"],
    )


def _lob_findings(*columns: ColumnDef):
    return PgOversizedLobRule().evaluate(SourceInventory(tables=[_docs(*columns)]))


def test_a_domain_over_a_lob_type_is_at_risk_by_its_base_type() -> None:
    """Test 1: the one predicate Evaluation, Schema Conversion and the exclusion offer
    share judged a domain by its NAME, so a domain over text, bytea, json or jsonb was
    never at risk."""
    table = _docs(
        _dom("body", "app.big_text", "text"),
        _dom("blob", "app.blobby", "bytea"),
        _dom("doc", "app.doc", "jsonb"),
        _dom("dvc", "app.dvc", "character varying"),
        _dom("code", "app.code", "character varying(20)"),
        _dom("n", "app.n", "integer"),
        _chain("w", "app.work_email", "text", "app.email"),
    )
    assert pg_oversized_lob_column_names(table) == ["body", "blob", "doc", "dvc", "w"]


def test_the_oversized_lob_finding_grades_and_labels_a_domain_by_its_base_type() -> None:
    """Test 2: a domain over bytea or jsonb is a LOSS, one over text or a bare varchar a
    RECOMMENDATION, each labelled with the domain and its base, with the base type's limit
    and compression."""
    (blob,) = _lob_findings(_dom("blob", "app.blobby", "bytea"))
    assert blob.note_kind is ConversionNoteKind.LOSS
    assert blob.classification is Classification.MANUAL
    assert "Columns (blob (app.blobby, a domain over bytea, limit 1 MiB)) are binary" \
        in blob.risk, blob.risk
    assert blob.recommendation.endswith(
        "This limit is on the stored bytes: Aurora DSQL does not compress bytea, so there is "
        "no headroom beyond it."
    ), blob.recommendation

    (doc,) = _lob_findings(_dom("doc", "app.doc", "jsonb"))
    assert doc.note_kind is ConversionNoteKind.LOSS
    assert "doc (app.doc, a domain over jsonb, limit 1 MiB)" in doc.risk
    assert "For doc the limit applies to the COMPRESSED size" in doc.recommendation

    (body,) = _lob_findings(_dom("body", "app.big_text", "text"))
    assert body.note_kind is ConversionNoteKind.RECOMMENDATION
    assert "Columns (body (app.big_text, a domain over text, limit 1 MiB)) are unbounded " \
        "character columns" in body.risk, body.risk
    assert "For body the limit applies to the COMPRESSED size" in body.recommendation

    (dvc,) = _lob_findings(_dom("dvc", "app.dvc", "character varying"))
    assert dvc.note_kind is ConversionNoteKind.RECOMMENDATION
    assert ("dvc (app.dvc, a domain over character varying, limit 65,535 bytes, or 1 MiB if you "
            "create the domain over text)") in dvc.risk

    (chain,) = _lob_findings(_chain("w", "app.work_email", "text", "app.email"))
    assert "w (app.work_email, a domain over app.email, itself a domain over text, limit " \
        "1 MiB)" in chain.risk, chain.risk

    assert _lob_findings(_dom("code", "app.code", "character varying(20)"),
                         _dom("n", "app.n", "integer")) == []
    # A column that is not a domain keeps its label.
    (plain,) = _lob_findings(ColumnDef(name="notes", mysql_type="text"))
    assert "Columns (notes (text, limit 1 MiB)) are unbounded" in plain.risk


def test_schema_conversion_lists_a_domain_column_in_the_lob_note() -> None:
    """Test 3: the Schema Conversion note lists the domain column with its base, and a
    domain over bytea makes it a LOSS."""
    def note(*columns: ColumnDef):
        result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_docs(*columns))
        (warning,) = [w for w in result.warnings if "have no length limit" in w.message]
        return warning

    both = note(_dom("body", "app.big_text", "text"), _dom("blob", "app.blobby", "bytea"))
    assert both.kind is ConversionNoteKind.LOSS
    assert both.classification is Classification.MANUAL
    assert both.message.startswith(
        "Columns (body (app.big_text, a domain over text, limit 1 MiB), blob (app.blobby, a "
        "domain over bytea, limit 1 MiB)) have no length limit"
    ), both.message
    assert note(_dom("body", "app.big_text", "text")).kind is ConversionNoteKind.RECOMMENDATION


def test_the_schema_conversion_lob_note_gives_each_column_its_own_limit() -> None:
    """Step 17 review: the Schema Conversion note said every listed column "can exceed Aurora
    DSQL's 1 MiB per-value cap", though a domain over a bare varchar keeps varchar's 65,535
    bytes (it is created as on the source; live: 65,536 bytes -> "datatype limit greater than
    65535 bytes not supported for varchar") and a bare bpchar holds 4,096. An operator sizing
    a 200 KB value from the note was told it fits, while Evaluation's ``OVERSIZED_LOB`` and
    the size check said 65,535 bytes. Each column now carries the limit and label Evaluation
    gives it."""
    columns = (
        _dom("dv", "app.dv", "character varying"),
        ColumnDef(name="c", mysql_type="bpchar"),
        ColumnDef(name="v", mysql_type="character varying"),
        _dom("body", "app.big_text", "text"),
    )
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_docs(*columns))
    (note,) = [w for w in result.warnings if "have no length limit" in w.message]
    assert note.message.startswith(
        "Columns (dv (app.dv, a domain over character varying, limit 65,535 bytes, or 1 MiB if "
        "you create the domain over text), c (bpchar, "
        "limit 4,096 bytes), v (character varying, created as text, limit 1 MiB), body "
        "(app.big_text, a domain over text, limit 1 MiB)) have no length limit, so a value can "
        "exceed Aurora DSQL's per-value limit for its type."
    ), note.message
    assert "report whether a value ALREADY exceeds that column's limit;" in note.message
    assert "1 MiB per-value cap" not in note.message
    assert "exceeds 1 MiB" not in note.message
    # The same label, column for column, as Evaluation's finding.
    (finding,) = _lob_findings(*columns)
    for column in columns:
        label = re.search(rf"\b{column.name} \([^()]*\)", note.message).group(0)
        assert label in finding.risk, (label, finding.risk)


def test_the_exclusion_offer_has_a_domain_column_but_never_a_key_or_a_not_null_domain() -> None:
    """Test 4: the Data Migration exclusion popup offers a domain column like its base
    type, never a key column, and never a column whose domain is NOT NULL: the exclusion
    drops the column's own NOT NULL, not its domain's, so every row would fail."""
    table = TableDef(
        name="app.docs",
        columns=[
            _dom("id", "app.doc_key", "text", nullable=False),
            _dom("body", "app.big_text", "text"),
            _dom("must", "app.required_text", "text", nullable=False, domain_not_null=True),
            _chain("deep", "app.work_email", "text", "app.email").model_copy(
                update={"domain_not_null": True}),
            ColumnDef(name="notes", mysql_type="text", nullable=False),
        ],
        primary_key=["id"],
    )
    inventory = SourceInventory(tables=[table])
    (candidate,) = lob_exclusion_candidates(inventory, source_type=SourceType.POSTGRES)
    assert candidate.columns == ("body", "notes")
    # Evaluation still flags every one of them.
    assert pg_oversized_lob_column_names(table) == ["id", "body", "must", "deep", "notes"]


class _SizeProbe(_PrereqFakeSource):
    def __init__(self, over=()) -> None:
        super().__init__()
        self.asked: list = []
        self.over = set(over)

    def oversized_values(self, table_name, columns, *, limit_bytes, timeout_seconds,
                         limits=None, column_types=None):
        self.asked.append((dict(limits or {}), dict(column_types or {})))
        return {name: name in self.over for name in columns}


def test_the_size_check_measures_and_limits_a_domain_as_its_base_type() -> None:
    """Test 5: the prerequisite size probe gets the base type, so a domain over jsonb is
    measured as text (plain octet_length() has none for jsonb), and the limit is the base
    type's, also when the applied DDL names the domain itself. An edit to another type
    still wins."""
    table = _docs(_dom("doc", "app.doc", "jsonb"), _dom("dvc", "app.dvc", "character varying"))
    probe = _SizeProbe(over={"doc"})
    checker = PrerequisiteChecker(source_probe=probe, target_probe=_PrereqFakeTarget())
    request = PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=[table.name])
    lob = {table.name: ("doc", "dvc")}
    reports = [
        checker.check(request, tables=[table], lob_columns=lob),
        checker.check(request, tables=[table], lob_columns=lob,
                      lob_limit_types={table.name: {"doc": "app.doc", "dvc": "app.dvc"}}),
    ]
    checker.check(request, tables=[table], lob_columns=lob,
                  lob_limit_types={table.name: {"dvc": "text"}})
    want_types = {"id": "bigint", "doc": "jsonb", "dvc": "character varying"}
    assert probe.asked == [
        ({"doc": 1048576, "dvc": 65535}, want_types),
        ({"doc": 1048576, "dvc": 65535}, want_types),
        ({"doc": 1048576, "dvc": 1048576}, want_types),
    ]
    assert SessionSourceProbe._measured_expression(
        '"doc"', probe.asked[0][1]["doc"], is_postgres=True) == 'octet_length("doc"::text)'
    for report in reports:
        (row,) = [r for r in report.results
                  if r.check_id is PrerequisiteCheckId.SOURCE_VALUE_SIZE]
        assert row.status is PrerequisiteStatus.WARN
        assert row.measured_limits == {"doc": 1048576, "dvc": 65535}
        assert "`doc` (1 MiB) already holds" in row.detail, row.detail
        assert "For `doc`, `dvc` the limit applies to the COMPRESSED size" in row.remediation


def _pg_popup(table: TableDef, *, applied_ddl: bool):
    from types import SimpleNamespace

    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.data_migration._exclusion_dialog import ExclusionDialogContext
    from dsql_migrator.ui.data_migration._models import ExclusionInputs, popup_resolution

    inventory = SourceInventory(tables=[table])
    applied = {}
    if applied_ddl:
        ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).target_ddl
        applied = {table.name: SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[],
                                               preserved_foreign_keys=[], index_ddls=[])}
    state = DataMigrationState()
    state._session = SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES))
    inputs = ExclusionInputs(selected=[table.name], applied=applied,
                             preserve_foreign_keys=True, migratable=[table.name],
                             signature=("s",))
    ctx = ExclusionDialogContext(
        migration_state=state, job_manager=SimpleNamespace(), session=state._session,
        inventory_fn=lambda: inventory, inputs_fn=lambda: inputs, refresh=lambda: None,
    )
    resolution = popup_resolution(state, inventory, "", inputs=inputs,
                                  source_type=SourceType.POSTGRES)
    return ctx, inventory, inputs, resolution


@pytest.mark.parametrize("applied_ddl", [False, True], ids=["no-applied-ddl", "applied-ddl"])
def test_the_popup_limits_and_measures_a_domain_column_by_its_base_type(
    applied_ddl: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The exclusion popup's row: the domain's name is shown, but what the type allows, the
    limit and the compression are its base type's (the applied DDL names the domain
    itself), and Check sizes measures it as the base type."""
    import asyncio

    import nicegui.run as nrun

    import dsql_migrator.ui.connect as connect
    import dsql_migrator.ui.prerequisite_probes as probes
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog

    table = _docs(_dom("doc", "app.doc", "jsonb"), _dom("dvc", "app.dvc", "character varying"))
    ctx, inventory, inputs, resolution = _pg_popup(table, applied_ddl=applied_ddl)
    rows = dialog.lob_rows(ctx, inventory, inputs, resolution)
    by_column = {r["column"]: r for r in rows}
    assert [(r["source"], r["stored"], r["allows"], r["limit"], r["limit_bytes"],
             r["compressed"]) for r in (by_column["doc"], by_column["dvc"])] == [
        ("app.doc", "jsonb", "about 256 MiB", "1 MiB", 1048576, True),
        ("app.dvc", "character varying", "about 1 GB", "65,535 bytes", 65535, True),
    ]
    assert by_column["dvc"]["target"] == ("app.dvc" if applied_ddl else "")
    assert dialog._current_value_limit(inventory, inputs, "app.docs", "dvc") == 65535

    seen: dict = {}

    async def io_bound(fn, *a, **k):
        return fn(*a, **k)

    class _Engine:
        def connect(self):
            import contextlib

            return contextlib.nullcontext()

        def dispose(self):
            pass

    class _Probe:
        def __init__(self, *_a, **_k):
            pass

        def oversized_values(self, table_name, columns, **kwargs):
            seen.update(limits=kwargs["limits"], column_types=kwargs["column_types"])
            return {name: False for name in columns}

    monkeypatch.setattr(nrun, "io_bound", io_bound)
    monkeypatch.setattr(connect, "make_source_engine_factory",
                        lambda _password, **_k: (lambda _config: _Engine()))
    monkeypatch.setattr(probes, "SessionSourceProbe", _Probe)
    ctx.session.connection_ready = lambda: True
    ctx.session.source_config.host = "db.example.com"
    ctx.session.source_password = None
    asyncio.run(dialog._check_sizes(ctx, rows, lambda: None))
    assert seen == {"limits": {"doc": 1048576, "dvc": 65535},
                    "column_types": {"doc": "jsonb", "dvc": "character varying"}}


@pytest.mark.parametrize("lang, needles", [
    ("en", ("The size check (`OVERSIZED_LOB`) follows its base type: a domain over `text`, "
            "`bytea`, `json` or `jsonb` is flagged as that type is.",
            "`bpchar`) with no length, or a domain over one of these. A column that a CHECK "
            "limits to a fixed set of literals is not listed. These are the columns Evaluation "
            "flags `OVERSIZED_LOB`, less two kinds that are not listed: a primary-key column, "
            "and a column whose domain is `NOT NULL` (unless Schema Conversion's target DDL "
            "gives it another type, such as the type its domain is built on). Excluding the "
            "latter would make every row fail, because the domain still refuses the NULL; the "
            "prerequisite checks still measure its values.")),
    ("ko", ("크기 확인(`OVERSIZED_LOB`)은 기본 타입을 따릅니다: `text`, `bytea`, `json`, "
            "`jsonb`를 기반으로 한 domain은 그 타입과 똑같이 표시됩니다.",
            "`bpchar`), 또는 이들 중 하나를 기반으로 한 domain. CHECK가 고정된 리터럴 집합으로 "
            "제한하는 컬럼은 나열하지 않습니다. Evaluation이 `OVERSIZED_LOB`로 표시하는 컬럼에서, "
            "나열하지 않는 두 종류를 뺀 컬럼들입니다: 기본 키 컬럼, 그리고 domain이 "
            "`NOT NULL`인 컬럼입니다(Schema Conversion의 타깃 DDL이 domain이 기반으로 하는 타입 "
            "같은 다른 타입을 주면 나열합니다). 후자는 제외해도 domain이 여전히 NULL을 거부하므로 "
            "모든 행이 실패합니다. 사전 점검은 그런 컬럼의 값도 측정합니다.")),
    ("ja", ("サイズの確認 (`OVERSIZED_LOB`) は基本型に従います: `text`、`bytea`、`json`、"
            "`jsonb` を基にした domain は、その型と同じようにフラグ付けされます。",
            "またはこれらのいずれかを基にした domain。CHECK によって固定のリテラル集合に制限され"
            "ている列は一覧されません。 これらは、Evaluation が `OVERSIZED_LOB` としてフラグ付け"
            "する列から、一覧されない 2 種類を除いたものです: 主キー列と、domain が "
            "`NOT NULL` の列です (Schema Conversion のターゲット DDL が、domain の基になっている"
            "型など別の型を与えている場合は一覧されます)。後者を除外すると、domain が引き続き "
            "NULL を拒否するため、すべての行が失敗します。前提条件チェックは、その列の値も測定"
            "します。")),
])
def test_the_manual_says_a_domain_gets_its_base_types_size_check(lang, needles) -> None:
    """Section 2.3's domain row, and chapter 13's list of the popup's oversized-LOB
    candidates: a domain over one of those types is listed, one whose domain is NOT NULL
    is not."""
    root = Path(__file__).resolve().parents[1] / f"docs/manual/{lang}"
    pages = [
        re.sub(r"\s+", " ", (root / name).read_text(encoding="utf-8"))
        for name in ("02-evaluation-and-schema-conversion.md",
                     "13-excluding-tables-and-columns.md")
    ]
    for page, needle in zip(pages, needles):
        assert needle in page, (lang, needle)


# ---------------------------------------------------------------------------
# Step 12 review follow-up: a column whose domain is NOT NULL is measured, not offered,
# and an exclusion of it is refused (B5)
# ---------------------------------------------------------------------------


def _not_null_docs() -> TableDef:
    """``doc`` is a NOT NULL domain over jsonb (the reviewer's ``app.req_doc``), ``body`` an
    ordinary domain over text."""
    return _docs(
        _dom("body", "app.big_text", "text"),
        _dom("doc", "app.req_doc", "jsonb", domain_not_null=True),
    )


def test_the_prerequisite_size_check_measures_a_column_the_popup_does_not_offer() -> None:
    """The prerequisite size check took its columns from the exclusion OFFER, which leaves
    out a column whose domain is NOT NULL, so such a column was never measured: a 2 MiB
    document there surfaced only as quarantined rows. The UI now asks for the columns to
    measure (``offerable=False``), built exactly as the Run checks handler builds them."""
    table = _not_null_docs()
    inventory = SourceInventory(tables=[table])
    (offer,) = lob_exclusion_candidates(inventory, source_type=SourceType.POSTGRES)
    assert offer.columns == ("body",)

    lob = {
        candidate.table: tuple(candidate.columns)
        for candidate in (
            lob_exclusion_candidates(
                SourceInventory(tables=[table]),
                source_type=SourceType.POSTGRES,
                offerable=False,
            )
            or ()
        )
    }
    assert lob == {"app.docs": ("body", "doc")}

    probe = _SizeProbe(over={"doc"})
    checker = PrerequisiteChecker(source_probe=probe, target_probe=_PrereqFakeTarget())
    request = PrerequisiteCheckRequest(mode=MigrationMode.FULL_LOAD, tables=[table.name])
    report = checker.check(request, tables=[table], lob_columns=lob)
    assert probe.asked and probe.asked[0][1]["doc"] == "jsonb"
    (row,) = [r for r in report.results if r.check_id is PrerequisiteCheckId.SOURCE_VALUE_SIZE]
    assert row.status is PrerequisiteStatus.WARN
    assert "`doc` (1 MiB) already holds" in row.detail, row.detail
    # Its advice does not send the operator to an exclusion the tool refuses.
    assert (
        "or exclude the column on the Data Migration step so the rest of the row migrates. "
        "A column whose domain is NOT NULL cannot be excluded (`doc`): the domain refuses the "
        "NULL an excluded column gets. To exclude one, change its type in Schema "
        "Conversion's target DDL to the type its domain is built on. Proceeding as-is"
    ) in row.remediation, row.remediation


def test_the_run_checks_handler_asks_for_the_columns_to_measure() -> None:
    """The Run checks handler builds its size-check columns with ``offerable=False``; the
    exclusion offer (the default) would drop a NOT NULL-domain column from the check."""
    import ast
    import inspect

    from dsql_migrator.ui import data_migration as dm

    tree = ast.parse(inspect.getsource(dm.build_data_migration_screen))
    calls = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", getattr(node.func, "attr", None)) == "lob_exclusion_candidates"
    ]
    assert calls, "the prerequisite size check no longer derives its columns here"
    for call in calls:
        flags = {kw.arg: kw.value for kw in call.keywords}
        assert "offerable" in flags and isinstance(flags["offerable"], ast.Constant) \
            and flags["offerable"].value is False, ast.unparse(call)


def test_an_exclusion_of_a_not_null_domain_column_is_refused() -> None:
    """A typed ``exclude`` rule for a column whose domain is NOT NULL was accepted with no
    warning, and every row then failed (23502): the overlay drops the column's own NOT NULL,
    not the domain's. The eligibility rule now refuses it (B5) everywhere it is read: the
    rule editor reports it blocked and never stores it, a saved entry holds the start
    before data moved, and a post-quarantine "Exclude column" never offers it."""
    from dsql_migrator.core.column_exclusion import (
        B5,
        IssueSeverity,
        build_exclusion_context,
        check_stored_exclusions,
        column_exclusion_verdict,
        effective_exclusions,
    )
    from dsql_migrator.core.exclusion_rules import resolve_exclusion_rules

    table = _not_null_docs()
    inventory = SourceInventory(tables=[table])
    ctx = build_exclusion_context(inventory)
    verdict = column_exclusion_verdict("app.docs", "doc", ctx)
    assert verdict.blocked
    assert [(f.code, f.message) for f in verdict.findings] == [(
        B5,
        "Its domain is NOT NULL: the domain refuses the NULL an excluded column gets, so "
        "every row would fail.",
    )]
    assert not column_exclusion_verdict("app.docs", "body", ctx).blocked

    res = resolve_exclusion_rules(
        "exclude app.docs.doc\nexclude app.docs.body",
        migratable=[table], source_type=SourceType.POSTGRES,
        effective_selection=[table.name],
        context_factory=lambda selected, focus: build_exclusion_context(
            inventory, selected_tables=selected, focus_tables=focus, warnings=True),
    )
    assert res.columns == {"app.docs": frozenset({"body"})}
    assert [(b.column, b.labels) for b in res.blocked] == [("doc", ("NOT NULL domain",))]

    stored = {"app.docs": ["doc"]}
    (before,) = check_stored_exclusions(stored, ctx, committed=False)
    assert before.severity is IssueSeverity.ERROR
    assert before.message.startswith("app.docs.doc cannot be excluded: Its domain is NOT NULL")
    (after,) = check_stored_exclusions(stored, ctx, committed=True)
    assert after.severity is IssueSeverity.WARNING
    assert after.message.startswith("app.docs.doc stays excluded, but: Its domain is NOT NULL")
    assert effective_exclusions(stored, ctx).columns == {"app.docs": frozenset({"doc"})}

    # A MySQL column, or a PostgreSQL one with no NOT NULL domain, is unaffected.
    plain = build_exclusion_context(SourceInventory(tables=[_docs(
        ColumnDef(name="notes", mysql_type="text", nullable=False))]))
    assert not column_exclusion_verdict("app.docs", "notes", plain).blocked


def test_the_post_quarantine_exclude_never_offers_a_not_null_domain_column() -> None:
    """The post-quarantine / dead-letter "Exclude column" routes read the OFFER, so they
    leave the column out as the popup does."""
    from types import SimpleNamespace

    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.data_migration._models import make_lob_candidates_for

    table = _not_null_docs()
    state = DataMigrationState()
    session = SimpleNamespace(source_config=SimpleNamespace(source_type=SourceType.POSTGRES))
    state._session = session
    lob_for = make_lob_candidates_for(SourceInventory(tables=[table]), session, state)
    assert [name for name, _type in lob_for("app.docs")] == ["body"]


def test_the_oversized_lob_advice_says_a_not_null_domain_column_cannot_be_excluded() -> None:
    """Evaluation and Schema Conversion advise "or exclude the column"; for a column whose
    domain is NOT NULL they now say it cannot be excluded, and for any other column the
    text is as before."""
    (doc,) = _lob_findings(_dom("doc", "app.req_doc", "jsonb", domain_not_null=True),
                           _dom("blob", "app.blobby", "bytea"))
    assert (
        "or exclude the column on the Data Migration step. A column whose domain is NOT NULL "
        "cannot be excluded (doc): the domain refuses the NULL an excluded column gets. To "
        "exclude one, change its type in Schema Conversion's target DDL to the type its "
        "domain is built on. For doc the limit applies"
    ) in doc.recommendation, doc.recommendation

    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_not_null_docs())
    (note,) = [w for w in result.warnings if "have no length limit" in w.message]
    assert (
        "or exclude the column on the Data Migration step. A column whose domain is NOT NULL "
        "cannot be excluded (doc): the domain refuses the NULL an excluded column gets. To "
        "exclude one, change its type in Schema Conversion's target DDL to the type its "
        "domain is built on. (For json/jsonb and text"
    ) in note.message, note.message

    (body,) = _lob_findings(_dom("body", "app.big_text", "text"))
    assert "cannot be excluded" not in body.recommendation
    plain = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        _docs(_dom("body", "app.big_text", "text")))
    (plain_note,) = [w for w in plain.warnings if "have no length limit" in w.message]
    assert "or exclude the column on the Data Migration step. (For json/jsonb" \
        in plain_note.message


@pytest.mark.parametrize("lang, needles", [
    ("en", {
        "13-excluding-tables-and-columns.md": (
            "| A PostgreSQL column whose domain, or a domain it is built on, is `NOT NULL` | "
            "NOT NULL domain | Excluding the column drops its own NOT NULL, not the domain's: "
            "the domain refuses the NULL, so every row would fail (23502). Change the column's "
            "type in Schema Conversion's target DDL to the type its domain is built on, and it "
            "can be excluded. |",
            "A column referenced by a foreign key, or one whose domain is `NOT NULL`, \"stays "
            "excluded, but: ...\".",
        ),
        "04-cdc-and-dsql-constraints.md": (
            "its *Oversized-LOB candidates* section lists the columns Evaluation flags "
            "`OVERSIZED_LOB`, except a key column or one whose domain is `NOT NULL`, which "
            "cannot be excluded ([§13.5](13-excluding-tables-and-columns.md#135-oversized-lob-"
            "candidates-and-check-sizes)).",
        ),
        "11-customer-faq.md": (
            "which lists the columns Evaluation flags `OVERSIZED_LOB` except a key column or "
            "one whose domain is `NOT NULL`, which cannot be excluded ([Chapter 13 §13.5]"
            "(13-excluding-tables-and-columns.md#135-oversized-lob-candidates-and-check-sizes));",
        ),
    }),
    ("ko", {
        "13-excluding-tables-and-columns.md": (
            "| domain(또는 그 domain이 기반으로 하는 domain)이 `NOT NULL`인 PostgreSQL 컬럼 | "
            "NOT NULL domain | 컬럼을 제외하면 컬럼 자신의 NOT NULL은 제거되지만 domain의 NOT "
            "NULL은 제거되지 않습니다: domain이 NULL을 거부하므로 모든 행이 실패합니다(23502). "
            "Schema Conversion의 타깃 DDL에서 컬럼 타입을 domain이 기반으로 하는 타입으로 바꾸면 "
            "제외할 수 있습니다. |",
            "외래 키가 참조하는 컬럼과 domain이 `NOT NULL`인 컬럼은 \"stays excluded, but: "
            "...\"로 보고됩니다.",
        ),
        "04-cdc-and-dsql-constraints.md": (
            "단, 제외할 수 없는 키 컬럼과 domain이 `NOT NULL`인 컬럼은 빠집니다([§13.5]"
            "(13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)).",
        ),
        "11-customer-faq.md": (
            "Evaluation이 `OVERSIZED_LOB`로 표시하는 컬럼을 보여 주고(단, 제외할 수 없는 키 "
            "컬럼과 domain이 `NOT NULL`인 컬럼은 빠집니다. [13장 §13.5]"
            "(13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes) 참고),",
        ),
    }),
    ("ja", {
        "13-excluding-tables-and-columns.md": (
            "| domain (またはその domain の基になっている domain) が `NOT NULL` の PostgreSQL 列 | "
            "NOT NULL domain | 列を除外すると列自身の NOT NULL は削除されますが、domain の NOT "
            "NULL は削除されません: domain が NULL を拒否するため、すべての行が失敗します "
            "(23502)。Schema Conversion のターゲット DDL で列の型を domain の基になっている型に"
            "変えると、除外できます。 |",
            "外部キーから参照される列と、domain が `NOT NULL` の列は「stays excluded, but: ...」"
            "です。",
        ),
        "04-cdc-and-dsql-constraints.md": (
            "ただし、除外できないキー列と domain が `NOT NULL` の列は除きます ([§13.5]"
            "(13-excluding-tables-and-columns.md#135-特大-lob-の候補と-check-sizes))。",
        ),
        "11-customer-faq.md": (
            "このセクションは Evaluation が `OVERSIZED_LOB` としてフラグ付けする列を示し "
            "(ただし、除外できないキー列と domain が `NOT NULL` の列は除きます。[第 13 章 §13.5]"
            "(13-excluding-tables-and-columns.md#135-特大-lob-の候補と-check-sizes) を参照)、",
        ),
    }),
])
def test_the_manual_says_a_not_null_domain_column_cannot_be_excluded(lang, needles) -> None:
    """Section 13.4 lists the refusal; 4.5 and FAQ Q24 no longer say the candidates are
    exactly the columns Evaluation flags (they leave out a key column and a NOT NULL-domain
    column) and point to 13.5."""
    root = Path(__file__).resolve().parents[1] / f"docs/manual/{lang}"
    for name, wanted in needles.items():
        page = re.sub(r"\s+", " ", (root / name).read_text(encoding="utf-8"))
        assert "same columns Evaluation flags" not in page
        for needle in wanted:
            assert needle in page, (lang, name, needle)


# ---------------------------------------------------------------------------
# Step 14, tests 9-13: a character varying with no length is created as text
# ---------------------------------------------------------------------------


def _varchars(*columns: ColumnDef) -> TableDef:
    return TableDef(
        name="app.notes",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False), *columns],
        primary_key=["id"],
    )


def _column_types(ddl: str) -> "dict[str, str]":
    import sqlglot
    from sqlglot import exp

    create = sqlglot.parse_one(ddl, read="postgres")
    return {
        column.name: column.args["kind"].sql(dialect="postgres")
        for column in create.find_all(exp.ColumnDef)
    }


def test_a_varchar_with_no_length_is_created_as_text() -> None:
    """Test 9: Aurora DSQL caps a bare varchar's value at 65,535 bytes and a text's at
    1 MiB, so a bare character varying (either spelling) is created as text. A declared
    length, an array, a bare bpchar and a domain over a bare varchar keep their type."""
    from dsql_migrator.core.converter_postgres import _ddl_column_type, pg_is_unbounded_varchar

    table = _varchars(
        ColumnDef(name="notes", mysql_type="character varying"),
        ColumnDef(name="slug", mysql_type="varchar"),
        ColumnDef(name="code", mysql_type="character varying(20)"),
        ColumnDef(name="tags", mysql_type="character varying[]"),
        ColumnDef(name="pad", mysql_type="bpchar"),
        _dom("dvc", "app.dvc", "character varying"),
    )
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert _column_types(result.target_ddl) == {
        "id": "BIGINT", "notes": "TEXT", "slug": "TEXT", "code": "VARCHAR(20)",
        "tags": "JSONB", "pad": "BPCHAR", "dvc": "app.dvc",
    }, result.target_ddl
    assert [t for t in ("character varying", "varchar", " Character  Varying ")
            if pg_is_unbounded_varchar(t)] == ["character varying", "varchar",
                                               " Character  Varying "]
    assert not any(pg_is_unbounded_varchar(t) for t in (
        "character varying(20)", "varchar(20)", "character varying[]", "bpchar", "text",
        "app.dvc", ""))
    assert _ddl_column_type("character varying(70000)") == "text"  # the clamp, unchanged
    assert _ddl_column_type("character varying(20)") == "character varying(20)"


def test_one_review_free_note_per_table_names_every_bare_varchar_column() -> None:
    """Test 10: one RECOMMENDATION per table (no column of its own) names the bare varchar
    columns and why they are text; it does not raise the table's grade."""
    from dsql_migrator.core.converter import loss_severity

    table = _varchars(
        ColumnDef(name="notes", mysql_type="character varying"),
        ColumnDef(name="code", mysql_type="character varying(20)"),
        ColumnDef(name="slug", mysql_type="varchar"),
        _dom("dvc", "app.dvc", "character varying"),
    )
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    (note,) = [w for w in result.warnings if "with no length" in w.message]
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    assert note.classification is Classification.MANUAL
    assert note.column_name is None and note.object_name == "app.notes"
    assert note.message == (
        "Columns (notes, slug) are character varying with no length, which Aurora DSQL caps "
        "at 65,535 bytes per value; they are created as text, which PostgreSQL treats the same "
        "way and Aurora DSQL accepts up to 1 MiB, so a longer value the source holds is not "
        "quarantined by Full Load or dead-lettered by CDC. Queries see no difference, but a "
        "tool that reads the column type back (information_schema, an ORM's schema dump) "
        "reports text, and a PL/pgSQL function that returns the column with RETURN QUERY as a "
        "character varying result needs a ::varchar cast (or a text result)."
    )

    only = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        _varchars(ColumnDef(name="notes", mysql_type="character varying"),
                  ColumnDef(name="slug", mysql_type="varchar"))
    )
    assert loss_severity(only.warnings) is Classification.AUTO, only.warnings
    none = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        _varchars(ColumnDef(name="code", mysql_type="character varying(20)"),
                  _dom("dvc", "app.dvc", "character varying"))
    )
    assert not [w for w in none.warnings if "with no length" in w.message]


def test_the_oversized_lob_finding_gives_a_bare_varchar_texts_limit() -> None:
    """Test 11: a bare varchar is created as text, so its OVERSIZED_LOB limit is 1 MiB (it
    said 65,535 bytes) and the label says so; a domain over one keeps 65,535 bytes."""
    (finding,) = _lob_findings(
        ColumnDef(name="notes", mysql_type="character varying"),
        ColumnDef(name="slug", mysql_type="varchar"),
        _dom("dvc", "app.dvc", "character varying"),
    )
    assert finding.note_kind is ConversionNoteKind.RECOMMENDATION
    assert "notes (character varying, created as text, limit 1 MiB)" in finding.risk, \
        finding.risk
    assert "slug (varchar, created as text, limit 1 MiB)" in finding.risk
    assert ("dvc (app.dvc, a domain over character varying, limit 65,535 bytes, or 1 MiB if you "
            "create the domain over text)") in finding.risk
    assert "For dvc, notes, slug the limit applies to the COMPRESSED size" \
        in finding.recommendation


def test_fix_target_schema_adds_a_bare_varchar_as_text() -> None:
    """Test 12: Fix target schema adds such a column as Schema Conversion creates it."""
    from dsql_migrator.core.cdc_schema_evolve import _resolve_target_type, plan_add_columns

    for spelling in ("character varying", "varchar"):
        target, warning, skip = _resolve_target_type(spelling, SourceType.POSTGRES)
        assert (target, skip) == ("text", None)
        assert warning == (
            "Added as text, as Schema Conversion creates a character varying with no length: "
            "Aurora DSQL caps such a varchar at 65,535 bytes per value and accepts up to 1 MiB "
            "in a text, which PostgreSQL treats the same way. A tool that reads the column "
            "type back reports text, and a PL/pgSQL function that returns the column with "
            "RETURN QUERY as a character varying result needs a ::varchar cast (or a text "
            "result)."), warning
    assert _resolve_target_type("character varying(20)", SourceType.POSTGRES) == (
        "character varying(20)", None, None)
    (step,) = plan_add_columns(
        "app.notes", [("memo", "character varying")], ["id"], source_type=SourceType.POSTGRES
    ).steps
    assert step.ddl == 'ALTER TABLE "app"."notes" ADD COLUMN "memo" text'
    # Step 14 review follow-up: the note changes no value or behaviour of the column, so the
    # dialog shows it as info; a real change (an ENUM added without its CHECK) is not.
    assert step.informational is True
    (enum,) = plan_add_columns(
        "app.notes", [("status", "enum('a','b')")], ["id"], source_type=SourceType.MYSQL
    ).steps
    assert enum.warning and enum.informational is False


def test_the_data_path_reads_a_bare_varchar_into_its_text_column_unchanged() -> None:
    """Test 13: pins that must not change. Full Load reads the column as text with the key's
    ORDER BY on the native column, Validation renders it plain, and the size check's limit
    is text's with the applied DDL and the source type's without one (a target the user
    created); the exclusion popup's limit follows the applied DDL the same way."""
    from dsql_migrator.core.exporter import keyset_stream
    from dsql_migrator.core.prerequisites import check_source_value_size
    from dsql_migrator.core.source_dialect import dialect_for
    from dsql_migrator.core.validation_sql import _checksum_kind
    from dsql_migrator.ui.data_migration import _exclusion_dialog as dialog

    keyed = TableDef(
        name="app.tags",
        columns=[ColumnDef(name="tag", mysql_type="character varying", nullable=False),
                 ColumnDef(name="notes", mysql_type="character varying")],
        primary_key=["tag"],
    )
    applied = _column_types(
        SchemaConverter(source_type=SourceType.POSTGRES).convert_table(keyed).target_ddl)
    assert applied == {"tag": "TEXT", "notes": "TEXT"}
    statements: list[str] = []

    class _Result:
        def mappings(self):
            return iter(())

    class _Connection:
        def execute(self, statement, *args, **kwargs):
            statements.append(str(statement))
            return _Result()

    list(keyset_stream(_Connection(), keyed, dialect=dialect_for(SourceType.POSTGRES),
                       target_types={"tag": "text", "notes": "text"}))
    assert statements[0].startswith(
        'SELECT CAST("tag" AS text) AS "tag", CAST("notes" AS text) AS "notes" '
        'FROM "app"."tags" ORDER BY "app"."tags"."tag" LIMIT'), statements[0]

    notes = keyed.columns[1]
    assert _checksum_kind(notes.model_copy(update={"target_type": "text"}), True) == "plain"
    assert _checksum_kind(notes, True) == "plain"

    with_ddl = check_source_value_size(keyed, ["notes"], {"notes": False},
                                       limit_types={"notes": "text"})
    without = check_source_value_size(keyed, ["notes"], {"notes": False})
    assert with_ddl.measured_limits == {"notes": 1048576}
    assert without.measured_limits == {"notes": 65535}

    table = _docs(ColumnDef(name="notes", mysql_type="character varying"))
    for applied_ddl, limit in ((True, 1048576), (False, 65535)):
        _ctx, inventory, inputs, _resolution = _pg_popup(table, applied_ddl=applied_ddl)
        assert dialog._current_value_limit(inventory, inputs, "app.docs", "notes") == limit


# ---------------------------------------------------------------------------
# Step 14 review follow-up: the Fix target schema note's tone and the manual's summaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("pg, column, source_type, target, tone", [
    (True, "memo", "character varying", "text", "info"),
    (False, "status", "enum('a','b')", "TEXT", "warning"),
])
def test_fix_target_schema_shows_a_bare_varchar_note_as_info(
    monkeypatch, pg, column, source_type, target, tone
) -> None:
    """A bare varchar added as text is a fact to know (no value or behaviour changes), so
    the dialog shows its note as info, as Schema Conversion's note is Review-free; a real
    change, an ENUM added without its CHECK, stays a warning."""
    from tests.test_ui_data_migration import (
        _g2_fake_nicegui,
        _g2_logged,
        _g2_session,
        _g2_tones,
        _g4_state,
        _g4_stub_fix_dialog,
        _g4_target_config,
        _g6_open,
        _g6_statements,
    )

    _g2_fake_nicegui(monkeypatch)
    _g2_logged(monkeypatch)
    tones = _g2_tones(monkeypatch)
    session = _g2_session(pg=pg)
    session.set_target(_g4_target_config())
    state = _g4_state(session, pg=pg)
    _g4_stub_fix_dialog(
        monkeypatch, source_columns=[("id", "integer" if pg else "int"), (column, source_type)],
        added={column},
    )
    ui = _g6_open(session, state)
    assert _g6_statements(ui) == [f'ALTER TABLE "app"."orders" ADD COLUMN "{column}" {target}']
    (note,) = [n for n in tones if n[1] == f"{column} ({source_type})"]
    assert note[0] == tone, note


_SUMMARY_PINS = {
    "en": (
        "A `varchar` with no length is created as `text`, which holds longer values on Aurora "
        "DSQL. |",
        "| `numeric` with no precision, every type changed because Aurora DSQL lacks it, ",
        "A `varchar` with no length is also created as `text`, and stays AUTO: PostgreSQL "
        "treats the two the same way, and Aurora DSQL holds a longer value in a `text`.",
    ),
    "ko": (
        "길이 없는 `varchar`는 `text`로 생성되며, Aurora DSQL에서는 `text`가 더 긴 값을 "
        "담습니다. |",
        "| 정밀도 없는 `numeric`, Aurora DSQL에 없어서 바뀌는 모든 타입, ",
        "길이 없는 `varchar`도 `text`로 생성되며 AUTO로 남습니다: PostgreSQL은 둘을 똑같이 "
        "다루고, Aurora DSQL에서는 `text`가 더 긴 값을 담습니다.",
    ),
    "ja": (
        "長さのない `varchar` は `text` として作成され、Aurora DSQL ではより長い値を保持"
        "できます。 |",
        "| 精度のない `numeric`、Aurora DSQL にないために変更されるすべての型、",
        "長さのない `varchar` も `text` として作成され、AUTO のままです: PostgreSQL はこの 2 "
        "つを同じように扱い、Aurora DSQL では `text` のほうが長い値を保持できます。",
    ),
}
_STALE_SUMMARY = {
    "en": "every changed type", "ko": "바뀌는 모든 타입,", "ja": "変更されるすべての型、",
}
_FAQ_PINS = {
    "en": "the types Aurora DSQL supports carry over **verbatim**, except a `character "
          "varying` with no length, which is created as `text` (Aurora DSQL caps such a "
          "`varchar` at 65,535 bytes per value, a `text` at 1 MiB).",
    "ko": "Aurora DSQL이 지원하는 타입은 **그대로** 넘어갑니다. 단, 길이 없는 `character "
          "varying`은 `text`로 생성됩니다(Aurora DSQL은 그런 `varchar`의 값을 65,535바이트까지, "
          "`text`의 값을 1 MiB까지 받습니다).",
    "ja": "Aurora DSQL がサポートする型は **そのまま** 引き継がれます。ただし、長さのない "
          "`character varying` は `text` として作成されます (Aurora DSQL はそのような `varchar` "
          "の値を 65,535 バイトまで、`text` の値を 1 MiB までに制限します)。",
}
_ROW_ROUTINE_PINS = {
    "en": "and a PL/pgSQL function that returns the column with `RETURN QUERY` as a `varchar` "
          "result needs a `::varchar` cast.",
    "ko": "이 컬럼을 `RETURN QUERY`로 반환하면서 결과 타입이 `varchar`인 PL/pgSQL 함수에는 "
          "`::varchar` 캐스트가 필요합니다.",
    "ja": "この列を `RETURN QUERY` で `varchar` の結果として返す PL/pgSQL 関数には "
          "`::varchar` のキャストが必要です。",
}


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_the_manuals_summaries_say_a_bare_varchar_is_created_as_text(lang) -> None:
    """Chapter 2's summary table and the 2.3 PostgreSQL intro said only a type Aurora DSQL
    lacks is changed and that every changed type is Review needed, and FAQ Q19 that every
    type Aurora DSQL supports carries over verbatim; a bare varchar is now created as text
    and graded AUTO. The 2.3 row names the PL/pgSQL RETURN QUERY cast."""
    root = Path(__file__).resolve().parents[1] / f"docs/manual/{lang}"

    def page(name: str) -> str:
        return re.sub(r"\s+", " ", (root / name).read_text(encoding="utf-8"))

    chapter = page("02-evaluation-and-schema-conversion.md")
    for needle in (*_SUMMARY_PINS[lang], _ROW_ROUTINE_PINS[lang]):
        assert needle in chapter, (lang, needle)
    assert _STALE_SUMMARY[lang] not in chapter.replace(_SUMMARY_PINS[lang][1], ""), lang
    assert _FAQ_PINS[lang] in page("11-customer-faq.md"), lang


# ---------------------------------------------------------------------------
# Final review follow-up: the NOT NULL-domain refusal (B5), the exclusion offer and the
# size check's advice follow the applied DDL. The column's domain note advises replacing the
# domain with the type it is built on; once the applied DDL does so, the target column has no
# domain to refuse the NULL, and excluding it only drops the column's own NOT NULL. Every
# one of the three read the source inventory only, so the column stayed unexcludable.
# ---------------------------------------------------------------------------

_RETYPED_DDL = (
    'CREATE TABLE "app"."docs" ("id" BIGINT NOT NULL, "body" app.big_text, '
    '"doc" JSONB NOT NULL, PRIMARY KEY ("id"))'
)


def _applied(ddl: str) -> dict:
    from types import SimpleNamespace

    return {"app.docs": SimpleNamespace(target_ddl=ddl)}


@pytest.mark.parametrize("applied, blocked", [
    ("", True),  # no applied DDL: the source's domain decides
    ("app.req_doc", True),
    ('"app"."req_doc"', True),  # quoted, as parse_target_column_types keeps it
    ("APP.REQ_DOC", True),
    ("req_doc", True),  # unqualified
    ("app.inner_doc", True),  # a domain it is built on
    ("jsonb", False),  # the type its domains are built on
    ("text", False),
])
def test_not_null_domain_blocks_follows_the_applied_type(applied: str, blocked: bool) -> None:
    from dsql_migrator.core.column_exclusion import not_null_domain_blocks

    column = _dom("doc", "app.req_doc", "jsonb", inner_domains=("app.inner_doc",),
                  domain_not_null=True)
    assert not_null_domain_blocks(column, applied) is blocked
    # A column with no NOT NULL domain never blocks.
    assert not not_null_domain_blocks(_dom("doc", "app.req_doc", "jsonb"), applied)
    assert not not_null_domain_blocks(None, applied)


def test_an_exclusion_of_a_retyped_not_null_domain_column_is_allowed() -> None:
    """FAILS WITHOUT THE FIX: the verdict read ``domain_not_null`` from the source and
    refused (B5) a column whose applied type is the domain's base type."""
    from dsql_migrator.core.column_exclusion import (
        B5,
        build_exclusion_context,
        check_stored_exclusions,
        column_exclusion_verdict,
    )
    from dsql_migrator.core.exclusion_rules import resolve_exclusion_rules

    table = _not_null_docs()
    inventory = SourceInventory(tables=[table])
    retyped = build_exclusion_context(inventory, _applied(_RETYPED_DDL))
    assert not column_exclusion_verdict("app.docs", "doc", retyped).blocked
    assert not check_stored_exclusions({"app.docs": ["doc"]}, retyped, committed=False)
    res = resolve_exclusion_rules(
        "exclude app.docs.doc",
        migratable=[table], source_type=SourceType.POSTGRES,
        effective_selection=[table.name],
        context_factory=lambda selected, focus: build_exclusion_context(
            inventory, _applied(_RETYPED_DDL), selected_tables=selected, focus_tables=focus,
            warnings=True),
    )
    assert res.columns == {"app.docs": frozenset({"doc"})} and not res.blocked

    # The DDL Schema Conversion generates keeps the domain: still refused.
    generated = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert '"doc" app.req_doc' in generated.target_ddl, generated.target_ddl
    kept = build_exclusion_context(inventory, {"app.docs": generated})
    assert [f.code for f in column_exclusion_verdict("app.docs", "doc", kept).findings] == [B5]
    # Outside the focus there is no applied type, so the source's domain decides.
    unfocused = build_exclusion_context(inventory, _applied(_RETYPED_DDL), focus_tables=[])
    assert column_exclusion_verdict("app.docs", "doc", unfocused).blocked


def test_the_offer_lists_a_retyped_not_null_domain_column() -> None:
    """FAILS WITHOUT THE FIX: the popup's candidates left the column out whatever the
    applied DDL said."""
    from types import SimpleNamespace

    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.data_migration._models import make_lob_candidates_for

    table = _not_null_docs()
    inventory = SourceInventory(tables=[table])
    (offer,) = lob_exclusion_candidates(
        inventory, source_type=SourceType.POSTGRES, applied=_applied(_RETYPED_DDL))
    assert offer.columns == ("body", "doc")
    generated = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    (kept,) = lob_exclusion_candidates(
        inventory, source_type=SourceType.POSTGRES, applied={"app.docs": generated})
    assert kept.columns == ("body",)

    # The post-quarantine "Exclude column" reads the applied conversion the render recorded.
    state = DataMigrationState()
    state._session = SimpleNamespace(
        source_config=SimpleNamespace(source_type=SourceType.POSTGRES))
    state.set_applied_conversions(_applied(_RETYPED_DDL), preserve_foreign_keys=True)
    lob_for = make_lob_candidates_for(inventory, state._session, state)
    assert [name for name, _type in lob_for("app.docs")] == ["body", "doc"]


def test_the_size_check_advice_leaves_out_a_retyped_not_null_domain_column() -> None:
    """FAILS WITHOUT THE FIX: the advice said the column cannot be excluded although its
    applied type (the limit type the Run checks handler passes) is jsonb."""
    from dsql_migrator.core.prerequisites import check_source_value_size

    table = _not_null_docs()
    retyped = check_source_value_size(table, ["doc"], {"doc": True}, limit_types={"doc": "jsonb"})
    assert "cannot be excluded" not in retyped.remediation, retyped.remediation
    kept = check_source_value_size(
        table, ["doc"], {"doc": True}, limit_types={"doc": "app.req_doc"})
    assert "cannot be excluded (`doc`)" in kept.remediation, kept.remediation
