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
    assert "dvc (app.dvc, a domain over character varying, limit 65,535 bytes)" in dvc.risk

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
        "Columns (body (app.big_text, a domain over text), blob (app.blobby, a domain over "
        "bytea)) have no length limit"
    ), both.message
    assert note(_dom("body", "app.big_text", "text")).kind is ConversionNoteKind.RECOMMENDATION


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
            "limits to a fixed set of literals is not listed, nor is a column whose domain is "
            "`NOT NULL`: excluding it would make every row fail, because the domain still "
            "refuses the NULL.")),
    ("ko", ("크기 확인(`OVERSIZED_LOB`)은 기본 타입을 따릅니다: `text`, `bytea`, `json`, "
            "`jsonb`를 기반으로 한 domain은 그 타입과 똑같이 표시됩니다.",
            "`bpchar`), 또는 이들 중 하나를 기반으로 한 domain. CHECK가 고정된 리터럴 집합으로 "
            "제한하는 컬럼은 나열하지 않으며, domain이 `NOT NULL`인 컬럼도 나열하지 않습니다: "
            "제외해도 domain이 여전히 NULL을 거부하므로 모든 행이 실패합니다.")),
    ("ja", ("サイズの確認 (`OVERSIZED_LOB`) は基本型に従います: `text`、`bytea`、`json`、"
            "`jsonb` を基にした domain は、その型と同じようにフラグ付けされます。",
            "またはこれらのいずれかを基にした domain。CHECK によって固定のリテラル集合に制限され"
            "ている列は一覧されません。domain が `NOT NULL` の列も一覧されません: 除外しても "
            "domain が NULL を拒否するため、すべての行が失敗します。")),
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
