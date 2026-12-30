# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL CDC: an UPDATE that leaves a large (out-of-line) value unchanged does not carry it.

The bundled connector looks the value up again only for some types. For most arrays and for
PostGIS columns the change arrives without it, so CDC writes NULL over the value the Full Load
copied, and on a NOT NULL column the source connector stops. The sink knows the marker of a
``bytea`` and a ``uuid[]`` and leaves the column out: a NOT NULL column refuses that, and the new
row that an UPDATE of the primary key makes has NULL there.
Checked against the bundled Debezium 2.7.4 classes: which types are looked up again, that a
domain over an array never is, the exception on a NOT NULL column, and that every value arrives
under REPLICA IDENTITY FULL.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
import sqlglot

from dsql_migrator.core.models import ColumnDef, PrerequisiteStatus, TableDef
from dsql_migrator.core.prerequisites_postgres import (
    PostgresCdcFacts,
    UNCARRYABLE_COLUMN_ARRIVES_NULL,
    UncarryableCdcColumn,
    UnchangedLargeValueColumn,
    check_columns_replicable,
    left_out_when_unchanged,
    looked_up_when_unchanged,
    loses_unchanged_large_value,
)
from dsql_migrator.core.source_dialect.postgres import (
    PostgresSourceDialect,
    _PG_CDC_UNCHANGED_LARGE_VALUES_SQL,
    _pg_kept_outside_sql,
)

_FULL = 'ALTER TABLE "app"."items" REPLICA IDENTITY FULL'


# --- which types ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "element", ["text", "varchar", "json", "jsonb", "int4", "int8", "date"]
)
def test_the_array_types_the_connector_looks_up_again_are_not_reported(element) -> None:
    assert not loses_unchanged_large_value(is_array=True, base_type_name=element)


@pytest.mark.parametrize(
    "element",
    ["float4", "float8", "numeric", "int2", "bool", "timestamp", "timestamptz", "time",
     "inet", "bpchar", "mood", "geometry"],
)
def test_every_other_array_type_is_reported(element) -> None:
    assert loses_unchanged_large_value(is_array=True, base_type_name=element)


@pytest.mark.parametrize("kind", [("uuid", True), ("bytea", False)])
def test_a_type_that_the_sink_leaves_out_is_reported(kind) -> None:
    # Aurora DSQL keeps the value of the row, but a new row (an UPDATE of the key) has none, and
    # a NOT NULL column refuses the change.
    asked = dict(base_type_name=kind[0], is_array=kind[1])
    assert left_out_when_unchanged(**asked) and loses_unchanged_large_value(**asked)


def test_a_domain_over_an_array_is_reported_whatever_the_array_holds() -> None:
    # The connector recognises the array types by name, and a domain has its own.
    for element in ("text", "uuid"):
        asked = dict(is_array=True, base_type_name=element, domain=True)
        assert loses_unchanged_large_value(**asked) and not left_out_when_unchanged(**asked)


@pytest.mark.parametrize("base", ["geometry", "geography"])
def test_postgis_columns_are_reported(base) -> None:
    assert loses_unchanged_large_value(is_array=False, base_type_name=base)


@pytest.mark.parametrize("base", ["text", "varchar", "jsonb", "xml", "hstore", "citext"])
def test_a_scalar_the_connector_looks_up_again_is_not_reported(base) -> None:
    assert not loses_unchanged_large_value(is_array=False, base_type_name=base)


def test_a_look_up_that_fails_leaves_out_every_type_that_is_looked_up() -> None:
    # Its SELECT for the row names a column that the source does not have, or compares a key of
    # a type that it cannot bind.
    for base, is_array in (
        ("text", False), ("jsonb", False), ("xml", False), ("text", True), ("int4", True)
    ):
        asked = dict(is_array=is_array, base_type_name=base, look_up_fails=True)
        assert left_out_when_unchanged(**asked) and loses_unchanged_large_value(**asked)
    for base, is_array in (("int4", False), ("numeric", False), ("float4", True)):
        assert not left_out_when_unchanged(
            is_array=is_array, base_type_name=base, look_up_fails=True
        )


def test_only_a_type_that_the_connector_looks_up_makes_its_name_matter() -> None:
    # A bytea, numeric or real[] column is in no look-up, so its name cannot fail one.
    for base, is_array in (("text", False), ("xml", False), ("text", True)):
        assert looked_up_when_unchanged(is_array=is_array, base_type_name=base)
    for base, is_array in (("bytea", False), ("numeric", False), ("float4", True), ("uuid", True)):
        assert not looked_up_when_unchanged(is_array=is_array, base_type_name=base)
    assert not looked_up_when_unchanged(is_array=True, base_type_name="text", domain=True)


# --- the probe -------------------------------------------------------------------------------


class _Rows:
    def __init__(self, rows=()) -> None:
        self._rows = list(rows)

    def fetchall(self):
        return self._rows

    def scalar(self):
        return None

    def first(self):
        return self._rows[0] if self._rows else None


class _Source:
    """Answers the catalog read with ``columns`` and each sample read with ``sampled``.
    ``key_unread``: the connector cannot look a row of the table up by its primary key;
    ``from_v63``: one before v63 cannot, by a bit varying one or by one named in quotes."""

    def __init__(
        self, columns=(), sampled=(), fail_sample=False, key_unread=False, from_v63=False
    ) -> None:
        self.columns = [(*c, key_unread or from_v63, from_v63) for c in columns]
        self.sampled, self.fail_sample = sampled, fail_sample
        self.statements: list[str] = []

    def rollback(self) -> None:
        self.statements.append("ROLLBACK")

    def execute(self, statement, params=None):
        sql = str(statement)
        self.statements.append(sql)
        if "reltoastrelid" in sql:
            return _Rows(self.columns)
        if "pg_column_size" in sql:
            if self.fail_sample:
                raise RuntimeError("canceling statement due to statement timeout")
            return _Rows([self.sampled])
        return _Rows()

    def index(self, needle: str) -> int:
        return next(i for i, s in enumerate(self.statements) if needle in s)


_STORED = ["id", "n", "a", "b"]
# qname, column, declared type, domain, is_array, base name, not_null, moved out, relkind,
# every stored column of the table
_NULLABLE = ("app.items", "embedding", "real[]", False, True, "float4", False, True, "r", _STORED)
_NOT_NULL = (
    "app.items", "scores", "double precision[]", False, True, "float8", True, True, "r", _STORED
)
_UUIDS = ("app.items", "refs", "uuid[]", False, True, "uuid", True, True, "r", _STORED)
_HASH = ("app.items", "hash", "bytea", False, False, "bytea", True, True, "r", _STORED)
_TAGS = ("app.items", "tags", "text[]", False, True, "text", True, True, "r", _STORED)
_BODY = ("app.items", "body", "text", False, False, "text", False, True, "r", _STORED)
_DOC = ("app.items", "doc", "bytea", False, False, "bytea", False, True, "r", _STORED)
_NAME = ("app.items", "이름", "text", False, False, "text", False, True, "r", _STORED)
_PRICE = ("app.items", "값", "numeric(10,2)", False, False, "numeric", False, False, "r", _STORED)


def _probe(source: _Source) -> PostgresCdcFacts:
    return PostgresSourceDialect().probe_cdc_prerequisites(source, ["app.items"])


def test_the_probe_reports_the_affected_columns_of_a_table_with_out_of_line_values() -> None:
    source = _Source([_NULLABLE, _TAGS, _UUIDS, _DOC], sampled=(True,))
    assert _probe(source).unchanged_large_values == {
        "app.items": (
            UnchangedLargeValueColumn(column="embedding", declared_type="real[]"),
            UnchangedLargeValueColumn(
                column="refs", declared_type="uuid[]", nullable=False, left_out=True, stored=True
            ),
            UnchangedLargeValueColumn(column="doc", declared_type="bytea", left_out=True),
        )
    }
    # Only the NOT NULL column is looked at: a nullable one is reported whatever it holds.
    (sample,) = [s for s in source.statements if "pg_column_size" in s]
    assert sample.count("bool_or") == 1 and 'pg_column_size("refs") AS c0' in sample


def test_nothing_is_read_from_a_table_with_nullable_columns_alone() -> None:
    source = _Source([_NULLABLE, _DOC])
    assert len(_probe(source).unchanged_large_values["app.items"]) == 2
    assert not any("pg_column_size" in s for s in source.statements)


@pytest.mark.parametrize("found", [True, False, None])
def test_a_column_whose_update_is_refused_is_looked_at_for_such_a_value(found) -> None:
    # A password hash beside a large JSON column: only the JSON value is outside the row.
    source = _Source([_HASH], sampled=(found,))
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert column.refused and column.stored is bool(found)
    assert column.none_found is not bool(found)
    sample = source.statements[source.index("pg_column_size")]
    assert 'FROM ONLY "app"."items" LIMIT 1000' in sample
    # Its own size says it only with those of the rest of the row.
    for name in _STORED:
        assert f'pg_catalog.pg_column_size("{name}")' in sample
    # The table may be busy, or not readable.
    (column,) = _probe(_Source([_HASH], fail_sample=True)).unchanged_large_values["app.items"]
    assert column.refused and column.stored is None and not column.none_found


def test_the_sizes_decide_whether_a_value_is_outside_the_row() -> None:
    sql = _pg_kept_outside_sql(
        'ONLY "app"."items"', [('"hash"', ()), ('"body"', ('"이름"', '"메모"'))],
        ['"id"', '"hash"', '"body"', '"이름"', '"메모"'], 1000,
    )
    tree = sqlglot.parse_one(sql, read="postgres")
    assert len(tree.expressions) == 2
    alone, both = (e.sql(dialect="postgres") for e in tree.expressions)
    assert alone == "BOOL_OR(s.c0 >= s.edge)"
    # The look-up fails only for a row that has such a value in both columns.
    assert both == "BOOL_OR(s.c1 >= s.edge AND GREATEST(s.c2, s.c3) >= s.edge)"


@pytest.mark.parametrize("found", [True, False, None])
def test_only_a_not_null_column_is_sampled_for_a_stored_large_value(found) -> None:
    source = _Source([_NULLABLE, _NOT_NULL], sampled=(found,))
    columns = _probe(source).unchanged_large_values["app.items"]
    assert [(c.column, c.stored) for c in columns] == [
        ("embedding", None), ("scores", bool(found)),
    ]
    sample = source.statements[source.index("pg_column_size")]
    # Bounded: the first rows only, the table's own rows only, and under a time limit that
    # ends with its transaction. pg_column_size reads no out-of-line value.
    assert 'FROM ONLY "app"."items" LIMIT 1000' in sample
    assert '"scores"' in sample and "embedding" not in sample
    for read in ("reltoastrelid", "pg_column_size"):
        at = source.index(read)
        assert source.statements[at - 2] == "ROLLBACK"
        assert source.statements[at - 1].startswith("SET LOCAL statement_timeout")
        assert source.statements[at + 1] == "ROLLBACK"


def test_a_partitioned_table_is_sampled_with_its_partitions() -> None:
    source = _Source([(*_NOT_NULL[:8], "p", _STORED)], sampled=(True,))
    assert _probe(source).unchanged_large_values["app.items"][0].stored
    assert 'FROM "app"."items" LIMIT 1000' in source.statements[source.index("pg_column_size")]


def test_a_sample_that_times_out_leaves_the_column_unproven() -> None:
    source = _Source([_NOT_NULL], fail_sample=True)
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert not column.nullable and not column.stored


def test_a_column_kept_in_the_row_when_it_fits_is_not_taken_as_proof() -> None:
    # STORAGE MAIN keeps a value of several KB inside the row, so its size proves nothing.
    source = _Source([(*_NOT_NULL[:7], False, "r", _STORED)], sampled=(True,))
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert not column.stored
    assert not any("pg_column_size" in s for s in source.statements)


def test_the_probe_reports_a_looked_up_type_beside_a_name_the_connector_misreads() -> None:
    source = _Source([_TAGS, _NAME, _BODY], sampled=(True, True, True))
    columns = {c.column: c for c in _probe(source).unchanged_large_values["app.items"]}
    assert list(columns) == ["tags", "이름", "body"]
    assert columns["tags"].refused and not columns["tags"].stops_connector
    assert columns["body"].lost_on_key_change
    sample = source.statements[source.index("pg_column_size")]
    # The misread column needs a large value too, in the same row.
    assert "bool_or(s.c0 >= s.edge AND greatest(s.c1) >= s.edge)" in sample
    assert "bool_or(s.c1 >= s.edge)," in sample


def test_a_looked_up_type_is_not_reported_when_no_row_has_two_such_values() -> None:
    # "이름" is a short name and "body" a large text: every UPDATE carries both.
    source = _Source([_TAGS, _NAME, _BODY, _HASH], sampled=(False, None, False, False))
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert column.column == "hash" and column.none_found
    # Not known: named all the same.
    source = _Source([_TAGS, _NAME], fail_sample=True)
    assert [c.stored for c in _probe(source).unchanged_large_values["app.items"]] == [None, None]


@pytest.mark.parametrize(
    "misread", [_PRICE, (*_DOC[:1], "문서", *_DOC[2:]), (*_NULLABLE[:1], "벡터", *_NULLABLE[2:])]
)
def test_a_misread_name_of_a_type_that_is_not_looked_up_affects_no_other_column(misread) -> None:
    source = _Source([_TAGS, misread, _BODY], sampled=(True, True))
    reported = _probe(source).unchanged_large_values.get("app.items", ())
    assert [c.column for c in reported] == ([] if misread is _PRICE else [misread[1]])
    assert not any("pg_column_size" in s for s in source.statements)


def test_every_looked_up_type_counts_when_the_connector_cannot_compare_the_key() -> None:
    source = _Source([_TAGS, _BODY, _NULLABLE], sampled=(True, True), key_unread=True)
    columns = {c.column: c for c in _probe(source).unchanged_large_values["app.items"]}
    assert list(columns) == ["tags", "body", "embedding"]
    assert columns["tags"].refused and columns["tags"].stored
    assert columns["body"].lost_on_key_change and columns["body"].stored
    assert not columns["embedding"].left_out
    # Its own large value is enough, also beside a name that the connector misreads.
    source = _Source([_TAGS, _NAME, _BODY], sampled=(True, True, True), key_unread=True)
    _probe(source)
    assert "greatest(" not in source.statements[source.index("pg_column_size")]


def test_a_looked_up_type_without_a_large_value_is_not_reported() -> None:
    # A short text beside a large bytea: every UPDATE carries the text.
    source = _Source([_TAGS, _BODY, _DOC], sampled=(False, None), key_unread=True)
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert column.column == "doc"


_BIT_KEYED = TableDef(
    name="app.items", primary_key=["id", "flags"],
    columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
             ColumnDef(name="flags", mysql_type="bit varying(8)", nullable=False),
             ColumnDef(name="body", mysql_type="text"), ColumnDef(name="doc", mysql_type="bytea")],
)


@pytest.mark.parametrize("held, plugin_tier, named", [
    (None, "v63", ["doc"]), ("TEXT", "v63", ["doc"]), ("VARCHAR(8)", "v63", ["doc"]),
    # Sent as bytes, which the look-up cannot compare with the key.
    ("INTEGER", "v63", ["body", "doc"]), (None, "v62", ["body", "doc"]),
])
def test_a_bit_varying_key_costs_a_large_value_unless_it_is_sent_as_text(
    held, plugin_tier, named
) -> None:
    facts = _probe(_Source([_BODY, _DOC], sampled=(True,), from_v63=True))
    assert [c.column for c in facts.unchanged_large_values["app.items"]] == ["body", "doc"]
    ddl = held and (
        f'CREATE TABLE "app"."items" ("id" BIGINT, "flags" {held}, "body" TEXT, "doc" BYTEA)')
    row = check_columns_replicable(
        _BIT_KEYED, replace(facts, cdc_uncarryable_columns={}), applied_ddl=ddl or "",
        plugin_tier=plugin_tier)
    kept = "Aurora DSQL keeps the value, unless the UPDATE changes the primary key"
    assert kept in row.detail
    assert [name for name in ("body", "doc") if f"`{name}` (" in row.detail] == named


@pytest.mark.parametrize("held, status", [("TEXT", None), ("INTEGER", PrerequisiteStatus.WARN)])
@pytest.mark.parametrize("array", [_TAGS, _UUIDS])
def test_a_bit_varying_key_costs_an_array_sent_as_text_too(array, held, status) -> None:
    table = _BIT_KEYED.model_copy(update={"columns": [
        *_BIT_KEYED.columns[:2],
        ColumnDef(name=array[1], mysql_type=array[2], nullable=False)]})
    facts = _probe(_Source([array], sampled=(True,), from_v63=True))
    row = check_columns_replicable(
        table, replace(facts, cdc_uncarryable_columns={}), plugin_tier="v63", applied_ddl=(
            f'CREATE TABLE "app"."items" ("id" BIGINT, "flags" {held}, "{array[1]}" TEXT)'))
    assert (row and row.status) is status
    assert row is None or "refuses the whole UPDATE" in row.detail


def test_a_key_with_another_such_type_costs_it_in_any_case() -> None:
    (column,) = _probe(
        _Source([_BODY], sampled=(True,), key_unread=True)).unchanged_large_values["app.items"]
    assert not column.needs_newer_plugin
    # So does a name that the connector misreads, whatever the key.
    source = _Source([_BODY, _NAME], sampled=(True, True), from_v63=True)
    assert not any(
        c.needs_newer_plugin for c in _probe(source).unchanged_large_values["app.items"])


_QUOTED_KEY = TableDef(
    name="app.items", primary_key=["orderId"],
    columns=[ColumnDef(name="orderId", mysql_type="bigint", nullable=False),
             ColumnDef(name="body", mysql_type="text", nullable=False),
             ColumnDef(name="doc", mysql_type="bytea")],
)
_REDEPLOY = "elete the CDC infrastructure, re-run these checks and deploy it again"


def _quoted_key_row(*columns, plugin_tier="v62", table=_QUOTED_KEY, applied_ddl="", **facts):
    probed = _probe(_Source(columns, sampled=(True,), from_v63=True))
    return check_columns_replicable(
        table, replace(probed, cdc_uncarryable_columns={}, **facts), applied_ddl=applied_ddl,
        plugin_tier=plugin_tier)


_LONG_TEXT = (*_BODY[:6], True, *_BODY[7:])


@pytest.mark.parametrize("older", ["v62", ""])
def test_a_key_named_in_quotes_costs_a_large_value_before_v63_only(older) -> None:
    assert _quoted_key_row(_LONG_TEXT, plugin_tier="v63") is None
    row = _quoted_key_row(_LONG_TEXT, plugin_tier=older)
    assert row.status is PrerequisiteStatus.WARN and "refuses the whole UPDATE" in row.detail
    assert "The deployed CDC plugins are older than this version's" in row.detail
    assert row.remediation.startswith("D" + _REDEPLOY) and f"Or run {_FULL}" in row.remediation
    # A nullable column keeps the value on Aurora DSQL, unless the primary key changes.
    row = _quoted_key_row(_BODY, plugin_tier=older)
    assert row.remediation.startswith("Nothing is needed if no UPDATE changes the primary key")
    assert f"Otherwise, d{_REDEPLOY}" in row.remediation and f"Or run {_FULL}" in row.remediation
    # The other way where the source cannot have REPLICA IDENTITY FULL.
    row = _quoted_key_row(
        _LONG_TEXT, plugin_tier=older, full_identity_refused={"app.items": True})
    assert _REDEPLOY in row.remediation and "ALTER TABLE" not in row.remediation


def test_newer_plugins_are_no_way_out_of_what_they_lose_too() -> None:
    row = _quoted_key_row(_LONG_TEXT, _DOC)
    assert "`body` (" in row.detail and "`doc` (" in row.detail
    assert _REDEPLOY not in row.remediation and row.remediation.startswith(f"Run {_FULL}")
    # Nor by a bit varying key that is not sent as text.
    for held, way_out in (("TEXT", True), ("INTEGER", False)):
        row = _quoted_key_row(_BODY, table=_BIT_KEYED, applied_ddl=(
            f'CREATE TABLE "app"."items" ("id" BIGINT, "flags" {held}, "body" TEXT)'))
        assert (_REDEPLOY in row.remediation) is way_out


@pytest.mark.parametrize("from_v63", [True, False])
def test_the_report_records_the_plugins_it_judged_such_a_key_for(from_v63) -> None:
    from dsql_migrator.core.models import MigrationMode, SourceType
    from dsql_migrator.core.prerequisites import PrerequisiteChecker, PrerequisiteCheckRequest
    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

    probed = _probe(_Source(
        [_LONG_TEXT], sampled=(True,), from_v63=from_v63, key_unread=not from_v63))
    facts = replace(_pg_facts_healthy(), unchanged_large_values=probed.unchanged_large_values)
    for tier in ("v62", "v63"):
        report = PrerequisiteChecker(
            source_probe=_FakeSource(cdc_facts=facts),
            target_probe=_FakeTarget(existing={"app.items"}), msk_probe=_FakeMsk(),
        ).check(
            PrerequisiteCheckRequest(
                mode=MigrationMode.CDC, tables=["app.items"], source_type=SourceType.POSTGRES),
            tables=[_QUOTED_KEY], plugin_tier=tier,
        )
        assert report.plugin_tier == (tier if from_v63 else None)


@pytest.mark.parametrize("probe, lost", [
    (dict(), False), (dict(from_v63=True), False), (dict(key_unread=True), True),
])
def test_an_array_sent_as_text_is_lost_only_where_the_row_is_not_found_again(probe, lost) -> None:
    source = _Source([_NULLABLE, (*_UUIDS[:1], "참조", *_UUIDS[2:])], **probe)
    columns = {c.column: c for c in _probe(source).unchanged_large_values["app.items"]}
    # The connector cannot name a column outside ASCII when it reads the row again.
    assert columns["embedding"].lost_as_text is lost and columns["참조"].lost_as_text


def _held(facts_columns, held, plugin_tier="v63"):
    return check_columns_replicable(
        _table(),
        PostgresCdcFacts(
            cdc_uncarryable_columns={}, unchanged_large_values={"app.items": facts_columns}),
        plugin_tier=plugin_tier, applied_ddl=(
            'CREATE TABLE "app"."items" ("id" BIGINT, "price" NUMERIC(10,2), '
            f'"embedding" {held})'),
    )


def test_an_array_held_as_text_keeps_a_large_value_from_v63() -> None:
    for held in ("TEXT", "VARCHAR(9)", "CHAR(9)"):
        assert _held((_EMBEDDING,), held) is None
    # Sent as an array, which the connector does not read again.
    row = _held((_EMBEDDING,), "JSONB")
    assert row.status is PrerequisiteStatus.WARN and "writes NULL" in row.detail
    assert _held((_EMBEDDING,), "TEXT", "v62").status is PrerequisiteStatus.WARN
    # Where the row is not found again, the value stays unless the primary key changes.
    lost = replace(_EMBEDDING, lost_as_text=True)
    row = _held((lost,), "TEXT")
    assert row.status is PrerequisiteStatus.INFO and _FULL in row.remediation
    assert "Aurora DSQL keeps the value, unless the UPDATE changes the primary key" in row.detail
    row = _held((replace(lost, nullable=False, stored=True),), "TEXT")
    assert row.status is PrerequisiteStatus.WARN and "refuses the whole UPDATE" in row.detail


def test_the_catalog_read_asks_the_type_of_each_primary_key_column() -> None:
    sql = _PG_CDC_UNCHANGED_LARGE_VALUES_SQL
    for condition in (
        "i.indisprimary",
        "kt.typname NOT IN ('timestamp', 'date', 'time', 'bit', 'bytea', 'hstore')",
        # A numeric with a precision works, and a domain has its own.
        "kt.typname <> 'numeric' OR COALESCE(dom.typmod, k.atttypmod) <> -1",
        # The look-up's "name"=?::"type" has no schema.
        "pg_catalog.pg_type_is_visible(t.oid)",
        "k.attname::text !~ '[^\\x01-\\x7F]'",
        "bool_and(finds.quoted) AS from_v63",
        # Before v63 it has no quotes either.
        "k.attname::text ~ '^[a-z_][a-z0-9_$]*$'",
        "w.catcode IN ('R', 'T')",
        "pg_catalog.quote_ident(t.typname::text) = t.typname::text",
        "NOT (finds.quoted AND finds.unquoted AND kt.typname <> 'varbit')",
        "names.non_ascii OR key.unread",
    ):
        assert condition in sql, condition


def test_the_catalog_read_skips_full_identity_and_tables_without_out_of_line_data() -> None:
    sql = _PG_CDC_UNCHANGED_LARGE_VALUES_SQL
    for condition in (
        "l.relreplident <> 'f'",                          # FULL carries every value
        "pg_catalog.pg_relation_size(l.reltoastrelid) > 0",  # nothing is stored out of line
        "p.isleaf",                                       # a partition's own identity counts
        "a.attgenerated = ''",                            # a generated column is not published
        "o.attgenerated <> 'v'",                          # a virtual one is not stored
    ):
        assert condition in sql, condition
    sqlglot.parse_one(sql.replace(":names", "ARRAY['app.items']"), read="postgres")


# --- the prerequisite row ---------------------------------------------------------------------


def _table(primary_key=("id",)) -> TableDef:
    return TableDef(
        name="app.items",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="price", mysql_type="numeric(10,2)"),
            ColumnDef(name="embedding", mysql_type="real[]"),
        ],
        primary_key=list(primary_key),
    )


def _row(*columns, **facts):
    excluded = facts.pop("excluded", ())
    table = facts.pop("table", None) or _table()
    return check_columns_replicable(
        table,
        PostgresCdcFacts(
            cdc_uncarryable_columns=facts.pop("uncarryable", {}),
            unchanged_large_values={"app.items": tuple(columns)},
            **facts,
        ),
        excluded=excluded,
    )


_EMBEDDING = UnchangedLargeValueColumn(column="embedding", declared_type="real[]")


def test_a_nullable_column_warns_and_names_the_statement() -> None:
    row = _row(_EMBEDDING)
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert row.target == "app.items"
    assert "`embedding` (real[])" in row.detail
    assert "NULL" in row.detail and "dead-letter" in row.detail
    assert _FULL in row.remediation
    # CDC replays the changes made during the Full Load, so FULL has to come before both.
    assert "before the Full Load" in row.remediation
    assert "each partition" not in row.remediation, "not a partitioned table"


@pytest.mark.parametrize("kind", ["uuid[]", "bytea"])
def test_a_not_null_column_that_is_left_out_has_the_update_refused(kind) -> None:
    row = _row(
        UnchangedLargeValueColumn(
            column="refs", declared_type=kind, nullable=False, left_out=True
        )
    )
    # The connector does not stop: the change arrives, and Aurora DSQL refuses it.
    assert row.status is PrerequisiteStatus.WARN
    assert "refuses the whole UPDATE (SQLSTATE 23502)" in row.detail
    assert "dead-letter queue" in row.detail
    assert "stops" not in row.detail and "writes NULL" not in row.detail
    assert _FULL in row.remediation


_TOKEN = UnchangedLargeValueColumn(
    column="token", declared_type="bytea", nullable=False, left_out=True, stored=False
)


def test_a_not_null_column_without_such_a_value_is_named_without_a_warning() -> None:
    row = _row(_TOKEN)
    assert row.status is PrerequisiteStatus.INFO and row.required is False
    assert "`token` (bytea) is NOT NULL, and no such value was found there" in row.detail
    assert "first 1,000 rows" in row.detail and "If another row holds one" in row.detail
    assert "carries no value" not in row.detail
    assert row.remediation.startswith("Nothing is needed if no row holds such a value in `token`.")
    assert f"Otherwise, run {_FULL}" in row.remediation
    # Not known is not "none": the warning stays.
    unread = replace(_TOKEN, stored=None)
    assert _row(unread).status is PrerequisiteStatus.WARN
    # Beside a column that does lose values, the advice is for that one.
    row = _row(_TOKEN, replace(_TOKEN, column="doc", stored=True))
    assert row.status is PrerequisiteStatus.WARN
    assert "`doc` (bytea) is NOT NULL: an UPDATE that leaves such a value there" in row.detail
    assert "`token` (bytea) is NOT NULL, and no such value" in row.detail
    assert row.remediation.startswith(f"Run {_FULL}")


_DOCUMENT = UnchangedLargeValueColumn(column="doc", declared_type="bytea", left_out=True)


def test_two_columns_that_need_nothing_say_when() -> None:
    row = _row(_TOKEN, _DOCUMENT)
    assert row.status is PrerequisiteStatus.INFO
    assert row.remediation.startswith(
        "Nothing is needed if no row holds such a value in `token` and no UPDATE changes the "
        "primary key of a row with such a value. Otherwise, run"
    )


def test_a_value_that_only_an_update_of_the_key_loses_is_named_without_a_warning() -> None:
    row = _row(_DOCUMENT)
    # Large bytea values are ordinary, and few applications change a primary key.
    assert row.status is PrerequisiteStatus.INFO and row.required is False
    assert "`doc` (bytea)" in row.detail and "changes the primary key" in row.detail
    assert "NULL" in row.detail and "CHECKSUM" in row.detail
    assert "writes NULL over" not in row.detail and "23502" not in row.detail
    assert row.remediation.startswith("Nothing is needed if no UPDATE changes the primary key")
    assert f"Otherwise, run {_FULL}" in row.remediation
    # PostgreSQL 18 with a generated column: the one way out left.
    row = _row(_DOCUMENT, full_identity_refused={"app.items": True})
    assert "Otherwise, exclude the column" in row.remediation
    assert "ALTER TABLE" not in row.remediation


def test_a_column_that_holds_a_value_a_key_change_loses_is_a_warning() -> None:
    row = _row(replace(_DOCUMENT, column="body", declared_type="text", stored=True))
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert "`body` (text)" in row.detail and "changes the primary key" in row.detail
    assert "NULL" in row.detail
    assert row.remediation.startswith("Nothing is needed if no UPDATE changes the primary key")
    assert f"Otherwise, run {_FULL}" in row.remediation


@pytest.mark.parametrize("held, primary_key, other", [
    ("DATE", ("at",), True), ("DATE", ("id", "at"), True),
    ("TIMESTAMP", ("at",), False), ("DATE", ("id",), False), (None, ("at",), False),
])
def test_a_key_that_two_rows_can_share_can_give_a_row_the_value_of_the_other(
    held, primary_key, other
) -> None:
    # An UPDATE that moves each row to the next day: a row arrives where the row before still is.
    table = TableDef(
        name="app.items",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                 ColumnDef(name="at", mysql_type="timestamp without time zone", nullable=False),
                 ColumnDef(name="doc", mysql_type="bytea")],
        primary_key=list(primary_key),
    )
    row = check_columns_replicable(
        table,
        PostgresCdcFacts(
            cdc_uncarryable_columns={}, unchanged_large_values={"app.items": (_DOCUMENT,)}),
        applied_ddl=held and (
            f'CREATE TABLE "app"."items" ("id" BIGINT, "at" {held}, "doc" BYTEA)') or "",
    )
    assert "the row then has NULL there" in row.detail
    assert ("the value of another row" in row.detail) is other


def test_a_value_that_every_update_loses_is_a_warning_beside_it() -> None:
    row = _row(_EMBEDDING, _DOCUMENT)
    assert row.status is PrerequisiteStatus.WARN
    assert "writes NULL over" in row.detail and "changes the primary key" in row.detail
    assert row.remediation.startswith(f"Run {_FULL}")


def test_a_not_null_column_warns_that_cdc_would_stop_for_every_table() -> None:
    row = _row(
        UnchangedLargeValueColumn(
            column="scores", declared_type="double precision[]", nullable=False
        )
    )
    # Small arrays are never stored out of line, so the type alone must not hold the load.
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert "stops the PostgreSQL source connector" in row.detail
    assert "every captured table" in row.detail


def test_a_not_null_column_that_already_holds_a_large_value_blocks() -> None:
    row = _row(
        UnchangedLargeValueColumn(
            column="scores", declared_type="double precision[]", nullable=False, stored=True
        )
    )
    assert row.status is PrerequisiteStatus.FAIL and row.required is True
    assert "already holds" in row.detail
    assert _FULL in row.remediation


def test_postgresql_18_with_a_generated_column_is_not_offered_full() -> None:
    row = _row(_EMBEDDING, full_identity_refused={"app.items": True})
    assert "ALTER TABLE" not in row.remediation
    assert "Exclude tables & columns" in row.remediation
    assert "Full load only" in row.remediation


def test_a_key_column_is_not_offered_exclusion() -> None:
    row = _row(
        _EMBEDDING, table=_table(("id", "embedding")), full_identity_refused={"app.items": True}
    )
    assert "Exclude tables & columns" not in row.remediation
    assert "Full load only" in row.remediation


def test_a_partitioned_table_needs_the_statement_on_each_partition() -> None:
    row = _row(
        _EMBEDDING,
        leaf_replica_identity={"app.items": {"app.items_1": "d", "app.items_2": "d"}},
    )
    assert "each partition" in row.remediation
    assert _FULL not in row.remediation, "ALTER TABLE on the parent leaves the partitions"
    assert "app.items_1" in row.remediation


def test_only_the_partitions_without_full_are_named() -> None:
    row = _row(
        _EMBEDDING,
        leaf_replica_identity={"app.items": {"app.items_1": "f", "app.items_2": "d"}},
    )
    assert "app.items_2" in row.remediation and "app.items_1" not in row.remediation


def test_an_excluded_column_is_not_reported() -> None:
    assert _row(_EMBEDDING, excluded=("embedding",)) is None


def test_a_table_with_both_findings_gets_one_row() -> None:
    row = _row(
        _EMBEDDING,
        UnchangedLargeValueColumn(column="spans", declared_type="interval[]"),
        uncarryable={
            "app.items": (
                UncarryableCdcColumn(
                    column="spans", declared_type="interval[]",
                    reason=UNCARRYABLE_COLUMN_ARRIVES_NULL, nullable=True,
                ),
            )
        },
    )
    assert row.status is PrerequisiteStatus.WARN
    # The interval[] never arrives at all, which its own sentence says; not twice.
    assert row.detail.count("`spans`") == 1
    assert "`embedding` (real[])" in row.detail
    assert _FULL in row.remediation and "remodel the column" in row.remediation


def test_nothing_is_said_when_the_read_failed_or_found_nothing() -> None:
    for unread in (None, {}):
        assert check_columns_replicable(
            _table(),
            PostgresCdcFacts(cdc_uncarryable_columns={}, unchanged_large_values=unread),
        ) is None


# --- the connector diagnosis --------------------------------------------------------------------

_TAIL = """\
[2026-12-28 10:00:00,000] INFO Obtained valid replication slot ReplicationSlot [active=false]
[2026-12-28 10:00:05,000] ERROR Failed to properly convert data value for 'app.items.scores' of type _float8 (io.debezium.relational.TableSchemaBuilder:267)
[2026-12-28 10:00:05,001] ERROR WorkerSourceTask{id=x-0} Task threw an uncaught and unrecoverable exception. (org.apache.kafka.connect.runtime.WorkerTask:234)
org.apache.kafka.connect.errors.ConnectException: Error while processing event at offset {lsn=1}
Caused by: org.apache.kafka.connect.errors.DataException: Invalid value: null used for required field: "scores", schema type: ARRAY
"""


@pytest.mark.parametrize("episode_only", [True, False])
def test_the_stopped_connector_names_the_column_and_the_way_on(episode_only) -> None:
    from dsql_migrator.core.cdc_connector_diagnosis import diagnose_connector_log

    found = diagnose_connector_log("src", _TAIL, episode_only=episode_only)
    assert found is not None
    assert "NOT NULL" in found.headline
    text = found.guidance
    assert text.startswith("src stopped")
    assert "`scores`" in text and "app.items" in text
    order = [
        "DROP NOT NULL", "REPLICA IDENTITY FULL", "Stop CDC", "Start CDC", "Drop & reload",
        "Delete CDC infrastructure and deploy it again",
    ]
    positions = [text.index(step) for step in order]
    assert positions == sorted(positions), positions
    assert "Aurora DSQL" in text


def test_the_stopped_connector_is_named_without_the_conversion_line() -> None:
    from dsql_migrator.core.cdc_connector_diagnosis import diagnose_connector_log

    tail = _TAIL.splitlines()[-1]
    found = diagnose_connector_log("src", tail)
    assert found is not None and "`scores`" in found.guidance
    assert "{" not in found.guidance


# --- the monitoring notice ------------------------------------------------------------------------


def _notice(monkeypatch, *, postgres: bool) -> str:
    from dsql_migrator.core.cdc_value_conversion import CdcValueConversionFailure
    from dsql_migrator.ui import cdc_replica_identity_gate
    from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_monitoring

    monkeypatch.setattr(cdc_replica_identity_gate, "_is_postgres", lambda _s: postgres)
    shown: list[str] = []
    monkeypatch.setattr(
        _cdc_monitoring, "render_notice", lambda _ui, **kw: shown.append(kw["body"])
    )
    state = DataMigrationState()
    state.cdc_value_conversion_failures = [
        CdcValueConversionFailure(table="app.items", column="embedding", type_name="_float4")
    ]
    _cdc_monitoring._render_cdc_value_conversion_notice(object(), state, object())
    (body,) = shown
    return body


def test_the_empty_value_notice_names_the_unchanged_large_value(monkeypatch) -> None:
    body = _notice(monkeypatch, postgres=True)
    assert "app.items.embedding (type _float4)" in body
    assert "REPLICA IDENTITY FULL" in body
    # FALSE for these columns: every change that carries the value lands correctly.
    assert "cannot carry these columns at all" not in body
    assert "'Drop & reload'" in body, "the repair stays"


def test_a_mysql_source_is_not_told_about_replica_identity(monkeypatch) -> None:
    body = _notice(monkeypatch, postgres=False)
    assert "REPLICA IDENTITY" not in body and "'Drop & reload'" in body


# --- the template and the manual -----------------------------------------------------------------

_ROOT = Path(__file__).resolve().parents[1]


def test_the_template_does_not_claim_every_value_is_looked_up_again() -> None:
    template = (_ROOT / "deploy" / "cdc-stack" / "cdc-stack.yaml").read_text(encoding="utf-8")
    assert "always receives the true value" not in " ".join(template.split())
    # Exactly one re-select, and it never treats a genuine NULL as a value to look up.
    assert template.count("post.processors:") == 1
    assert 'reselector.reselect.null.values: "false"' in template


@pytest.mark.parametrize("language", ["en", "ko", "ja"])
def test_the_manual_says_what_an_unchanged_large_value_does(language) -> None:
    manual = _ROOT / "docs" / "manual" / language
    limits = (manual / "06-limitations.md").read_text(encoding="utf-8")
    section = next(
        part for part in limits.split("\n#") if "uuid[]" in part and "REPLICA IDENTITY FULL" in part
    )
    for word in ("NOT NULL", "real[]", "geometry", "PostgreSQL 18", "ALTER TABLE"):
        assert word in section, word
    chapter2 = (manual / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8")
    anchor = {
        "en": "#large-values-an-update-leaves-unchanged",
        "ko": "#update가-바꾸지-않은-큰-값",
        "ja": "#update-が変更しない大きな値",
    }[language]
    linked = [line for line in chapter2.splitlines() if anchor in line]
    assert any("`integer[]`" in line for line in linked), "the array row links to it"
    assert any("PostGIS" in line for line in linked), "the PostGIS row links to it"
