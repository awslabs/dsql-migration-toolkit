# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL CDC: an UPDATE that leaves a large (out-of-line) value unchanged does not carry it.

The bundled connector looks the value up again only for some types. For most arrays and for
PostGIS columns the change arrives without it, so CDC writes NULL over the value the Full Load
copied, and on a NOT NULL column the source connector stops. The sink knows the marker of a
``uuid[]`` and leaves the column out (plugin v61), which a NOT NULL column refuses.
Checked against the bundled Debezium 2.7.4 classes: which types are looked up again, that a
domain over an array never is, the exception on a NOT NULL column, and that every value arrives
under REPLICA IDENTITY FULL.
"""

from __future__ import annotations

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
    loses_unchanged_large_value,
)
from dsql_migrator.core.source_dialect.postgres import (
    PostgresSourceDialect,
    _PG_CDC_UNCHANGED_LARGE_VALUES_SQL,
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


def test_a_uuid_array_is_reported_only_when_it_is_not_null() -> None:
    # The sink leaves the column out, so Aurora DSQL keeps the value -- unless the column is
    # NOT NULL: then it refuses the row.
    assert not loses_unchanged_large_value(is_array=True, base_type_name="uuid")
    assert loses_unchanged_large_value(is_array=True, base_type_name="uuid", nullable=False)


def test_a_domain_over_an_array_is_reported_whatever_the_array_holds() -> None:
    # The connector recognises the array types by name, and a domain has its own.
    for element in ("text", "uuid"):
        assert loses_unchanged_large_value(is_array=True, base_type_name=element, domain=True)


@pytest.mark.parametrize("base", ["geometry", "geography"])
def test_postgis_columns_are_reported(base) -> None:
    assert loses_unchanged_large_value(is_array=False, base_type_name=base)


@pytest.mark.parametrize("base", ["text", "varchar", "jsonb", "bytea", "hstore", "citext"])
def test_a_scalar_the_connector_looks_up_again_or_the_sink_leaves_out_is_not_reported(
    base,
) -> None:
    assert not loses_unchanged_large_value(is_array=False, base_type_name=base)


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
    """Answers the catalog read with ``columns`` and each sample read with ``sampled``."""

    def __init__(self, columns=(), sampled=(), fail_sample=False) -> None:
        self.columns, self.sampled, self.fail_sample = columns, sampled, fail_sample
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


# qname, column, declared type, domain, is_array, base name, not_null, moved out, relkind
_NULLABLE = ("app.items", "embedding", "real[]", False, True, "float4", False, True, "r")
_NOT_NULL = ("app.items", "scores", "double precision[]", False, True, "float8", True, True, "r")
_UUIDS = ("app.items", "refs", "uuid[]", False, True, "uuid", True, True, "r")
_TAGS = ("app.items", "tags", "text[]", False, True, "text", True, True, "r")


def _probe(source: _Source) -> PostgresCdcFacts:
    return PostgresSourceDialect().probe_cdc_prerequisites(source, ["app.items"])


def test_the_probe_reports_the_affected_columns_of_a_table_with_out_of_line_values() -> None:
    nullable_uuids = (*_UUIDS[:1], "links", *_UUIDS[2:6], False, *_UUIDS[7:])
    source = _Source([_NULLABLE, _TAGS, _UUIDS, nullable_uuids], sampled=())
    assert _probe(source).unchanged_large_values == {
        "app.items": (
            UnchangedLargeValueColumn(column="embedding", declared_type="real[]"),
            UnchangedLargeValueColumn(
                column="refs", declared_type="uuid[]", nullable=False, refused=True
            ),
        )
    }
    # Neither a nullable column nor a uuid[] can stop the connector, so no row is read.
    assert not any("pg_column_size" in s for s in source.statements)


@pytest.mark.parametrize("found", [True, False, None])
def test_only_a_not_null_column_is_sampled_for_a_stored_large_value(found) -> None:
    source = _Source([_NULLABLE, _NOT_NULL], sampled=(found,))
    columns = _probe(source).unchanged_large_values["app.items"]
    assert [(c.column, c.stored) for c in columns] == [
        ("embedding", False), ("scores", bool(found)),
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
    source = _Source([(*_NOT_NULL[:8], "p")], sampled=(True,))
    assert _probe(source).unchanged_large_values["app.items"][0].stored
    assert 'FROM "app"."items" LIMIT 1000' in source.statements[source.index("pg_column_size")]


def test_a_sample_that_times_out_leaves_the_column_unproven() -> None:
    source = _Source([_NOT_NULL], fail_sample=True)
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert not column.nullable and not column.stored


def test_a_column_kept_in_the_row_when_it_fits_is_not_taken_as_proof() -> None:
    # STORAGE MAIN keeps a value of several KB inside the row, so its size proves nothing.
    source = _Source([(*_NOT_NULL[:7], False, "r")], sampled=(True,))
    (column,) = _probe(source).unchanged_large_values["app.items"]
    assert not column.stored
    assert not any("pg_column_size" in s for s in source.statements)


def test_the_catalog_read_skips_full_identity_and_tables_without_out_of_line_data() -> None:
    sql = _PG_CDC_UNCHANGED_LARGE_VALUES_SQL
    for condition in (
        "l.relreplident <> 'f'",                          # FULL carries every value
        "pg_catalog.pg_relation_size(l.reltoastrelid) > 0",  # nothing is stored out of line
        "p.isleaf",                                       # a partition's own identity counts
        "a.attgenerated = ''",                            # a generated column is not published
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


def test_a_not_null_uuid_array_has_the_update_refused() -> None:
    row = _row(
        UnchangedLargeValueColumn(
            column="refs", declared_type="uuid[]", nullable=False, refused=True
        )
    )
    # The connector does not stop: the change arrives, and Aurora DSQL refuses it.
    assert row.status is PrerequisiteStatus.WARN
    assert "refuses the whole UPDATE (SQLSTATE 23502)" in row.detail
    assert "dead-letter queue" in row.detail
    assert "stops" not in row.detail and "writes NULL" not in row.detail
    assert _FULL in row.remediation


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
