# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A primary key column whose type on Aurora DSQL keeps less of the source's value.

Aurora DSQL rounds the value it stores and compares with the value it is given. So two source
rows can be one row on the target, and only a topic with one partition keeps their changes in
order. Which type pairs do this was measured through Full Load, the sink and Aurora DSQL's
comparison: a DELETE of such a row found nothing before plugin v63.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.key_rounding import rounded_keys
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteStatus,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker, check_rounded_key

_TITLE = "The primary key keeps its whole value on Aurora DSQL"


def _table(source: str, *, key: bool = True, name: str = "app.items", **column) -> TableDef:
    return TableDef(
        name=name, primary_key=["id", "v"] if key else ["id"],
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                 ColumnDef(name="v", mysql_type=source, **column)])


def _ddl(target: str) -> str:
    return f'CREATE TABLE "app"."items" ("id" BIGINT NOT NULL, "v" {target} NOT NULL)'


# ---------------------------------------------------------------------------
# 1. Which pairs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source, target", [
    # MySQL. A date and time type without a number keeps whole seconds.
    ("datetime", "DATE"), ("datetime(6)", "DATE"), ("timestamp", "DATE"),
    ("datetime(6)", "TIMESTAMP(0)"), ("datetime(6)", "TIMESTAMP(3)"),
    ("timestamp(6)", "TIMESTAMP(0) WITH TIME ZONE"), ("timestamp(6)", "TIMESTAMPTZ(3)"),
    ("time(6)", "TIME(3)"), ("time(6)", "TIME(0)"),
    ("int", "REAL"), ("bigint unsigned", "REAL"), ("decimal(12,2)", "REAL"), ("double", "REAL"),
    ("double", "FLOAT(24)"), ("float", "NUMERIC(12,2)"), ("double", "NUMERIC(18,6)"),
    # PostgreSQL. The same types without a number keep 6 digits.
    ("timestamp without time zone", "DATE"), ("timestamp with time zone", "DATE"),
    ("timestamp(3) without time zone", "DATE"),
    ("timestamp without time zone", "TIMESTAMP(3)"),
    ("timestamp with time zone", "TIMESTAMP(0) WITH TIME ZONE"),
    ("timestamp(6) with time zone", "TIMESTAMPTZ(3)"),
    ("time without time zone", "TIME(0)"), ("time(4) without time zone", "TIME(3)"),
    ("integer", "REAL"), ("numeric", "REAL"), ("numeric(12,2)", "FLOAT4"),
    ("double precision", "REAL"), ("real", "NUMERIC(12,2)"),
    ("double precision", "DECIMAL(18,6)"),
])
def test_a_key_whose_type_keeps_less(source, target) -> None:
    (found,) = rounded_keys(_table(source), _ddl(target))
    assert (found.column, found.source_type) == ("v", source)


@pytest.mark.parametrize("source, target", [
    ("datetime", "TIMESTAMP(0)"), ("datetime(3)", "TIMESTAMP(3)"), ("datetime(3)", "TIMESTAMP"),
    ("datetime(6)", "TIMESTAMP(6)"), ("time", "TIME(0)"), ("time(6)", "TIME"),
    ("timestamp(3) with time zone", "TIMESTAMPTZ(3)"),
    ("timestamp without time zone", "TIMESTAMP"), ("timestamp with time zone", "TIMESTAMPTZ(6)"),
    ("date", "DATE"), ("date", "TIMESTAMP(0)"), ("datetime(6)", "TEXT"),
    ("float", "REAL"), ("real", "REAL"), ("real", "DOUBLE PRECISION"), ("float", "FLOAT(53)"),
    ("smallint", "REAL"), ("tinyint", "REAL"), ("mediumint", "REAL"),  # a real holds each value
    ("bigint", "DOUBLE PRECISION"), ("decimal(30,10)", "DOUBLE PRECISION"),
    ("int", "NUMERIC(12,2)"), ("decimal(12,2)", "NUMERIC(12,4)"),
    # Schema Conversion's own choice, which few keys go beyond.
    ("numeric", "NUMERIC"),
    # Text keys: the value's form decides, not the type.
    ("varchar(40)", "TIMESTAMP(0)"), ("text", "VARCHAR(5)"), ("text", "DATE"),
    # A deleted row can stay with every plugin, whatever the partitions.
    ("interval", "INTERVAL(0)"), ("time with time zone", "TIME(0) WITH TIME ZONE"),
])
def test_a_key_that_is_not_reported(source, target) -> None:
    assert rounded_keys(_table(source), _ddl(target)) == []


def test_only_a_column_of_the_key_counts() -> None:
    assert rounded_keys(_table("datetime", key=False), _ddl("DATE")) == []
    assert rounded_keys(_table("datetime"), "") == []
    # The key CDC applies a change by, where it is not the source's.
    assert rounded_keys(_table("datetime", key=False), _ddl("DATE"), ["v"])


def test_a_domain_counts_by_its_base_type() -> None:
    domain = _table("moment", base_type="timestamp without time zone", type_kind="domain")
    (found,) = rounded_keys(domain, _ddl("DATE"))
    assert found.source_type == "moment"
    assert rounded_keys(domain, _ddl("TIMESTAMP")) == []


@pytest.mark.parametrize("source_type, sources", [
    (SourceType.MYSQL, (
        "tinyint", "smallint", "mediumint", "int", "bigint", "bigint unsigned", "decimal(12,2)",
        "float", "double", "bit(1)", "bit(8)", "char(10)", "varchar(40)", "binary(16)",
        "varbinary(20)", "date", "datetime", "datetime(3)", "datetime(6)", "timestamp",
        "timestamp(6)", "time", "time(3)", "time(6)", "year", "enum('a','b')")),
    (SourceType.POSTGRES, (
        "smallint", "integer", "bigint", "numeric", "numeric(12,2)", "real", "double precision",
        "money", "boolean", "bit(8)", "bit varying(8)", "character(10)",
        "character varying(40)", "text", "bytea", "date", "timestamp without time zone",
        "timestamp(3) without time zone", "timestamp with time zone",
        "timestamp(0) with time zone", "time without time zone", "time(3) without time zone",
        "time with time zone", "interval", "uuid", "inet")),
])
def test_schema_conversions_own_types_are_never_reported(source_type, sources) -> None:
    from dsql_migrator.core.converter import SchemaConverter

    for source in sources:
        table = _table(source, nullable=False)
        converted = SchemaConverter(source_type=source_type).convert_table(table)
        assert rounded_keys(table, converted.target_ddl) == [], (source, converted.target_ddl)


# ---------------------------------------------------------------------------
# 2. The prerequisite check
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tier", ["", "v62"])
def test_older_plugins_leave_the_deleted_row(tier) -> None:
    result = check_rounded_key(_table("datetime"), _ddl("DATE"), plugin_tier=tier)
    assert (result.status, result.required) == (PrerequisiteStatus.WARN, False)
    assert (result.check_id, result.title) == (PrerequisiteCheckId.COLUMN_REPLICABLE, _TITLE)
    assert result.target == "app.items"
    assert "`v` (datetime, date on Aurora DSQL) is part of the primary key" in result.detail
    assert "when the time is 00:00:00" in result.detail
    assert "stays on Aurora DSQL, and nothing is dead-lettered" in result.detail
    assert "one row on Aurora DSQL" not in result.detail
    assert "deploy it again with this version of the tool" in result.remediation
    assert "Drop & reload" in result.remediation
    assert "compare the row counts in Validation" in result.remediation


def test_this_versions_plugins_find_the_row_that_two_source_rows_share() -> None:
    result = check_rounded_key(_table("datetime"), _ddl("DATE"))
    assert (result.status, result.required) == (PrerequisiteStatus.WARN, False)
    assert "are one row on Aurora DSQL" in result.detail
    assert "a DELETE of either one removes it" in result.detail
    assert "Full Load stops a table that has such rows" in result.detail
    assert "one partition" in result.detail
    assert "stays on Aurora DSQL" not in result.detail
    assert "Drop & reload" in result.remediation


def test_each_such_column_of_the_key_is_named() -> None:
    table = TableDef(name="app.items", primary_key=["id", "v"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="v", mysql_type="time(6)", nullable=False)])
    result = check_rounded_key(
        table, 'CREATE TABLE "app"."items" ("id" REAL NOT NULL, "v" TIME(0) NOT NULL)')
    assert "`id` (bigint, real on Aurora DSQL), `v` (time(6), time(0) on Aurora DSQL) are part" in (
        result.detail)
    assert "set the key columns back" in result.remediation
    assert check_rounded_key(table, _ddl("TIME(6)")) is None


@pytest.mark.parametrize("source_type", [SourceType.MYSQL, SourceType.POSTGRES])
@pytest.mark.parametrize("mode, target, tier, judged", [
    (MigrationMode.CDC, "DATE", "v62", "v62"),
    (MigrationMode.CDC, "DATE", "v63", "v63"),
    (MigrationMode.CDC, "TIMESTAMP", "v62", None),
    (MigrationMode.FULL_LOAD, "DATE", "v62", None),
])
def test_the_report_warns_in_a_cdc_migration_and_keeps_the_judged_plugins(
    source_type, mode, target, tier, judged
) -> None:
    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

    from dsql_migrator.ui.data_migration._models import prereq_judged_other_sink

    table = _table(
        "datetime" if source_type is SourceType.MYSQL else "timestamp without time zone")
    report = PrerequisiteChecker(
        source_probe=_FakeSource(cdc_facts=_pg_facts_healthy()),
        target_probe=_FakeTarget(existing={table.name}),
        msk_probe=_FakeMsk(),
    ).check(
        PrerequisiteCheckRequest(mode=mode, tables=[table.name], source_type=source_type),
        tables=[table], applied_ddls={table.name: _ddl(target)}, plugin_tier=tier,
    )
    warned = [r.title for r in report.results if r.status is PrerequisiteStatus.WARN]
    assert (_TITLE in warned) is (judged is not None)
    assert report.plugin_tier == judged
    # Only plugins of another tier ask for a new run.
    assert prereq_judged_other_sink(report, tier) is None
    assert (prereq_judged_other_sink(report, "") is not None) is (judged is not None)
