# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL CDC: column names that the bundled source connector misreads.

Debezium 2.7.4 looks a column up by its name in lower case, so two names that differ only in case
stop it. It makes one character of each UTF-8 byte of a name in a change, so a name with a
character outside ASCII is another name: the sink restores it (plugin v62), but the record key
does not have the column, and ``column.exclude.list`` does not match it.
"""

from __future__ import annotations

import pytest
from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteStatus,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker
from dsql_migrator.core.prerequisites_postgres import check_column_names


def _table(*names, key=("id",), generated=()) -> TableDef:
    return TableDef(
        name="app.items",
        columns=[
            ColumnDef(
                name=n, mysql_type="text", nullable=n not in key, generated=n in generated
            )
            for n in names
        ],
        primary_key=list(key),
    )


def test_ordinary_names_add_no_row() -> None:
    table = _table("id", "Name", "a b", "price")
    for tier in ("v63", "v62", ""):
        assert check_column_names(table, excluded=("price",), plugin_tier=tier) is None


def test_two_names_that_differ_only_in_case_block() -> None:
    row = check_column_names(_table("id", "Name", "name", "v"))
    assert row.status is PrerequisiteStatus.FAIL and row.required is True
    assert row.target == "app.items"
    assert "`Name`, `name`" in row.detail and "every captured table" in row.detail
    assert "`v`" not in row.detail
    assert "Rename one of `Name`, `name`" in row.remediation
    assert "Full load only" in row.remediation
    # Leaving one out at capture does not help: the connector still reads both names.
    table = _table("id", "Name", "name", "v")
    assert check_column_names(table, excluded=("name",)) == row


def test_names_that_differ_in_another_way_do_not_block() -> None:
    # A generated column is not published, and letters outside ASCII are not folded.
    assert check_column_names(_table("id", "Name", "name", generated=("name",))) is None
    assert check_column_names(_table("id", "É", "é")) is None


def test_a_value_column_named_outside_ascii_needs_the_new_sink() -> None:
    table = _table("id", "이름", "v")
    assert check_column_names(table) is None
    assert check_column_names(table, plugin_tier="v62") is None
    row = check_column_names(table, plugin_tier="")
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert "`이름`" in row.detail and "dead-letter queue" in row.detail
    steps = ["Delete the CDC infrastructure", "re-run these checks", "deploy it again"]
    at = [row.remediation.index(step) for step in steps]
    assert at == sorted(at)


@pytest.mark.parametrize("tier", ["v63", ""])
def test_a_key_column_named_outside_ascii_blocks_whatever_the_sink(tier) -> None:
    alone = check_column_names(_table("키", "v", key=("키",)), plugin_tier=tier)
    assert alone.status is PrerequisiteStatus.FAIL and alone.required is True
    assert "the changes carry no key" in alone.detail
    composite = check_column_names(
        _table("a", "키", "v", key=("a", "키")), plugin_tier=tier
    )
    assert composite.required is True
    assert "a DELETE removes EVERY target row with the deleted row's `a`" in composite.detail
    assert "Rename `키` on the source" in composite.remediation


def test_a_column_added_to_the_key_is_judged_as_a_value() -> None:
    # The change is keyed on the source primary key, and the sink reads the other from the row.
    table = _table("id", "지역", "v")
    keys = ("지역", "id")
    assert check_column_names(table, key_columns=keys) is None
    assert not check_column_names(table, key_columns=keys, plugin_tier="").required
    # A key without the source primary key is what the change is keyed on.
    assert check_column_names(table, key_columns=("지역",)).required


def test_an_excluded_column_named_outside_ascii_is_still_captured() -> None:
    row = check_column_names(_table("id", "이름", "값"), excluded=("이름",))
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert "`이름` is excluded" in row.detail and "값" not in row.detail
    assert "writes the values to Aurora DSQL" in row.detail


# --- the report ------------------------------------------------------------------------------------


def _report(table, *, source=SourceType.POSTGRES, mode=MigrationMode.CDC, **options):
    return PrerequisiteChecker(
        source_probe=_FakeSource(cdc_facts=_pg_facts_healthy()),
        target_probe=_FakeTarget(existing={table.name}),
        msk_probe=_FakeMsk(),
    ).check(
        PrerequisiteCheckRequest(mode=mode, tables=[table.name], source_type=source),
        tables=[table], **options,
    )


def _named(report):
    return [
        r for r in report.results
        if r.check_id is PrerequisiteCheckId.COLUMN_REPLICABLE and "column name" in r.title
    ]


def test_the_report_blocks_on_an_excluded_twin() -> None:
    # The other checks see the table without its excluded columns.
    report = _report(_table("id", "Name", "name"), excluded_columns={"app.items": ["name"]})
    (row,) = _named(report)
    assert row.required and report.can_proceed is False


def test_the_report_records_the_sink_it_judged_a_name_for() -> None:
    for tier in ("", "v62", "v63"):
        report = _report(_table("id", "이름"), plugin_tier=tier)
        assert bool(_named(report)) is (tier == "")
        assert report.plugin_tier == tier
    assert _report(_table("id", "name"), plugin_tier="").plugin_tier is None


def test_only_cdc_from_postgresql_is_judged() -> None:
    table = _table("id", "Name", "name")
    assert not _named(_report(table, mode=MigrationMode.FULL_LOAD))
    assert not _named(_report(table, source=SourceType.MYSQL))
