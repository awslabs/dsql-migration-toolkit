# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A CHECKSUM reads a column that follows an identity key by the type the target holds.

The conversion creates such a column (a MySQL ``tinyint(1)``, a PostgreSQL ``numeric``) as
bigint. A target that an earlier version created holds it as boolean or numeric, so the
converted DDL alone would compare ``1`` with ``true`` and report every row as different.
"""

from __future__ import annotations

import sys
import types

import pytest

from dsql_migrator.core import target_connection, target_introspector
from dsql_migrator.core.job_manager import JobManager
from dsql_migrator.core.models import (
    AssessmentReport,
    ColumnDef,
    ForeignKeyDef,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    TableDef,
    TableValidationResult,
    TargetConnectionConfig,
    TargetInventory,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.core.secrets import SecretValue
from dsql_migrator.core.validation_sql import _checksum_kind
from dsql_migrator.ui.data_migration import DataMigrationStore
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.schema_conversion import SchemaConversionStore
from dsql_migrator.ui.session import SessionStore
from dsql_migrator.ui.validation import ValidationStore, build_validation_screen

from tests.test_ui_validation import _recheck_closure, _ScreenUi

PARENT, CHILD, OTHER = "app.status", "app.orders", "app.notes"


def _tables(kind: str) -> "list[TableDef]":
    def _table(name, *columns, key="int", **kw):
        return TableDef(
            name=name, primary_key=["id"], auto_increment_column="id",
            columns=[ColumnDef(name="id", mysql_type=key, nullable=False), *columns], **kw,
        )

    return [
        _table(PARENT, key=kind),
        _table(
            CHILD, ColumnDef(name="status_id", mysql_type=kind),
            foreign_keys=[ForeignKeyDef(name="fk", columns=["status_id"],
                                        referenced_table=PARENT, referenced_columns=["id"])],
        ),
        _table(OTHER, ColumnDef(name="flag", mysql_type=kind)),
    ]


def _run(monkeypatch, kind, live, *, tables=None, recheck=False):
    """Run Validation over doubles. ``live``: the type the target holds for a column asked
    for, or an error to raise. Returns ``(columns read, {table: {column: compared kind}})``."""
    engine = SourceType.POSTGRES if kind == "numeric" else SourceType.MYSQL
    reads, compared = [], {}

    def _live(columns, *, connection_factory):
        reads.append({name: list(names) for name, names in columns.items()})
        if isinstance(live, Exception):
            raise live
        # The key itself is a bigint identity in every version.
        return {t: {c: "bigint" if c == "id" else live for c in names}
                for t, names in columns.items()}

    class _Validator:
        def validate(self, _source, _target, tables, mode=None, **_kw):
            for table in tables:
                compared[table.name] = {
                    c.name: _checksum_kind(c, engine is SourceType.POSTGRES)
                    for c in table.columns
                }
            return ValidationReport.build(mode=mode, items=[
                TableValidationResult(table=t.name, source_row_count=1, target_row_count=1,
                                      row_count_match=True, matched=True)
                for t in tables
            ])

    monkeypatch.setattr(target_introspector, "target_column_types", _live)
    monkeypatch.setattr(
        target_connection, "DsqlConnector",
        lambda *_a, **_k: types.SimpleNamespace(connect=lambda: pytest.fail("no connect")),
    )
    ui, fake = _ScreenUi(), types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)

    store, evaluations, validations = SessionStore(), EvaluationStore(), ValidationStore()
    manager, session = JobManager(), store.get_or_create("s")
    session.set_source(
        SourceConnectionConfig(host="db", database="app", source_type=engine), SecretValue("pw")
    )
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    evaluations.get_or_create("s").set_result(EvaluationResult(
        inventory=SourceInventory(tables=tables or _tables(kind)),
        assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(), target_conflicts=[]))
    conversions = SchemaConversionStore()
    conversions.get_or_create("s")
    content, runner = build_validation_screen(
        store, "s", job_manager=manager, eval_store=evaluations,
        migration_store=DataMigrationStore(), validation_store=validations,
        conversion_store=conversions,
        validator_factory=lambda _inputs: _Validator(), sync_sequences=lambda *a, **k: {},
    )
    state = validations.get_or_create("s")
    state.mode = ValidationMode.CHECKSUM
    runner()
    assert manager.wait(state.job_id, timeout=5.0) is True
    assert manager.get_status(state.job_id).status == "DONE", manager.get_error(state.job_id)
    if recheck:
        reads.clear()
        compared.clear()
        _recheck_closure(content)([CHILD])
        assert manager.wait(state.job_id, timeout=5.0) is True
    return reads, compared


@pytest.mark.parametrize("recheck", [False, True])
@pytest.mark.parametrize(("kind", "older"), [("tinyint(1)", "boolean"), ("numeric", "numeric")])
def test_a_column_an_earlier_version_created_is_compared_by_its_own_type(
    monkeypatch, kind, older, recheck
) -> None:
    reads, compared = _run(monkeypatch, kind, older, recheck=recheck)
    assert compared[CHILD]["status_id"] == older
    # One read, of the columns that follow an identity key only.
    (asked,) = reads
    assert asked[CHILD] == ["status_id"] and OTHER not in asked


@pytest.mark.parametrize("live", ["bigint", RuntimeError("target not read")])
def test_a_column_the_conversion_created_is_compared_as_bigint(monkeypatch, live) -> None:
    _reads, compared = _run(monkeypatch, "tinyint(1)", live)
    assert compared[CHILD]["status_id"] == compared[PARENT]["id"] == "plain"
    assert compared[OTHER]["flag"] == "boolean"


def test_a_recheck_without_the_referenced_table_compares_the_same_type(monkeypatch) -> None:
    _reads, compared = _run(monkeypatch, "tinyint(1)", "bigint", recheck=True)
    assert compared == {CHILD: {"id": "plain", "status_id": "plain"}}


def test_nothing_is_read_when_no_column_follows_a_key(monkeypatch) -> None:
    reads, _compared = _run(monkeypatch, "tinyint(1)", "boolean", tables=[_tables("int")[2]])
    assert reads == []
