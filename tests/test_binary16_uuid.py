# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A MySQL ``BINARY(16)`` / ``VARBINARY(16)`` column changed to ``uuid`` in Schema Conversion.

Aurora DSQL has no bytea key, so this is how a table keyed by one migrates without a change
to the source. The uuid holds the 16 bytes in their order. A value of another length is
refused: its row alone, naming the column and never the value.

Doubles only: no database.
"""

from __future__ import annotations

import uuid
from typing import Optional

import pytest

from dsql_migrator.core.batched_import import OnConflictMode, _normalize_key_value
from dsql_migrator.core.exporter import ValueConverter
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import (
    _checksum_omits_column,
    _mysql_checksum_expr,
    _pg_checksum_expr,
    is_binary_uuid_key,
    reconcilable_pk_column,
)
from dsql_migrator.core.validator import _norm_pk, _source_pk_tokens, _target_pk_tokens
from dsql_migrator.core.value_range import columns_from_reason
from tests.test_full_load_edited_target_types import _both_paths, _table, _targets
from tests.test_full_load_failure_reasons import _Dsql, _refused
from tests.test_validator import (
    _SOURCE_CONFIG,
    _TARGET_CONFIG,
    _FakeSourceConnection,
    _FakeTargetConnection,
    _reconciling_validator,
)

_BYTES = [bytes(range(16)), bytes(16), b"\xff" * 16, b"\x20" + b"a" * 14 + b"\x00", b"\x00" * 15 + b"\x20"]


# --- Full Load -------------------------------------------------------------------------


@pytest.mark.parametrize("declared", ["binary(16)", "BINARY(16)", "varbinary(16)", "tinyblob", "blob"])
@pytest.mark.parametrize("value", _BYTES)
def test_sixteen_bytes_load_as_the_uuid_that_holds_them_in_order(declared, value) -> None:
    converter = ValueConverter(
        _table(ColumnDef(name="uid", mysql_type=declared)), target_types=_targets('"uid" uuid'))
    loaded = _both_paths(converter, "uid", value)
    assert type(loaded) is uuid.UUID and loaded.bytes == value
    assert _both_paths(converter, "uid", None) is None


def test_a_binary_column_that_stays_bytea_or_becomes_text_is_unchanged() -> None:
    table = _table(ColumnDef(name="uid", mysql_type="binary(16)"))
    for targets in (None, _targets('"uid" bytea'), _targets('"uid" text')):
        assert _both_paths(ValueConverter(table, target_types=targets), "uid", _BYTES[0]) is _BYTES[0]
    # A text column changed to uuid is sent as its text, by the pass-through path.
    text = ValueConverter(_table(ColumnDef(name="uid", mysql_type="char(36)")), target_types=_targets('"uid" uuid'))
    assert "uid" in text._passthrough_columns


class _UuidDsql(_Dsql):
    """Answers a batch as Aurora DSQL does: bytes in a uuid column are 42804, for every row."""

    def __init__(self, columns, uuids) -> None:
        super().__init__(columns, refuse=lambda row: (
            _refused("DatatypeMismatch", "42804",
                     'column "uid" is of type uuid but expression is of type bytea')
            if any(isinstance(row[name], bytes) for name in uuids) else None))


def _converted(table: TableDef, rows, **targets):
    return map(ValueConverter(table, target_types=targets).convert_row, rows)


@pytest.mark.parametrize("mode", [OnConflictMode.NONE, OnConflictMode.SKIP_EXISTING])
def test_a_value_of_another_length_is_refused_alone(mode) -> None:
    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int"), ColumnDef(name="uid", mysql_type="varbinary(16)")])
    values = [_BYTES[0], b"secret", _BYTES[1], b"", None, b"secret-seventeen!"]
    rows = [{"id": i, "uid": value} for i, value in enumerate(values, 1)]
    db = _UuidDsql(["id", "uid"], ["uid"])
    result = db.importer().import_rows(_converted(table, rows, uid="uuid"), table, on_conflict=mode)
    assert result.failures == 0 and result.rows_loaded == 3
    assert {k: row["uid"] for k, row in db.stored.items()} == {
        1: uuid.UUID(bytes=_BYTES[0]), 3: uuid.UUID(bytes=_BYTES[1]), 5: None}
    assert [(r.primary_key, r.error_code) for r in result.quarantine_records] == [
        ("id=2", "22P02"), ("id=4", "22P02"), ("id=6", "22P02")]
    for record in result.quarantine_records:
        assert record.message == (
            'a uuid holds exactly 16 bytes, and the source value has another length [column: "uid" uuid]')
        assert columns_from_reason(record.message) == ("uid",)


def test_a_key_of_another_length_is_refused_by_name_and_counted_once_each() -> None:
    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="varbinary(16)"), ColumnDef(name="uid", mysql_type="binary(16)")])
    rows = [{"id": b"one", "uid": _BYTES[2]}, {"id": b"two", "uid": b"x"}, {"id": _BYTES[0], "uid": _BYTES[2]}]
    db = _UuidDsql(["id", "uid"], ["id", "uid"])
    result = db.importer().import_rows(_converted(table, rows, id="uuid", uid="uuid"), table)
    assert list(db.stored) == [uuid.UUID(bytes=_BYTES[0])]
    assert [r.primary_key for r in result.quarantine_records] == ["id=<withheld>"] * 2
    assert result.quarantined == 2
    assert [columns_from_reason(r.message) for r in result.quarantine_records] == [("id",), ("id", "uid")]


def test_a_table_of_other_lengths_stops_at_the_cap_and_says_why() -> None:
    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int"), ColumnDef(name="uid", mysql_type="binary(20)")])
    db = _UuidDsql(["id", "uid"], ["uid"])
    result = db.importer(cap=3).import_rows(
        _converted(table, [{"id": i, "uid": b"secret".ljust(20)} for i in range(40)], uid="uuid"), table)
    assert result.failures >= 1 and result.quarantined == 3
    assert result.first_error_code == "22P02"
    assert "a uuid holds exactly 16 bytes" in result.first_error and "secret" not in result.first_error


def test_a_retried_batch_finds_the_keys_it_already_loaded() -> None:
    table = TableDef(name="app.t", primary_key=["id"], columns=[ColumnDef(name="id", mysql_type="binary(16)")])
    db = _UuidDsql(["id"], ["id"])
    db.stored = {uuid.UUID(bytes=_BYTES[0]): {"id": uuid.UUID(bytes=_BYTES[0])}}
    result = db.importer().import_rows(
        _converted(table, [{"id": value} for value in _BYTES], id="uuid"), table,
        on_conflict=OnConflictMode.SKIP_EXISTING)
    assert result.failures == 0 and result.rows_loaded == len(_BYTES) - 1
    assert len(db.stored) == len(_BYTES)
    assert _normalize_key_value(uuid.UUID(bytes=_BYTES[0]), 2950) == uuid.UUID(bytes=_BYTES[0])


def test_another_refusal_of_the_batch_still_splits_it() -> None:
    table = TableDef(name="app.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int"), ColumnDef(name="uid", mysql_type="binary(16)")])
    db = _Dsql(["id", "uid"], refuse=lambda row: (
        _refused("DataException", "22000", "refused") if row["id"] == 2 else None))
    result = db.importer().import_rows(
        _converted(table, [{"id": i, "uid": _BYTES[0]} for i in (1, 2, 3)], uid="uuid"), table)
    assert sorted(db.stored) == [1, 3]
    assert [r.error_code for r in result.quarantine_records] == ["22000"]


# --- Validation ------------------------------------------------------------------------


def _text(value: bytes) -> str:
    return str(uuid.UUID(bytes=value))


def _keyed(declared: str = "binary(16)", applied: Optional[str] = "uuid") -> TableDef:
    return TableDef(name="t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type=declared, target_type=applied)])


@pytest.mark.parametrize("declared", ["binary(16)", "VARBINARY(16)", "binary(20)", "blob"])
def test_the_checksum_compares_the_32_digits_of_the_bytes(declared) -> None:
    column = ColumnDef(name="uid", mysql_type=declared, target_type="uuid")
    assert not _checksum_omits_column(column, False)
    assert _mysql_checksum_expr(column) == "LOWER(HEX(`uid`))"
    assert _pg_checksum_expr(column, False).as_string(None) == (
        "lower(replace(replace(replace((\"uid\")::text, '-', ''), '{', ''), '}', ''))")
    # A PostgreSQL source has no such pair, and a geometry's bytes are no uuid.
    assert _checksum_omits_column(ColumnDef(name="uid", mysql_type="bytea", target_type="uuid"), True)
    assert _checksum_omits_column(ColumnDef(name="uid", mysql_type="point", target_type="uuid"), False)


@pytest.mark.parametrize("declared, applied, reconciled", [
    ("binary(16)", "uuid", True), ("varbinary(16)", "uuid", True), ("BINARY(16)", "uuid", True),
    ("binary(16)", "text", False), ("binary(16)", "bytea", False), ("binary(16)", None, False),
    ("char(36)", "uuid", False), ("uuid", "uuid", False), ("int", "bigint", True), ("int", None, True),
    ("int", "text", False),
])
def test_a_binary_key_held_as_a_uuid_is_reconciled(declared, applied, reconciled) -> None:
    assert (reconcilable_pk_column(_keyed(declared, applied)) == "id") is reconciled


def _reconcile(source: list, target: list):
    table = _keyed("varbinary(16)")
    report = _reconciling_validator(
        _FakeSourceConnection(counts={"t": len(source)}, pk_sets={"t": source}),
        _FakeTargetConnection(counts={"t": len(target)}, pk_sets={"t": [_text(v) for v in target]}),
    ).validate(_SOURCE_CONFIG, _TARGET_CONFIG, [table], reconcile=True)
    return report.items[0]


def test_reconciliation_merges_the_keys_in_the_order_of_their_bytes() -> None:
    item = _reconcile(_BYTES, _BYTES)
    assert item.reconcile_applicable and item.matched
    assert (item.reconcile.source_count, item.reconcile.target_count) == (5, 5)

    short, lost, extra = b"abc", _BYTES[0], b"\x7f" * 16
    item = _reconcile([*_BYTES, short], [v for v in _BYTES if v != lost] + [extra])
    assert item.matched is False
    assert (item.reconcile.missing_on_target, item.reconcile.extra_on_target) == (2, 1)
    assert item.reconcile.missing_sample == [_text(lost), "\\x616263"]
    assert item.reconcile.extra_sample == [_text(extra)]


def test_the_row_sample_names_a_key_alike_on_both_ends() -> None:
    table = _keyed()
    source = _FakeSourceConnection(pk_tokens={"t": [(v, 7) for v in _BYTES]})
    target = _FakeTargetConnection(pk_tokens={"t": [(uuid.UUID(bytes=v), 7) for v in _BYTES]})
    tokens = _source_pk_tokens(source, table, "id", 10)
    assert tokens == _target_pk_tokens(target, table, "id", 10) == {_text(v): "7" for v in _BYTES}
    assert _norm_pk(uuid.UUID(bytes=_BYTES[0])) == _text(_BYTES[0])
    assert is_binary_uuid_key(table, "id") and not is_binary_uuid_key(table, "other")
