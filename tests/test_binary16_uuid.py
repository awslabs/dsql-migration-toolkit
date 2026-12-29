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
from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.ddl_text import with_uuid_defaults
from dsql_migrator.core.exporter import ValueConverter
from dsql_migrator.core.models import (
    ColumnDef,
    ForeignKeyDef,
    IndexDef,
    SourceInventory,
    TableDef,
)
from dsql_migrator.core.validation_sql import (
    _checksum_omits_column,
    _mysql_checksum_expr,
    _pg_checksum_expr,
    is_binary_uuid_key,
    reconcilable_pk_column,
)
from dsql_migrator.core.validator import _norm_pk, _source_pk_tokens, _target_pk_tokens
from dsql_migrator.core.value_range import columns_from_reason
from dsql_migrator.ui.schema_conversion import (
    SchemaConversionState,
    effective_table_notes,
    render_target_ddl,
)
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


# --- Evaluation and Schema Conversion --------------------------------------------------

_SWAPPED = "one that the application wrote with UUID_TO_BIN(x, 1) shows the parts of its time swapped"


def _orders(**id_column) -> TableDef:
    return TableDef(
        name="shop.orders", primary_key=["id"],
        columns=[
            ColumnDef(name="id", mysql_type="binary(16)", nullable=False, **id_column),
            ColumnDef(name="cust", mysql_type="varbinary(16)"),
            ColumnDef(name="n", mysql_type="int"),
        ],
        indexes=[IndexDef(name="ux", columns=["cust", "n"], unique=True)],
        foreign_keys=[ForeignKeyDef(
            name="fk", columns=["cust"], referenced_table="shop.customers", referenced_columns=["id"])],
    )


def _bytea_notes(notes) -> list:
    return [n for n in notes if "bytea" in n.message or "no uuid" in n.message]


def test_the_note_and_the_finding_say_to_change_the_columns_to_uuid() -> None:
    table = _orders()
    (note,) = _bytea_notes(SchemaConverter().convert_table(table).warnings)
    assert "change id to uuid in the target DDL before applying, and the columns that reference it too" in note.message
    assert "change cust to uuid in the target DDL to have an index there" in note.message
    assert _SWAPPED in note.message
    (item,) = CompatibilityAssessor().assess(SourceInventory(tables=[table])).items
    (concern,) = [c for c in item.concerns if c.rule_id == "BYTEA_KEY"]
    assert concern.risk == note.message
    assert "change id to uuid" in concern.recommendation and "references it" in concern.recommendation


_LENGTH = (
    "Change {} to uuid only if every value has 16 bytes: Full Load and CDC refuse a value of "
    "another length, such as an IPv4 address from INET6_ATON(), which has 4."
)


@pytest.mark.parametrize("primary_key", [True, False])
def test_a_varbinary_becomes_a_uuid_only_if_every_value_has_16_bytes(primary_key) -> None:
    def advice(declared: str) -> "tuple[str, str]":
        table = TableDef(
            name="shop.hosts",
            primary_key=["ip"] if primary_key else ["n"],
            columns=[ColumnDef(name="ip", mysql_type=declared), ColumnDef(name="n", mysql_type="int")],
            indexes=[] if primary_key else [IndexDef(name="ix", columns=["ip"], unique=False)],
        )
        (note,) = _bytea_notes(SchemaConverter().convert_table(table).warnings)
        (item,) = CompatibilityAssessor().assess(SourceInventory(tables=[table])).items
        (concern,) = [c for c in item.concerns if c.rule_id == "BYTEA_KEY"]
        assert "uuid" in note.message and "uuid" in concern.recommendation
        return note.message, concern.recommendation

    assert all(_LENGTH.format("ip") in text for text in advice("varbinary(16)"))
    # MySQL pads a BINARY value to its length.
    assert not any("only if every value" in text for text in advice("binary(16)"))


@pytest.mark.parametrize("declared", ["binary(20)", "varbinary(32)", "binary(1)", "tinyblob"])
def test_another_binary_key_keeps_its_advice(declared) -> None:
    table = TableDef(name="shop.t", primary_key=["id"], columns=[ColumnDef(name="id", mysql_type=declared)])
    (note,) = _bytea_notes(SchemaConverter().convert_table(table).warnings)
    assert note.message.endswith(
        "change the key column to a keyable type (store it as text, a uuid, or a hash) before applying.")
    (item,) = CompatibilityAssessor().assess(SourceInventory(tables=[table])).items
    assert item.recommendation.startswith("Plan a re-key before migrating")


def test_a_key_with_one_column_of_16_bytes_says_which() -> None:
    table = TableDef(name="shop.t", primary_key=["h", "id"], columns=[
        ColumnDef(name="h", mysql_type="binary(32)"), ColumnDef(name="id", mysql_type="binary(16)")])
    (note,) = _bytea_notes(SchemaConverter().convert_table(table).warnings)
    assert "(store it as text, a uuid, or a hash) before applying (id: a uuid)" in note.message


def _edit(table: TableDef, change) -> "tuple[str, list]":
    conversion = SchemaConverter().convert_table(table)
    state = SchemaConversionState()
    state.set_edited_target_ddl(table.name, change(render_target_ddl(conversion)))
    stored = state.get_edited_target_ddl(table.name)
    return stored, _bytea_notes(effective_table_notes(table, conversion.warnings, stored))


_INDEX = 'CREATE UNIQUE INDEX ASYNC "ux" ON "shop"."orders" ("cust", "n");'


def test_the_note_goes_with_the_edit_and_the_index_it_left_out_is_named() -> None:
    table = _orders()
    stored, (note,) = _edit(table, lambda ddl: ddl.replace("BYTEA", "UUID"))
    assert "BYTEA" not in stored
    assert note.message == (
        "The target DDL has no index ux: it was left out while cust converted to bytea, which "
        f"Aurora DSQL cannot index. Add it: {_INDEX} Without it, duplicate values are accepted.")
    assert _edit(table, lambda ddl: f"{ddl.replace('BYTEA', 'UUID')}\n\n{_INDEX}")[1] == []
    renamed = _INDEX.replace('"ux"', '"by_customer"')
    assert _edit(table, lambda ddl: f"{ddl.replace('BYTEA', 'UUID')}\n\n{renamed}")[1] == []


def test_what_stays_bytea_keeps_its_note() -> None:
    _, (note,) = _edit(_orders(), lambda ddl: ddl.replace('"id" BYTEA', '"id" UUID'))
    assert "the primary key" not in note.message and "index(es) ux are on bytea" in note.message
    _, notes = _edit(_orders(), lambda ddl: ddl.replace('"cust" BYTEA', '"cust" UUID'))
    assert "the primary key includes id" in notes[0].message and "has no index ux" in notes[1].message
    # An edit of something else changes nothing.
    _, (note,) = _edit(_orders(), lambda ddl: ddl.replace('"n" INT', '"n" BIGINT'))
    assert "the primary key includes id" in note.message and "are on bytea" in note.message


def test_an_edited_table_is_applied_with_its_uuid_key() -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.schema_conversion_apply import build_apply_objects, override_apply_objects

    table = _orders()
    result = SchemaConverter(source_type=SourceType.MYSQL).convert(SourceInventory(tables=[table]))
    stored, _notes = _edit(table, lambda ddl: ddl.replace("BYTEA", "UUID"))
    (unit,) = override_apply_objects(build_apply_objects(result), {table.name: stored})
    assert unit.skip_reason is None
    assert any('"id" UUID NOT NULL' in ddl for ddl in unit.ddls)


_LITERAL = "00112233445566778899aabbccddeeff"


@pytest.mark.parametrize("declared, default, written", [
    ("binary(16)", f"x'{_LITERAL}'", " DEFAULT '00112233-4455-6677-8899-aabbccddeeff'"),
    ("binary(16)", f"0x{_LITERAL}", " DEFAULT '00112233-4455-6677-8899-aabbccddeeff'"),
    # MySQL fills a BINARY(16) with 0x00.
    ("binary(16)", "0x61", " DEFAULT '61000000-0000-0000-0000-000000000000'"),
    ("varbinary(16)", "x'616263'", ""),
    ("varbinary(16)", None, ""),
])
def test_a_literal_default_is_a_uuid_or_is_left_out_with_a_note(declared, default, written) -> None:
    table = TableDef(name="shop.t", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="int"),
        ColumnDef(name="uid", mysql_type=declared, nullable=False, default=default)])
    stored, notes = _edit(table, lambda ddl: ddl.replace("BYTEA", "uuid"))
    assert f'"uid" uuid NOT NULL{written},' in stored
    expected = [
        "The DEFAULT of uid is not 16 bytes, so it is no uuid: the column is created without a default."
    ] if default and not written else []
    assert [n.message for n in notes] == expected
    # One that the user typed is kept, and has no such note.
    stored, notes = _edit(table, lambda ddl: ddl.replace(
        "BYTEA NOT NULL", "uuid NOT NULL DEFAULT gen_random_uuid()").replace(r" DEFAULT '\x616263'", ""))
    assert "gen_random_uuid()" in stored and notes == []


def test_only_a_uuid_column_has_its_bytea_default_rewritten() -> None:
    for kept in (rf"BYTEA DEFAULT '\x{_LITERAL}'", rf"TEXT DEFAULT '\x{_LITERAL}'", "UUID DEFAULT gen_random_uuid()"):
        assert with_uuid_defaults(kept) == kept
    assert with_uuid_defaults(rf"UUID DEFAULT '\x{_LITERAL}'::bytea NOT NULL") == (
        "UUID DEFAULT '00112233-4455-6677-8899-aabbccddeeff' NOT NULL")


@pytest.mark.parametrize("expression", ["uuid_to_bin(uuid())", "uuid_to_bin(uuid(),1)", "uuid_to_bin(uuid(), true)"])
def test_a_default_that_makes_a_uuid_names_the_one_to_use(expression) -> None:
    def note(declared: str) -> str:
        table = TableDef(name="shop.t", primary_key=["n"], columns=[
            ColumnDef(name="n", mysql_type="int"),
            ColumnDef(name="uid", mysql_type=declared, default=expression, default_is_expression=True)])
        (warning,) = [w for w in SchemaConverter().convert_table(table).warnings if "expression default" in w.message]
        return warning.message

    assert "change the column to uuid and give it DEFAULT gen_random_uuid()" in note("binary(16)")
    assert "gen_random_uuid" not in note("varbinary(40)")


# --- A sink plugin that cannot write it ------------------------------------------------

_ORDERS_UID = '"shop"."orders" (column "uid", uuid)'


def _uid_inventory() -> SourceInventory:
    return SourceInventory(tables=[
        TableDef(name="shop.orders", primary_key=["id"], columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="uid", mysql_type="binary(16)"),
        ]),
    ])


@pytest.fixture
def _uid_state(monkeypatch):
    """A Data Migration state whose only table has a BINARY(16) held as ``target``."""
    from types import SimpleNamespace

    from tests import test_sink_plugin_v61 as v61

    monkeypatch.setattr(v61, "_NAMES", ["shop.orders"])
    monkeypatch.setattr(v61, "_inventory", _uid_inventory)

    def _state(*, target: str = "uuid", **kwargs):
        applied = {"shop.orders": SimpleNamespace(
            target_ddl=f'CREATE TABLE "shop"."orders" ("id" bigint PRIMARY KEY, "uid" {target})')}
        live = {"shop.orders": {"id": "bigint", "uid": target}}
        state = v61._edited_state(applied=applied, live=live, **kwargs)
        state.cdc_catalog_baseline = lambda: SimpleNamespace(inventory=_uid_inventory())
        return state

    return _state


def test_only_a_binary_column_held_as_uuid_is_found() -> None:
    from types import SimpleNamespace

    from dsql_migrator.core.cdc import BINARY_AS_UUID
    from dsql_migrator.ui.data_migration._models import cdc_edited_type_columns

    def _found(source: str, target: str):
        inventory = SourceInventory(tables=[TableDef(name="shop.t", primary_key=["id"], columns=[
            ColumnDef(name="id", mysql_type=source, nullable=False)])])
        applied = {"shop.t": SimpleNamespace(
            target_ddl=f'CREATE TABLE "shop"."t" ("id" {target} PRIMARY KEY)')}
        return cdc_edited_type_columns(["shop.t"], inventory=inventory, applied=applied)

    for source in ("binary(16)", "varbinary(16)"):
        assert _found(source, "uuid") == [("shop.t", "id", "uuid", BINARY_AS_UUID)]
        assert _found(source, "bytea") == []
    # A key changed to text is the other kind, as before.
    assert _found("binary(16)", "text") == [("shop.t", "id", "text", True)]


def test_the_warning_says_bytes_and_asks_for_the_plugin_that_writes_them() -> None:
    from dsql_migrator.core import cdc

    entries = [("shop.orders", "uid", "uuid", cdc.BINARY_AS_UUID), ("shop.t", "u", "uuid", False)]
    for older in ("v60", "v61", None):
        _header, body = cdc.edited_type_warning(entries, sink_plugin=older)
        assert f"{_ORDERS_UID}: the source column holds bytes" in body
        assert "older than v62 cannot write bytes into a uuid" in body
        assert "a key stays uuid" in body
        # v61 writes text into a uuid column already.
        assert ("holds text" in body) is (older != "v61")
    assert cdc.edited_type_warning(entries, sink_plugin="v62") is None


@pytest.mark.parametrize("plugin", ["v60", "v61"])
def test_data_migration_says_it_before_the_load_and_before_start_cdc(
    monkeypatch, _uid_state, plugin
) -> None:
    from dsql_migrator.ui.data_migration import pre_load_edited_type_warning
    from tests.test_sink_plugin_v61 import _dialog, _Jobs, _session, _start_section

    _header, body = pre_load_edited_type_warning(
        _uid_state(plugin=plugin, loaded=False), _Jobs({}), _session(), _uid_inventory())
    assert _ORDERS_UID in body and "Before you load" in body
    ((tone, body),), start = _start_section(monkeypatch, _uid_state(plugin=plugin))
    assert tone == "warning" and _ORDERS_UID in body
    assert "disable" not in start.props_seen
    _ui, hits, reads = _dialog(
        monkeypatch, _uid_state(plugin=plugin), {"shop.orders": {"uid": "uuid"}})
    assert reads == [{"shop.orders": ["uid"]}] and _ORDERS_UID in hits[0][1]


@pytest.mark.parametrize("kwargs", [{"plugin": "v62"}, {"plugin": "v61", "target": "bytea"}],
                         ids=["v62", "bytea"])
def test_data_migration_says_nothing_otherwise(monkeypatch, _uid_state, kwargs) -> None:
    from dsql_migrator.ui.data_migration import pre_load_edited_type_warning
    from tests.test_sink_plugin_v61 import _Jobs, _session, _start_section

    assert pre_load_edited_type_warning(
        _uid_state(loaded=False, **kwargs), _Jobs({}), _session(), _uid_inventory()) is None
    hits, _start = _start_section(monkeypatch, _uid_state(**kwargs))
    assert hits == []


def test_the_runbook_offers_the_redeploy_only_where_it_helps(_uid_state) -> None:
    from dsql_migrator.ui.data_migration._cdc_drift_fix import _edited_type_runbook

    def _text(**kwargs):
        return _edited_type_runbook("shop.orders", _uid_state(**kwargs), tables={"shop.orders"},
                                    is_pg=False, cdc_only=False)

    assert "older than v62 cannot write a BINARY or VARBINARY value" in _text(plugin="v61")
    assert "Delete CDC infrastructure" in _text(plugin="v60")
    for kwargs in ({"plugin": "v62"}, {"plugin": "v61", "target": "bytea"}):
        assert "Delete CDC infrastructure" not in _text(**kwargs)


def test_the_sink_refuses_another_length_in_the_words_of_full_load() -> None:
    from pathlib import Path

    from dsql_migrator.core.batched_import import _NOT_A_UUID_REASON

    rule = (Path(__file__).resolve().parents[1] / "connectors/dsql-sink/src/main/java/dev"
            / "dsqlmigrator/connect/ValueFit.java").read_text("utf-8")
    assert f'NOT_A_UUID("{_NOT_A_UUID_REASON}")' in rule


def test_the_plugin_history_says_which_sink_writes_it() -> None:
    from pathlib import Path

    from dsql_migrator.core import s3_provision

    source = Path(s3_provision.__file__).read_text("utf-8")
    note = source.split("\n# v62 (", 1)[1].split('PLUGIN_VERSION = "v62"', 1)[0]
    assert "BINARY or VARBINARY value of 16 bytes for a uuid column" in note


# --- Foreign keys that reference it ----------------------------------------------------

def test_the_child_column_needs_the_same_change() -> None:
    from dsql_migrator.core.prerequisites import (
        ForeignKeyColumns,
        PrerequisiteStatus,
        check_foreign_key_types,
    )

    def _key(child: str) -> ForeignKeyColumns:
        return ForeignKeyColumns(
            table="shop.orders", column="cust", column_type=child,
            referenced_table="shop.cust", referenced_column="id", referenced_type="uuid")

    assert check_foreign_key_types([_key("uuid")], {}) == []
    (row,) = check_foreign_key_types([_key("bytea")], {})
    assert row.status is PrerequisiteStatus.FAIL
    assert "bytea" in row.detail and "uuid" in row.remediation


def test_the_cdc_chat_names_the_sink_version_for_a_binary_uuid_on_a_mysql_source_only():
    from dsql_migrator.core.ai_prompts import _cdc_recovery_context

    mysql, postgres = _cdc_recovery_context("MySQL"), _cdc_recovery_context("PostgreSQL")
    assert "v62 for a BINARY or VARBINARY changed to uuid" in mysql
    assert "not a binary key: Aurora DSQL refuses bytea there" in mysql
    assert "older than v61: set it back to its converted type, or Delete" in postgres
    assert "BINARY" not in postgres
