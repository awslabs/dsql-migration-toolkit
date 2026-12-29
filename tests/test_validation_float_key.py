# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Validation reads a MySQL FLOAT key by its exact value.

MySQL prints 6 digits of a FLOAT, so 1234567 and 1234568 both read as 1234570: a page that
starts after that number misses or repeats rows, and the row-diff sample takes the two rows
for one. A DOUBLE(M,D) is printed with D decimals and can miss its number by the last bit.
``f * 1e0`` is the number itself. The doubles below return what the servers return;
no database is reached.
"""

from __future__ import annotations

import datetime
import struct
from decimal import Decimal

import pytest

import dsql_migrator.core.validator as v
from dsql_migrator.core.models import ColumnDef, RowDiffFinding, RowDiffKind, TableDef
from dsql_migrator.core.source_dialect import MySQLSourceDialect
from dsql_migrator.core.validation_sql import (
    build_mysql_composite_boundary_sql,
    build_mysql_page_checksum_next_sql,
    build_mysql_pk_token_sql,
    build_pg_pk_token_sql,
)
from tests.test_g138_composite_validation import MySqlDouble, _Result, _Table, _tok

_MY = MySQLSourceDialect()


def _f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def _table_of(key_type: str = "float", target: "str | None" = None, name: str = "f") -> TableDef:
    return TableDef(name="app.t", primary_key=[name], columns=[
        ColumnDef(name=name, mysql_type=key_type, target_type=target),
        ColumnDef(name="v", mysql_type="int")])


# ---------------------------------------------------------------------------
# The statements
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("key_type", ["float", "FLOAT unsigned", "float(7,4)", "double(12,4)"])
def test_the_key_is_selected_as_a_double_and_compared_and_sorted_as_itself(key_type) -> None:
    table = _table_of(key_type)
    page = build_mysql_page_checksum_next_sql(table, "f")
    assert "MAX(page_pk * 1e0)" in page
    assert "WHERE `f` > :last ORDER BY `f` LIMIT" in page
    assert build_mysql_pk_token_sql(table, "f").startswith("SELECT `f` * 1e0 AS pk, ")
    composite = table.model_copy(update={"primary_key": ["v", "f"]})
    assert build_mysql_composite_boundary_sql(composite).startswith("SELECT `v`, `f` * 1e0 FROM ")


def test_a_float_key_named_like_the_alias_is_sorted_by_the_column() -> None:
    sql = build_mysql_pk_token_sql(_table_of(name="pk"), "pk")
    assert sql.startswith("SELECT `pk` * 1e0 AS pk, ")
    assert sql.endswith("FROM `app`.`t` ORDER BY `app`.`t`.`pk` LIMIT :sample_size")


@pytest.mark.parametrize("key_type", ["int", "double", "double unsigned", "decimal(10,2)"])
def test_any_other_key_is_selected_as_itself(key_type) -> None:
    table = _table_of(key_type)
    assert "1e0" not in build_mysql_page_checksum_next_sql(table, "f")
    assert "1e0" not in build_mysql_composite_boundary_sql(table)
    sql = build_mysql_pk_token_sql(table, "f")
    assert sql.startswith("SELECT `f` AS pk, ")
    assert sql.endswith("FROM `app`.`t` ORDER BY `f` LIMIT :sample_size")


@pytest.mark.parametrize("key_type, target, as_text", [
    ("char(9)", None, True), ("varchar(9)", "char(9)", True), ("char(9)", "varchar(9)", False),
    ("varchar(9)", None, False), ("int", None, False),
])
def test_the_target_reads_a_char_key_without_its_padding(key_type, target, as_text) -> None:
    sql = build_pg_pk_token_sql(_table_of(key_type, target), "f", 10).as_string(None)
    assert sql.startswith('SELECT "f"::text AS pk, ' if as_text else 'SELECT "f" AS pk, ')


@pytest.mark.parametrize("key_type, target, widened", [
    ("float", None, True), ("float", "real", True), ("float", "double precision", False),
    ("float", "numeric(20,6)", False), ("float", "text", False), ("double", "real", False),
])
def test_the_target_reads_a_real_as_the_number_it_holds(key_type, target, widened) -> None:
    sql = build_pg_pk_token_sql(_table_of(key_type, target), "f", 10).as_string(None)
    assert sql.startswith('SELECT CAST("f" AS double precision)') is widened
    assert sql.startswith('SELECT "f" AS pk, ') is not widened


# ---------------------------------------------------------------------------
# The pages: every row once
# ---------------------------------------------------------------------------


class _SixDigits(MySqlDouble):
    """Returns 6 digits of a FLOAT unless the statement multiplies it by ``1e0``."""

    def execute(self, statement: object, parameters: object = None) -> _Result:
        sql, answer = str(statement), super().execute(statement, parameters)
        if " * 1e0" in sql or not any(
            marker in sql for marker in ("SUM(page_tok)", "LIMIT 1 OFFSET :off")):
            return answer
        return _Result([tuple(float(f"{x:.6g}") if isinstance(x, float) else x for x in row)
                        for row in answer.fetchall()])


_WHOLE = [1234560.0 + k for k in range(20)]
_FRACTIONS = [_f32(0.01 + 0.03 * k) for k in range(20)]


@pytest.mark.parametrize("floats", [_WHOLE, _FRACTIONS])
@pytest.mark.parametrize("key", [("f",), ("f", "n"), ("n", "f")])
@pytest.mark.parametrize("page", [1, 3, 7])
def test_every_page_starts_after_the_last_key_of_the_one_before(floats, key, page, caplog) -> None:
    rows = [{"f": f, "n": n, "v": 1} for f in floats for n in range(1 if key == ("f",) else 3)]
    table = _Table("app.t", key, rows, types={"f": "float", "n": "int", "v": "int"})
    double = _SixDigits(table)
    total = v._source_checksum(double, table.tabledef(), page, dialect=_MY,
                               expected_rows=len(rows))
    assert total == str(sum(_tok(r) for r in rows))
    assert not caplog.records  # no page was read twice, so none fell back to one statement
    pages = sum("SUM(page_tok)" in s or "SUM(ck_tok)" in s for s, _ in double.executed)
    assert pages == len(rows) // page + 1


# ---------------------------------------------------------------------------
# The row-diff sample: the two sides spell a key the same way
# ---------------------------------------------------------------------------


class _Source:
    def __init__(self, keys: list) -> None:
        self.keys = keys

    def execute(self, _statement: object, _parameters: object) -> list[tuple]:
        return [(key, f"t{i}") for i, key in enumerate(self.keys)]


class _Target(_Source):
    def cursor(self) -> "_Target":
        return self

    def execute(self, *_args: object) -> None:  # type: ignore[override]
        return None

    def fetchall(self) -> list[tuple]:
        return [(key, f"t{i}") for i, key in enumerate(self.keys)]

    def close(self) -> None:
        return None


_KEYS = [_f32(0.1), 1.5, 1234567.0, 1234568.0, _f32(3e-5)]


@pytest.mark.parametrize("key_type, target, stored", [
    ("float", None, _KEYS),  # CAST(real AS double precision), as the source's
    ("float", "double precision", _KEYS),
    ("float", "numeric(20,6)", [Decimal("0.100000"), Decimal("1.500000"), Decimal("1234567.000000"),
                                Decimal("1234568.000000"), Decimal("0.000030")]),
    ("float", "text", ["0.1", "1.5", "1.234567e+06", "1.234568e+06", "3e-05"]),
    ("float", "bigint", [0, 1, 1234567, 1234568, 3]),
])
def test_equal_keys_are_no_finding(key_type, target, stored) -> None:
    source = _KEYS if target != "bigint" else [0.0, 1.0, 1234567.0, 1234568.0, 3.0]
    sample = v._diff_pks(_Source(source), _Target(stored), _table_of(key_type, target), 10, _MY)
    assert sample.findings == []


def test_a_missing_row_is_named_by_its_own_key() -> None:
    sample = v._diff_pks(_Source([1234567.0, 1234568.0]), _Target([1234567.0]), _table_of(), 10, _MY)
    assert [(f.pk, f.kind) for f in sample.findings] == [
        ("1234568", RowDiffKind.MISSING_ON_TARGET)]


def test_a_key_with_a_fraction_keeps_it() -> None:
    assert [v._norm_pk(x) for x in (
        Decimal("1.25"), Decimal("1.750"), Decimal("7.00"), Decimal("1E+3"), Decimal("-0.5"),
        1.25, 7.0, 7, "007", "a", float("inf"), datetime.date(2024, 1, 2),
    )] == ["1.25", "1.75", "7", "1000", "-0.5", "1.25", "7", "7", "7", "a", "inf", "2024-01-02"]


def test_source_keys_that_read_the_same_are_not_one_row() -> None:
    assert v._tokens_by_key([(7, "a"), (Decimal("7.0"), "b"), (8, "c")]) == {"7": "a+b", "8": "c"}


def test_the_empty_string_is_a_key() -> None:
    table = _table_of("varchar(9)")
    sample = v._diff_pks(_Source(["", "a"]), _Target(["a"]), table, 10, _MY)
    assert [(f.pk, f.kind) for f in sample.findings][0] == ("", RowDiffKind.MISSING_ON_TARGET)
    assert RowDiffFinding(pk="", kind=RowDiffKind.EXTRA_ON_TARGET).pk == ""
