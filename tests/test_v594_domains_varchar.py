# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.594: PostgreSQL domains in Validation.

* Validation reconciles the keys of a table whose primary key is a PostgreSQL domain over an
  integer type. The record-level reconcile is limited to a single integer key, and it judged
  the key by the domain's NAME (``app.order_id``), so such a table was compared by count
  (and checksum) only: a mismatch never listed the missing and extra keys, and the report
  called the table not eligible. The key is now judged by the domain's base type
  (``base_type``, set only for a domain), as the Full Load reader's shard-key check already
  is. A domain over a non-integer type is still not reconciled.

Doubles only: no database, no AWS.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional

import pytest

from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import integer_pk_column
from tests.test_g138_composite_validation import (
    _PG_SOURCE,
    _TARGET,
    PgDouble,
    _PgSqla,
    _Table,
    _validator,
)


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
