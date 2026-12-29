# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595 Q5: the Data Migration step's PostgreSQL CDC prerequisite check follows a domain
over a domain to the type it is finally built on.

The probe behind *Every column's type can be carried by CDC* (``_PG_CDC_UNCARRYABLE_COLUMNS_SQL``)
resolved a domain one level deep: for a domain over a domain its ``bt`` was the INNER domain
(typtype 'd', in a user schema), which every branch skipped. So a column of ``app.doc_tsv`` (a
domain over ``app.tsv``, itself a domain over tsvector) passed, though CDC leaves it out of
every change event, and a chain over an unconstrained ``numeric[]``, a ``bit varying(n)`` or an
``interval[]`` was missed the same way -- a primary-key column of such a chain did not hold the
migration. Evaluation's enrich read has followed the chain since v0.1.594; the probe now reads
it with the same LATERAL (``_PG_DOMAIN_CHAIN_LATERAL``), in the same single catalog statement,
and takes the element modifier from the innermost domain, the one that declares it (a
``numeric(p,s)[]`` chain is still carried).

Unchanged on purpose: the probe's one-level NOT NULL fold (pgjdbc's getColumns reads it so),
an array OF a domain (still resolved one level), and ``cdc_catalog_drift.PG_CATALOG_SQL``
(guarded in tests/test_cdc_catalog_drift.py).

The probe and the enrich read were run read-only on PostgreSQL 13.23, 16.15 and 18.7 (local
finch containers, before this change was committed); the tests below use doubles only.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.prerequisites_postgres import (
    UNCARRYABLE_COLUMN_ARRIVES_NULL,
    UNCARRYABLE_ROW_DEAD_LETTERS,
    classify_uncarryable_cdc_column,
    uncarryable_columns_of,
)
from dsql_migrator.core.source_dialect.postgres import (
    _PG_CDC_UNCARRYABLE_COLUMNS_SQL,
    _PG_DOMAIN_CHAIN_DEPTH,
    _PG_DOMAIN_CHAIN_LATERAL,
    _pg_enrich_columns,
)
from tests.test_g153_extension_types_cdc import _probe
from tests.test_v594_domains_varchar import _EnrichConnection, _row


def _normalised(sql: str) -> str:
    return " ".join(sql.split())


def test_the_cdc_probe_follows_a_domain_chain_to_its_base() -> None:
    sql = _normalised(_PG_CDC_UNCARRYABLE_COLUMNS_SQL)
    lateral = _normalised(_PG_DOMAIN_CHAIN_LATERAL)
    assert lateral in sql
    # The chain is joined over the attribute's type, before the base-type join that reads it.
    assert sql.index("JOIN pg_catalog.pg_type t ON t.oid = a.atttypid") < sql.index(lateral)
    assert sql.index(lateral) < sql.index("JOIN pg_catalog.pg_type bt ")
    assert "ON bt.oid = CASE WHEN t.typtype = 'd' THEN dom.base_oid ELSE t.oid END" in sql
    # The element modifier is the innermost domain's: an outer domain cannot carry one.
    assert "WHEN t.typtype = 'd' THEN dom.typmod ELSE -1 END AS element_typmod" in sql
    assert "THEN t.typbasetype ELSE t.oid END" not in sql
    assert "THEN t.typtypmod" not in sql
    # Still the one-level NOT NULL fold and the one-level array-of-a-domain resolution.
    assert "(a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS not_null" in sql
    assert "ON ebt.oid = CASE WHEN et.typtype = 'd' THEN et.typbasetype ELSE et.oid END" in sql


def test_evaluation_and_the_cdc_probe_share_one_chain_reader() -> None:
    connection = _EnrichConnection([_row("id", "integer")])
    _pg_enrich_columns(
        connection, "app", [TableDef(name="t", columns=[ColumnDef(name="id", mysql_type="x")])]
    )
    lateral = _normalised(_PG_DOMAIN_CHAIN_LATERAL)
    assert lateral in connection.sql
    assert lateral in _normalised(_PG_CDC_UNCARRYABLE_COLUMNS_SQL)
    assert _PG_DOMAIN_CHAIN_DEPTH == 16
    for sql in (connection.sql, _normalised(_PG_CDC_UNCARRYABLE_COLUMNS_SQL)):
        assert sql.count("chain.depth < 16") == 1
        assert sql.count("WITH RECURSIVE") == 1
    # Both reads select the columns they use from it, by name.
    assert (
        "SELECT base_oid, typmod, pg_catalog.format_type(base_oid, typmod) AS base_typ, "
        "names AS inner_domains, not_null AS domain_not_null FROM chain ORDER BY depth DESC "
        "LIMIT 1) dom ON true"
    ) in lateral
    assert ", dom.base_typ, dom.inner_domains, dom.domain_not_null " in connection.sql


def test_the_probe_is_still_one_round_trip() -> None:
    # The row PostgreSQL returns for a column of app.doc_tsv (over app.tsv, over tsvector).
    conn, facts = _probe(
        [("app.docs", "body", "app.doc_tsv", False, "tsvector", -1, False, False)]
    )
    assert len(conn.params) == 1, "ONE catalog round trip for all selected tables"
    (column,) = facts.cdc_uncarryable_columns["app.docs"]
    assert column.column == "body"
    assert column.declared_type == "app.doc_tsv", "the column's own spelling"
    assert column.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL


# What the probe reads for a chain over each base (PostgreSQL 13-18): whether the type it is
# built on is an array, the pg_catalog name of the scalar or element, and the innermost
# domain's modifier (numeric(10,2) is 655366; bit varying(5) is 5).
_CHAIN_BASES = [
    ("tsvector", (False, "tsvector", -1), UNCARRYABLE_COLUMN_ARRIVES_NULL),
    ("numeric[]", (True, "numeric", -1), UNCARRYABLE_ROW_DEAD_LETTERS),
    ("numeric(10,2)[]", (True, "numeric", 655366), None),
    # (bit varying(5) is altered_columns_of's in both steps: the test below.)
    ("bit varying", (False, "varbit", -1), UNCARRYABLE_ROW_DEAD_LETTERS),
    ("interval[]", (True, "interval", -1), UNCARRYABLE_COLUMN_ARRIVES_NULL),
    ("text", (False, "text", -1), None),
]


@pytest.mark.parametrize("base,catalog,expected", _CHAIN_BASES)
def test_evaluation_and_the_probe_agree_on_a_chain(base, catalog, expected) -> None:
    is_array, base_name, typmod = catalog
    probe = classify_uncarryable_cdc_column(
        is_array=is_array, base_type_name=base_name, element_typmod=typmod
    )
    table = TableDef(
        name="app.docs",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="v", mysql_type="app.d2", type_kind="domain", base_type=base,
                      inner_domains=("app.d1",)),
        ],
        primary_key=["id"],
    )
    evaluation = {c.column: c.reason for c in uncarryable_columns_of(table)}.get("v")
    assert probe == evaluation == expected
