# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 14: the Data Migration step's PostgreSQL CDC check names an array of a
domain, which Debezium leaves out of every change event.

The probe behind *Every column's type can be carried by CDC* (``_PG_CDC_UNCARRYABLE_COLUMNS_SQL``)
graded an array of a domain by the domain's base, one level down: ``app.tdom[]`` (a domain
over text) and ``app.idom[]`` (over int) passed, ``app.ttz[]`` (over timetz) was graded as
dead-lettering, and an array of a domain over a domain was not returned at all (v0.1.595's
known issue). The bundled Debezium 2.7.4 connector builds an array's element schema from the
element type's own JDBC type, which for a domain is DISTINCT, and has no schema for that: it
logs "No converter found for column ... The column will not be part of change events for that
table" and leaves the column out of every change event, whatever the domain is built on.

Checked locally (PRE-L3) with the committed PostgreSQL source plugin on Kafka Connect 3.7.0 and
PostgreSQL 16.15, pgoutput, the stack's value settings: ``a app.tdom[]``, ``b app.idom[]``,
``c app.m2[]`` (over ``app.m1``, over money), ``d app.ttz[]``, ``e app.n2[]`` (over
``app.n1``, over numeric), ``f app.m1[]``, ``g app.n1[]`` and ``h app.t2[]`` (over
``app.tdom``) were absent from every insert and update event, each logged as above, while
``text[]``, ``int[]``, ``numeric[]``, ``timetz[]`` and a scalar ``app.tdom`` / ``app.m2``
column were carried. Checked the same way for this change: a NOT NULL array of a domain over
``bit(3)``, an array of a domain over ``numeric(10,2)`` and a domain over an array of a domain
were absent too, and the connector kept running. So the probe now returns every array whose
element is a domain (a new ``element_domain`` column, read from the element type it already
joins) and the classifier grades each one as arriving NULL, left out of the event. Evaluation,
whose inventory records no array element kind, still does not see one (a miss, never a false
alarm).

The rows below are what the probe's statement returned, read-only, on a local PostgreSQL 16.15
container with those fixtures (old statement: only ``d``, ``f``, ``g``, ``bits`` and ``nf`` of
them, graded by the domain's base); the tests use doubles only.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import ColumnDef, PrerequisiteStatus, TableDef
from dsql_migrator.core.prerequisites_postgres import (
    UNCARRYABLE_COLUMN_ARRIVES_NULL,
    UNCARRYABLE_ROW_DEAD_LETTERS,
    check_columns_replicable,
    classify_uncarryable_cdc_column,
    connector_stopping_columns,
    uncarryable_columns_of,
)
from dsql_migrator.core.source_dialect.postgres import _PG_CDC_UNCARRYABLE_COLUMNS_SQL
from tests.test_g153_extension_types_cdc import _facts, _probe


def _normalised(sql: str) -> str:
    return " ".join(sql.split())


# (qname, column, declared_type, is_array, base name, element atttypmod, not_null,
# outside_catalog, element_domain) -- what the probe returns on PostgreSQL 16.15 for the arrays
# of a domain above (with ``app`` off the search path). ``oa`` is a domain over ``app.tdom[]``.
_ARRAYS_OF_A_DOMAIN = [
    ("app.items", "a", "app.tdom[]", True, "text", -1, False, False, True),
    ("app.items", "b", "app.idom[]", True, "int4", -1, False, False, True),
    ("app.items", "c", "app.m2[]", True, "m1", -1, False, True, True),
    ("app.items", "d", "app.ttz[]", True, "timetz", -1, False, False, True),
    ("app.items", "e", "app.n2[]", True, "n1", -1, False, True, True),
    ("app.items", "f", "app.m1[]", True, "money", -1, False, False, True),
    ("app.items", "g", "app.n1[]", True, "numeric", -1, False, False, True),
    ("app.items", "h", "app.t2[]", True, "tdom", -1, False, True, True),
    ("app.items", "nf", "app.nfix[]", True, "numeric", -1, False, False, True),
    ("app.items", "oa", "app.outer_arr", True, "text", -1, False, False, True),
]


def test_the_probe_returns_every_array_whose_element_is_a_domain() -> None:
    sql = _normalised(_PG_CDC_UNCARRYABLE_COLUMNS_SQL)
    # The flag is the ninth column, read from the element type already joined (no new join).
    assert (
        "<> 'pg_catalog'::regnamespace) AS outside_catalog, "
        "COALESCE(et.typtype = 'd', false) AS element_domain FROM pg_catalog.pg_attribute a "
    ) in sql
    # Returned whatever the domain is built on: its own branch, with no candidate list.
    assert "<> ALL(:carried_extension_types)) OR et.typtype = 'd') ORDER BY qname" in sql
    assert sql.count("JOIN pg_catalog.pg_type et ") == 1
    assert sql.count("WITH RECURSIVE") == 1


@pytest.mark.parametrize(
    "base,typmod,extension",
    [
        ("text", -1, False),  # carried as text[] before
        ("int4", -1, False),
        ("timetz", -1, False),  # graded as dead-lettering before
        ("numeric", -1, False),
        ("numeric", 655366, False),  # numeric(10,2): carried before
        ("money", -1, False),
        ("bit", 3, False),  # a bit(3)[] stays in the event; an array of a domain over one not
        ("citext", -1, True),  # a carried extension name
        ("m1", -1, True),  # a domain over a domain: the inner domain
    ],
)
def test_an_array_of_a_domain_arrives_null_whatever_its_base(base, typmod, extension) -> None:
    assert (
        classify_uncarryable_cdc_column(
            is_array=True,
            base_type_name=base,
            element_typmod=typmod,
            extension=extension,
            element_domain=True,
        )
        == UNCARRYABLE_COLUMN_ARRIVES_NULL
    )


def test_the_probe_grades_each_array_of_a_domain_as_left_out_of_the_event() -> None:
    conn, facts = _probe(_ARRAYS_OF_A_DOMAIN)
    assert len(conn.params) == 1, "still ONE catalog round trip for all selected tables"
    found = {c.column: c for c in (facts.cdc_uncarryable_columns or {})["app.items"]}
    assert list(found) == [row[1] for row in _ARRAYS_OF_A_DOMAIN]
    for column in found.values():
        assert column.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL, column
        assert column.in_event is False, "left OUT of the event, not a field that failed"
        assert column.nullable is True
    assert found["a"].declared_type == "app.tdom[]", "the column's own spelling"
    row = check_columns_replicable(
        TableDef(name="app.items", primary_key=["id"]),
        _facts(cdc_uncarryable_columns=facts.cdc_uncarryable_columns),
    )
    assert row is not None
    assert row.status is PrerequisiteStatus.WARN and row.required is False
    assert "`a` (app.tdom[])" in row.detail and "`h` (app.t2[])" in row.detail
    assert "dropped from the change event, so a row CDC inserts gets NULL" in row.detail
    assert "dead-letters" not in row.detail, "app.ttz[] / app.n1[] are not rendered at all"


def test_a_not_null_array_of_a_domain_over_bit_does_not_stop_the_connector() -> None:
    """Left out of the event, not a required field Debezium failed to convert: the sink's
    upsert then leaves the NOT NULL column out, and Aurora DSQL refuses the write."""
    _conn, facts = _probe(
        [("app.items", "bits", "app.bdom[]", True, "bit", -1, True, False, True)]
    )
    (column,) = facts.cdc_uncarryable_columns["app.items"]
    assert column.reason == UNCARRYABLE_COLUMN_ARRIVES_NULL
    assert column.in_event is False and column.nullable is False
    assert connector_stopping_columns([column]) == []
    row = check_columns_replicable(
        TableDef(name="app.items", primary_key=["id"]),
        _facts(cdc_uncarryable_columns=facts.cdc_uncarryable_columns),
    )
    assert row is not None and row.status is PrerequisiteStatus.WARN
    assert "STOPS the PostgreSQL source connector" not in row.detail
    assert "dropped from the change event but NOT NULL with no DEFAULT" in row.detail


def test_an_array_whose_element_is_not_a_domain_is_graded_as_before() -> None:
    """A domain over bit(3)[] is resolved to its root (Debezium does so for a scalar domain):
    its element is bit, so it stays in the event and a NOT NULL one stops the connector. A
    timetz[] still dead-letters, and a row of the earlier eight-column shape is unchanged."""
    _conn, facts = _probe(
        [
            ("app.items", "bd", "app.bits3", True, "bit", 3, True, False, False),
            ("app.items", "tz", "time with time zone[]", True, "timetz", -1, False, False, False),
            ("app.items", "nm", "numeric[]", True, "numeric", -1, False, False),
        ]
    )
    found = {c.column: c for c in facts.cdc_uncarryable_columns["app.items"]}
    assert found["bd"].in_event is True
    assert connector_stopping_columns([found["bd"]]) == [found["bd"]]
    assert found["tz"].reason == UNCARRYABLE_ROW_DEAD_LETTERS
    assert found["nm"].reason == UNCARRYABLE_ROW_DEAD_LETTERS


def test_evaluation_still_does_not_see_an_array_of_a_domain() -> None:
    """The inventory records the column's own type (an array, kind None) and no element kind,
    so Evaluation misses it: a miss, never a false alarm. The Data Migration check names it."""
    table = TableDef(
        name="app.items",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="a", mysql_type="app.tdom[]"),
            ColumnDef(name="d", mysql_type="app.ttz[]"),
        ],
        primary_key=["id"],
    )
    assert uncarryable_columns_of(table) == []
