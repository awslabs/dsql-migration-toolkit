"""A comparison compared with a value of unknown type (before Evaluation) is noted: Aurora DSQL
has no operator between a boolean and a number, and MySQL reads the comparison as 0 or 1."""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import CODE_MYSQL_SEMANTICS, QueryConverter

_AUTO, _MANUAL = Classification.AUTO, Classification.MANUAL
_TYPED = QueryConverter(column_types=[("shop.t", [(c, "int") for c in ("id", "x", "y", "z")] + [("p", "tinyint(1)")])])

_CHAINS = [
    ("x = y = z", "(x = y) = z", "CAST(x = y AS INT) = z"),
    ("x <> y = z", "(x <> y) = z", "CAST(x <> y AS INT) = z"),
    ("x < y < z", "(x < y) < z", "CAST(x < y AS INT) < z"),
    ("x <=> y = z", "(x IS NOT DISTINCT FROM y) = z", "CAST(x IS NOT DISTINCT FROM y AS INT) = z"),
    ("x = y <=> z", "(x = y) IS NOT DISTINCT FROM z", "CAST(x = y AS INT) IS NOT DISTINCT FROM z"),
    ("x <=> y <=> z", "(x IS NOT DISTINCT FROM y) IS NOT DISTINCT FROM z",
     "CAST(x IS NOT DISTINCT FROM y AS INT) IS NOT DISTINCT FROM z"),
    ("NOT x <=> y = z", "NOT (x IS NOT DISTINCT FROM y) = z", "NOT CAST(x IS NOT DISTINCT FROM y AS INT) = z"),
    ("x = y IN (0, 1)", "x = y IN (0, 1)", "x = CAST(y IN (0, 1) AS INT)"),
    ("x IN (0, 1) = y", "x IN (0, 1) = y", "CAST(x IN (0, 1) AS INT) = y"),
    ("x IS NULL = y", "x IS NULL = y", "CAST(x IS NULL AS INT) = y"),
    ("x BETWEEN 0 AND 1 = y", "x BETWEEN 0 AND 1 = y", "CAST(x BETWEEN 0 AND 1 AS INT) = y"),
    ("(x = y) IN (SELECT z FROM t)", "(x = y) IN (SELECT z FROM t)", "(CAST(x = y AS INT)) IN (SELECT z FROM t)"),
    ("(x = y) = ANY (SELECT z FROM t)", "(x = y) = ANY (SELECT z FROM t)",
     "(CAST(x = y AS INT)) = ANY (SELECT z FROM t)"),
]


@pytest.mark.parametrize(("condition", "untyped", "typed"), _CHAINS, ids=[c for c, _u, _t in _CHAINS])
def test_a_chained_comparison_before_evaluation_is_noted(condition: str, untyped: str, typed: str) -> None:
    result = QueryConverter().convert(f"SELECT id FROM t WHERE {condition}")
    assert result.converted_sql == f"SELECT id FROM t WHERE {untyped}"  # as before
    assert result.classification is _MANUAL
    (note,) = result.warnings
    assert note.code == CODE_MYSQL_SEMANTICS
    assert "Run Evaluation" in note.message and "AS INT)" in note.message
    known = _TYPED.convert(f"SELECT id FROM t WHERE {condition}")
    assert known.converted_sql == f"SELECT id FROM t WHERE {typed}"
    assert known.classification is _AUTO and known.warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id FROM t WHERE (x < y) = TRUE",
        "SELECT id FROM t WHERE (x = y) IS NULL",
        "SELECT id FROM t WHERE (x = y) = (z > 1)",
        "SELECT id FROM t WHERE (x = y) = NULL",
        "SELECT id FROM t WHERE x = 1 AND y > 2",
        "SELECT id FROM t WHERE x IN (SELECT z FROM t)",
        "SELECT x = y FROM t",
        "UPDATE t SET p = x = y",
        "UPDATE t SET p = x IS NULL",
    ],
)
def test_what_aurora_dsql_reads_as_written_is_automatic(sql: str) -> None:
    result = QueryConverter().convert(sql)
    assert result.converted_sql == sql
    assert result.classification is _AUTO and result.warnings == []


def test_a_tinyint1_beside_a_comparison_is_automatic() -> None:
    result = _TYPED.convert("SELECT id FROM t WHERE (x = y) = p")
    assert result.converted_sql == "SELECT id FROM t WHERE (x = y) = p"
    assert result.classification is _AUTO


def test_an_untyped_bang_has_its_one_note() -> None:
    result = QueryConverter().convert("SELECT id FROM t WHERE !x = y")
    assert len(result.warnings) == 1 and "tested as a condition" in result.warnings[0].message
