"""A fraction MySQL 5.7 tests as a condition: 5.7 rounds it, 8.0 and Aurora DSQL do not.

Each reading was compared on MySQL 5.7 and MySQL 8.0 over the same rows."""

from __future__ import annotations

import pytest

from dsql_migrator.core.assessor import MySqlViewConversionRule
from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import Classification, ColumnDef, SourceInventory, TableDef, ViewDef
from dsql_migrator.core.query_converter import CODE_MYSQL_SEMANTICS, QueryConverter

_COLUMNS = [("id", "int"), ("d", "decimal(5,2)"), ("r", "float"), ("f", "double"), ("i", "int"),
            ("tb", "tinyint(1)")]
_AUTO, _MANUAL = Classification.AUTO, Classification.MANUAL


def _convert(sql: str, version: "str | None" = "5.7.44-log"):
    settings = {"sql_mode": ""} if version is None else {"version": version}
    return QueryConverter(column_types=[("shop.t", _COLUMNS)], server_settings=settings).convert(sql)


_WHOLE = [
    "SELECT id FROM t WHERE d",
    "SELECT id FROM t WHERE (r)",
    "SELECT id FROM t WHERE f",
    "SELECT id FROM t WHERE i / 10",
    "SELECT id FROM t WHERE 0.3",
    "SELECT id FROM t GROUP BY id HAVING SUM(d)",
    "SELECT id FROM t GROUP BY id HAVING AVG(i)",
    "SELECT a.id FROM t AS a JOIN t AS b ON a.d",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.d)",
    "SELECT id FROM t WHERE NOT NOT d",
    "SELECT id FROM t WHERE d XOR 0",
    "SELECT d XOR 0 FROM t",
    "DELETE FROM t WHERE d",
    "UPDATE t SET i = 1 WHERE d",
]
_ARM = [
    "SELECT id FROM t WHERE d AND id = 1",
    "SELECT id FROM t WHERE id = 1 AND (i > 2 AND f)",
    "SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id AND a.d",
]
_NOT_ROUNDED = [
    "SELECT id FROM t WHERE NOT d",
    "SELECT id FROM t WHERE NOT NOT NOT d",
    "SELECT id FROM t WHERE d OR id = 9",
    "SELECT id FROM t WHERE d IS TRUE",
    "SELECT id FROM t WHERE IF(d, 1, 0)",
    "SELECT CASE WHEN d THEN 1 ELSE 0 END FROM t",
    "SELECT d AND 1 FROM t",
    "SELECT id FROM t WHERE NOT (d AND id = 1)",
    "SELECT id FROM t WHERE NOT (d XOR 0)",
    "SELECT id FROM t WHERE i",
    "SELECT id FROM t WHERE tb AND i",
    "SELECT id FROM t WHERE 1.5",
    "SELECT id FROM t WHERE d <> 0",
]


@pytest.mark.parametrize("sql", _WHOLE)
def test_a_fraction_that_is_the_whole_condition_is_noted(sql: str) -> None:
    result = _convert(sql)
    assert result.classification is _MANUAL
    (note,) = result.warnings
    assert note.code == CODE_MYSQL_SEMANTICS
    assert "stands alone as the condition" in note.message and "ROUND(" in note.message
    # Written as MySQL 8.0 reads it, whatever the version.
    assert result.converted_sql == _convert(sql, "8.0.46").converted_sql


@pytest.mark.parametrize("sql", _ARM)
def test_a_fraction_beside_an_and_is_noted_without_recommending_round(sql: str) -> None:
    result = _convert(sql)
    assert result.classification is _MANUAL
    (note,) = result.warnings
    assert "optimizer" in note.message and "ROUND(" not in note.message


@pytest.mark.parametrize("sql", _NOT_ROUNDED)
def test_what_mysql_57_does_not_round_is_automatic(sql: str) -> None:
    result = _convert(sql)
    assert result.classification is _AUTO and result.warnings == []


@pytest.mark.parametrize("sql", _WHOLE + _ARM)
@pytest.mark.parametrize("version", [None, "8.0.46", "8.4.7"])
def test_another_version_or_none_read_is_as_before(sql: str, version: "str | None") -> None:
    result = _convert(sql, version)
    assert result.classification is _AUTO and result.warnings == []


@pytest.mark.parametrize(("version", "noted"), [("5.7.44", True), ("8.0.46", False)])
def test_a_view_is_noted_in_both_steps(version: str, noted: bool) -> None:
    inventory = SourceInventory(
        tables=[TableDef(
            name="shop.t", primary_key=["id"],
            columns=[ColumnDef(name=n, mysql_type=t, nullable=n != "id") for n, t in _COLUMNS],
        )],
        views=[ViewDef(name="shop.v", definition="select `shop`.`t`.`id` AS `id` from `shop`.`t` where `shop`.`t`.`d`")],
        server_settings={"version": version},
    )
    (view,) = SchemaConverter().convert(inventory).views
    assert [("MySQL 5.7 rounds" in w.message) for w in view.warnings] == ([True] if noted else [])
    assert "<> 0" in view.target_ddl
    found = [f.risk for f in MySqlViewConversionRule().evaluate(inventory)]
    assert found == [w.message for w in view.warnings]
