# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.594: MySQL views.

* A MySQL view is no longer flagged for a row lock it cannot have. MySQL drops a view's
  locking clause when it stores the view (live, MySQL 5.7.44, 8.0.46 and 8.4.13: at the top
  level, in a derived table, in an IN-subquery and in a WITH query), so every row-lock match
  the linter found in a MySQL view's text was a string or a name (``'wait for update'``, a
  column named ``for update``), graded Review needed (``VIEW_UNSUPPORTED_SQL``) with advice
  to keep a lock that is not there. The view conversion's row-lock rewrite and notes, which
  no real MySQL view reached, are removed with it, and the linter's FOR SHARE advice no
  longer speaks of a view.
* A MySQL view's column list is kept. SHOW CREATE VIEW writes it (`` `v1` (`a`,`b`) AS
  select ... AS `id` ``; live, MySQL 8.0.46 and 8.4.13), and the conversion read it only to
  type the view: the CREATE VIEW left it out, so on Aurora DSQL the view's columns were the
  select list's aliases (``id``, ``x``), graded Automatic, and a query or a view reading it
  by the declared names failed (42703). It is now written as declared, before the view
  options, each name quoted as spelled.
"""

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor, ViewCompatibilityRule
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    SourceInventory,
    SourceType,
    TableDef,
    ViewDef,
)


def _inventory(definition: str) -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(
                name="shop.t",
                columns=[ColumnDef(name="id", mysql_type="bigint")],
                primary_key=["id"],
            )
        ],
        views=[ViewDef(name="shop.v", definition=definition)],
    )


def _view_item(inventory: SourceInventory):
    report = CompatibilityAssessor(source_type=SourceType.MYSQL).assess(inventory)
    (item,) = [item for item in report.items if item.kind == "VIEW"]
    return item


@pytest.mark.parametrize(
    "definition",
    [
        "select 'wait for update' AS `s`",
        "select `t`.`id` AS `for update` from `shop`.`t`",
        "select 'lock in share mode' AS `s`",
        # As the source returns it (SHOW CREATE VIEW's text).
        "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `shop`.`v` "
        "AS select 'wait for update' AS `s`",
    ],
)
def test_a_mysql_view_literal_or_name_that_reads_like_a_lock_is_not_flagged(
    definition: str,
) -> None:
    """FAILS WITHOUT THE FIX: each was VIEW_UNSUPPORTED_SQL, Review needed, its risk naming
    "for update (line 1)" (or "lock in share mode (line 1)") and its advice to keep the
    clause."""
    inventory = _inventory(definition)
    assert ViewCompatibilityRule().evaluate(inventory) == []
    item = _view_item(inventory)
    assert item.classification is Classification.AUTO, (item.rule_id, item.risk)


def test_last_insert_id_in_a_view_is_still_flagged() -> None:
    """The linter's other matches in a view stay: LAST_INSERT_ID() is still flagged, and the
    conversion still says it leaves the call untranslated."""
    inventory = _inventory("select last_insert_id() AS `s`")
    (finding,) = ViewCompatibilityRule().evaluate(inventory)
    assert finding.rule_id == "VIEW_UNSUPPORTED_SQL"
    assert "last_insert_id (line 1)" in finding.risk, finding.risk
    # The match's own advice, not a generic "review the view".
    assert "UUID/random key" in finding.recommendation, finding.recommendation
    assert "identity/sequence" in finding.recommendation, finding.recommendation
    item = _view_item(inventory)
    assert item.classification is Classification.MANUAL
    assert item.rule_id == "VIEW_NOT_CONVERTED", item.rule_id
    assert "last_insert_id()" in item.risk, item.risk


def test_the_removed_view_lock_names_are_gone() -> None:
    """v0.1.593's view-lock note and refusal note are removed; the Query Converter's row-lock
    rewrite and check stay public, from both modules."""
    from dsql_migrator.core import converter, mysql_view_sql

    for module in (mysql_view_sql, converter):
        assert not hasattr(module, "VIEW_LOCK_REWRITTEN_NOTE"), module.__name__
        assert not hasattr(module, "view_lock_refused_note"), module.__name__
        assert callable(module.rewrite_unsupported_lock_strength), module.__name__
        assert callable(module.row_lock_refusal), module.__name__
    assert converter.row_lock_refusal is mysql_view_sql.row_lock_refusal
    assert (
        converter.rewrite_unsupported_lock_strength
        is mysql_view_sql.rewrite_unsupported_lock_strength
    )


@pytest.mark.parametrize("clause", ["FOR SHARE", "LOCK IN SHARE MODE"])
def test_the_linter_for_share_advice_speaks_of_rows_not_a_view(clause: str) -> None:
    """FAILS WITHOUT THE FIX: the linter's FOR SHARE advice said "a transaction that reads
    the view this way", left over from the MySQL view conversion this release removes. The
    linter serves application SQL, where the lock is real."""
    from dsql_migrator.core.linter import AntiPatternType, AppLinter, AppSource

    (finding,) = [
        finding
        for finding in AppLinter().scan(AppSource.from_sql(f"SELECT * FROM t {clause}"))
        if finding.pattern is AntiPatternType.PESSIMISTIC_LOCK
    ]
    assert "view" not in finding.recommendation.lower(), finding.recommendation
    assert "reads rows this way" in finding.recommendation, finding.recommendation
    assert "the conversion writes FOR UPDATE" in finding.recommendation


# --- A MySQL view's column list --------------------------------------------------------

# As SHOW CREATE VIEW returns a view (what the introspector reads).
_SHOW = "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY {security} VIEW "


def _listed_view(head: str, body: str, *, security: str = "DEFINER") -> str:
    return f"{_SHOW.format(security=security)}{head} AS {body}"


def _tables() -> "list[TableDef]":
    return [
        TableDef(
            name="d.t",
            columns=[
                ColumnDef(name="id", mysql_type="bigint"),
                ColumnDef(name="x", mysql_type="int"),
                ColumnDef(name="y", mysql_type="int"),
                ColumnDef(name="z", mysql_type="int"),
            ],
            primary_key=["id"],
        )
    ]


def _view_ddl(name: str, definition: str) -> str:
    """The target DDL both ways the tool converts a MySQL view: the cached conversion
    Evaluation grades, and Schema Conversion's ``convert_view`` (Automatic, no note)."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    converted = _converted_mysql_view(name, definition)
    assert converted is not None
    ddl, untranslated, misformatted, issues = converted
    assert (untranslated, misformatted, issues) == ((), (), ()), converted
    conversion = SchemaConverter(source_type=SourceType.MYSQL).convert_view(
        ViewDef(name=name, definition=definition), tables=_tables()
    )
    assert conversion.auto_converted is True
    assert conversion.warnings == []
    assert conversion.target_ddl == ddl
    return ddl


_SELECT_ID_X = (
    'SELECT\n  "d"."t"."id" AS "id",\n  "d"."t"."x" AS "x"\nFROM "d"."t"'
)


@pytest.mark.parametrize("head", ["`v1` (`a`,`b`)", "`d`.`v1` (`a`,`b`)"])
def test_a_mysql_view_column_list_is_kept(head: str) -> None:
    """FAILS WITHOUT THE FIX: the list was left out (``CREATE VIEW "d"."v1" AS SELECT ...``),
    so on Aurora DSQL the view's columns were id and x, and a query by a and b failed
    (42703). The select list is unchanged."""
    ddl = _view_ddl(
        "d.v1",
        _listed_view(head, "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`"),
    )
    assert ddl == f'CREATE VIEW "d"."v1" (\n  "a",\n  "b"\n) AS\n{_SELECT_ID_X}', ddl
    inventory = SourceInventory(
        tables=_tables(),
        views=[
            ViewDef(
                name="d.v1",
                definition=_listed_view(
                    head, "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`"
                ),
            )
        ],
    )
    assert _view_item(inventory).classification is Classification.AUTO


def test_listed_names_are_quoted_as_spelled() -> None:
    """FAILS WITHOUT THE FIX: each name as MySQL declares it -- its case, a space, a name
    PostgreSQL reserves, MySQL's doubled backquote undone and a double quote doubled --
    whatever the select list's aliases are."""
    ddl = _view_ddl(
        "d.v",
        _listed_view(
            "`d`.`v` (`Mixed Name`,`user`,`end`,`a``b`,`c\"d`)",
            "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x`,`d`.`t`.`y` AS `y`,"
            "`d`.`t`.`z` AS `z`,`d`.`t`.`id` AS `whatever` from `d`.`t`",
        ),
    )
    assert ddl.startswith(
        'CREATE VIEW "d"."v" (\n  "Mixed Name",\n  "user",\n  "end",\n  "a`b",\n  "c""d"\n) AS\n'
        'SELECT\n  "d"."t"."id" AS "id",'
    ), ddl
    assert '"d"."t"."id" AS "whatever"' in ddl, ddl


def test_the_list_comes_before_the_view_options() -> None:
    """FAILS WITHOUT THE FIX: Aurora DSQL's CREATE VIEW takes the column list after the name
    and before WITH (...), where SQL SECURITY INVOKER and the check option go."""
    ddl = _view_ddl(
        "d.v",
        _listed_view(
            "`d`.`v` (`a`)",
            "select `d`.`t`.`id` AS `id` from `d`.`t` where (`d`.`t`.`x` > 0) "
            "WITH CASCADED CHECK OPTION",
            security="INVOKER",
        ),
    )
    assert ddl.startswith(
        'CREATE VIEW "d"."v" (\n  "a"\n)\n'
        "WITH (\n  security_invoker=TRUE,\n  check_option=cascaded\n) AS\nSELECT"
    ), ddl


def test_a_view_over_a_listed_view_reads_the_declared_names() -> None:
    """FAILS WITHOUT THE FIX: v2 reads v1 by the names v1 declares (`v1`.`a`), which the
    converted v1 did not have -- both were graded Automatic and v2 failed its CREATE VIEW
    on Aurora DSQL (42703). v1 now declares them, is applied first, and types v2 by them."""
    from dsql_migrator.core.converter import SchemaConverter, views_in_dependency_order
    from dsql_migrator.core.mysql_view_sql import mysql_type_index

    inventory = SourceInventory(
        tables=_tables(),
        views=[
            ViewDef(
                name="d.v2",
                definition=_listed_view(
                    "`d`.`v2`", "select `d`.`v1`.`a` AS `a` from `d`.`v1` where (`d`.`v1`.`b` > 0)"
                ),
            ),
            ViewDef(
                name="d.v1",
                definition=_listed_view(
                    "`d`.`v1` (`a`,`b`)",
                    "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`",
                ),
            ),
        ],
    )
    result = SchemaConverter(source_type=SourceType.MYSQL).convert(inventory)
    ordered = views_in_dependency_order(result.views, tables=["d.t"])
    assert [view.view for view in ordered] == ["d.v1", "d.v2"]
    v1, v2 = ordered
    assert v1.target_ddl.startswith('CREATE VIEW "d"."v1" (\n  "a",\n  "b"\n) AS'), v1.target_ddl
    assert '"d"."v1"."a" AS "a"' in v2.target_ddl and '"d"."v1"."b" > 0' in v2.target_ddl
    assert v1.warnings == [] and v2.warnings == []
    columns = {column for column, _kind in mysql_type_index(_tables(), inventory.views)["d.v1"][1]}
    assert columns == {"a", "b"}, columns


@pytest.mark.parametrize(
    ("name", "definition", "expected"),
    [
        (
            "d.v1",
            _listed_view(
                "`d`.`v1`", "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`"
            ),
            f'CREATE VIEW "d"."v1" AS\n{_SELECT_ID_X}',
        ),
        # A bare body (no SHOW CREATE VIEW header).
        (
            "d.v1",
            "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`",
            f'CREATE VIEW "d"."v1" AS\n{_SELECT_ID_X}',
        ),
    ],
)
def test_a_view_without_a_list_is_unchanged(name: str, definition: str, expected: str) -> None:
    assert _view_ddl(name, definition) == expected


def test_a_group_by_view_lists_k_and_total() -> None:
    """FAILS WITHOUT THE FIX: `CREATE VIEW g (k, total) AS SELECT x, SUM(id) ... GROUP BY x`
    had the columns x and "sum(id)" on Aurora DSQL."""
    ddl = _view_ddl(
        "d.g",
        _listed_view(
            "`d`.`g` (`k`,`total`)",
            "select `d`.`t`.`x` AS `x`,sum(`d`.`t`.`id`) AS `sum(id)` from `d`.`t` "
            "group by `d`.`t`.`x`",
        ),
    )
    assert ddl == (
        'CREATE VIEW "d"."g" (\n  "k",\n  "total"\n) AS\nSELECT\n  "d"."t"."x" AS "x",\n'
        '  SUM("d"."t"."id") AS "sum(id)"\nFROM "d"."t"\nGROUP BY\n  "d"."t"."x"'
    ), ddl


@pytest.mark.parametrize(
    ("language", "kept"),
    [
        ("en", "A MySQL view's column list (`CREATE VIEW v (a, b) AS …`) is kept."),
        ("ko", "MySQL 뷰의 컬럼 목록(`CREATE VIEW v (a, b) AS …`)도 유지됩니다."),
        ("ja", "MySQL のビューの列リスト (`CREATE VIEW v (a, b) AS …`) も保持されます。"),
    ],
)
def test_the_manual_says_a_mysql_view_column_list_is_kept(language: str, kept: str) -> None:
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[1]
        / f"docs/manual/{language}/02-evaluation-and-schema-conversion.md"
    )
    # The Views bullet's sentence (hard-wrapped in the file).
    assert kept in " ".join(path.read_text(encoding="utf-8").split()), language
