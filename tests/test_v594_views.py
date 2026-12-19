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
