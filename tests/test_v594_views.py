# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.594: views.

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
* A PostgreSQL view's ``FOR SHARE`` or ``FOR NO KEY UPDATE`` is written ``FOR UPDATE`` and
  graded Review needed (``VIEW_ROW_LOCK_REWRITTEN``), at Evaluation and in Schema
  Conversion, with one note per lock. pg_get_viewdef keeps a view's lock, and Aurora DSQL
  creates such a view but fails every SELECT from it (0A000, live); it was copied as
  written and graded Automatic (v0.1.593's known issue). The rest of the text is still kept
  byte for byte.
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


# --- step 6 review follow-up --------------------------------------------------------------
#
# * The column-exclusion text readers read a view's body, not its head: the applied DDL now
#   carries the view's column list, and a name in it is one the view puts out, not one it
#   reads (W6, the reload's view selection, and the unparseable-view reader check).
# * Two names in a MySQL view's column list that agree in their first 63 bytes are flagged:
#   Aurora DSQL cuts each to 63 bytes, so they become one and the CREATE VIEW is refused
#   (42701), where the view was graded Automatic.


def _users() -> TableDef:
    return TableDef(
        name="d.users",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="full_name", mysql_type="varchar(10)"),
            ColumnDef(name="name", mysql_type="varchar(10)"),
        ],
        primary_key=["id"],
    )


def _exclusion_context(tables: "list[TableDef]", view_ddls: "dict[str, str]"):
    from dsql_migrator.core.column_exclusion import build_exclusion_context

    return build_exclusion_context(
        SourceInventory(tables=tables), view_ddls=view_ddls, warnings=True
    )


def test_a_declared_view_column_name_is_no_column_the_view_reads() -> None:
    """FAILS WITHOUT THE FIX: `v (id, name) AS SELECT id, full_name FROM users` puts out a
    column ``name`` but never reads users.name, yet excluding users.name warned that the view
    "mentions it (text match) and will read NULL" (W6) -- the match was the view's own column
    list. A column the body does read still warns."""
    from dsql_migrator.core.column_exclusion import W6, column_exclusion_warnings
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    converted = _converted_mysql_view(
        "d.v",
        _listed_view(
            "`v` (`id`,`name`)",
            "select `d`.`users`.`id` AS `id`,`d`.`users`.`full_name` AS `full_name` "
            "from `d`.`users`",
        ),
    )
    assert converted is not None
    ddl = converted[0]
    assert ddl.startswith('CREATE VIEW "d"."v" (\n  "id",\n  "name"\n) AS'), ddl
    ctx = _exclusion_context([_users()], {"d.v": ddl})
    assert column_exclusion_warnings("d.users", "name", ctx) == ()
    (w6,) = column_exclusion_warnings("d.users", "full_name", ctx)
    assert (w6.code, w6.message) == (W6, "View d.v mentions it (text match) and will read NULL.")


def test_a_reload_does_not_take_a_view_by_a_declared_column_name() -> None:
    """FAILS WITHOUT THE FIX: a view that reads no table is selected by the words of its
    body, and the column list was read as body: a reload of a table named like a declared
    column (``d.a``) dropped and re-created the view. A view that reads the table is still
    taken."""
    from dsql_migrator.core.column_exclusion import views_referencing

    listed = _view_ddl("d.v", _listed_view("`d`.`v` (`a`)", "select 1 AS `1`"))
    assert listed.startswith('CREATE VIEW "d"."v" (\n  "a"\n) AS'), listed
    assert views_referencing({"d.v": listed}, frozenset({"d.a"})) == []
    reader = 'CREATE VIEW "d"."r" (\n  "k"\n) AS\nSELECT\n  "d"."a"."id" AS "id"\nFROM "d"."a"'
    assert views_referencing({"d.v": listed, "d.r": reader}, frozenset({"d.a"})) == [reader]


def test_an_unreadable_view_is_no_reader_by_a_declared_column_name() -> None:
    """FAILS WITHOUT THE FIX: a view DDL the tool cannot parse (an edit left a parenthesis
    open) is judged by its text, and the column list's ``users`` made it a reader of the
    table d.users ("will return no rows" when d.users is unselected). The table it does name
    keeps the finding."""
    from dsql_migrator.core.column_exclusion import T3, table_exclusion_findings

    t = TableDef(
        name="d.t",
        columns=[ColumnDef(name="id", mysql_type="bigint"), ColumnDef(name="x", mysql_type="int")],
        primary_key=["id"],
    )
    broken = (
        'CREATE VIEW "d"."v" (\n  "users"\n) AS\nSELECT\n  "d"."t"."x" AS "x"\nFROM "d"."t"\n'
        'WHERE ((("d"."t"."x" > 0)'
    )
    ctx = _exclusion_context([_users(), t], {"d.v": broken})
    assert not any(f.code == T3 for f in table_exclusion_findings("d.users", ctx))
    assert [f.message for f in table_exclusion_findings("d.t", ctx) if f.code == T3] == [
        "View d.v will return no rows."
    ]


_COLLIDING_NOTE = (
    "PostgreSQL/Aurora DSQL limit identifiers to 63 bytes (MySQL allows 64 characters, and "
    "UTF-8 uses more bytes). This view's column list has names that collide after truncation "
    "to 63 bytes ({pair}), so the CREATE VIEW is refused (\"column specified more than "
    "once\"). Rename them in the view's target DDL so they differ within their first 63 "
    "bytes, and read the view by the new names."
)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        # 64 characters each, the same first 63.
        ("c" * 63 + "1", "c" * 63 + "2"),
        # 22 Korean characters each (66 bytes), the same first 21 (63 bytes).
        ("가" * 21 + "나", "가" * 21 + "다"),
    ],
)
def test_listed_names_that_agree_in_their_first_63_bytes_are_flagged(
    first: str, second: str
) -> None:
    """FAILS WITHOUT THE FIX: Aurora DSQL cuts each name to 63 bytes, so the two become one
    and the CREATE VIEW is refused (42701), while the view was graded Automatic (the table
    columns get IDENTIFIER_LENGTH; a view's list had no check). Now a Review-needed note in
    both steps, whose remedy is the view's target DDL: no load writes a view's columns."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ConversionNoteKind
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    definition = _listed_view(
        f"`d`.`v` (`{first}`,`{second}`)",
        "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`",
    )
    note = _COLLIDING_NOTE.format(pair=f"{first} / {second}")
    converted = _converted_mysql_view("d.v", definition)
    assert converted is not None
    ddl, untranslated, misformatted, issues = converted
    assert (untranslated, misformatted, issues) == ((), (), (note,)), converted
    assert ddl.startswith(f'CREATE VIEW "d"."v" (\n  "{first}",\n  "{second}"\n) AS'), ddl
    conversion = SchemaConverter(source_type=SourceType.MYSQL).convert_view(
        ViewDef(name="d.v", definition=definition), tables=_tables()
    )
    assert [
        (w.classification, w.kind, w.message) for w in conversion.warnings
    ] == [(Classification.MANUAL, ConversionNoteKind.LOSS, note)]
    item = _view_item(
        SourceInventory(tables=_tables(), views=[ViewDef(name="d.v", definition=definition)])
    )
    assert item.classification is Classification.MANUAL
    assert [(c.rule_id, c.risk) for c in item.concerns] == [("VIEW_NOT_CONVERTED", note)]


@pytest.mark.parametrize(
    "names",
    [
        # Over 63 bytes but different within them: each is stored cut, and they stay two.
        ("c" * 62 + "12", "c" * 62 + "21"),
        ("c" * 64, "id"),
    ],
)
def test_long_listed_names_that_differ_within_63_bytes_are_not_flagged(
    names: "tuple[str, str]",
) -> None:
    first, second = names
    ddl = _view_ddl(
        "d.v",
        _listed_view(
            f"`d`.`v` (`{first}`,`{second}`)",
            "select `d`.`t`.`id` AS `id`,`d`.`t`.`x` AS `x` from `d`.`t`",
        ),
    )
    assert ddl.startswith(f'CREATE VIEW "d"."v" (\n  "{first}",\n  "{second}"\n) AS'), ddl


# --- step 9: a PostgreSQL view's FOR SHARE / FOR NO KEY UPDATE ---------------------------
#
# The shapes are pg_get_viewdef's own (live, PostgreSQL 16 and 17, identical): each lock
# upper case and contiguous, "OF <rel>" always written, one clause per line when there are
# several, NOWAIT / SKIP LOCKED after the OF list, a lock inside a subquery too.

_PG_VIEW = (
    " SELECT id,\n    x\n   FROM app.a\n  WHERE (id > 0)\n FOR SHARE OF a;"
)


def _pg_view(definition: str, **kwargs) -> ViewDef:
    return ViewDef(name="app.v", definition=definition, **kwargs)


def _pg_convert(view: ViewDef, tables=()):
    from dsql_migrator.core.converter import SchemaConverter

    return SchemaConverter(source_type=SourceType.POSTGRES).convert_view(view, tables=tables)


def _pg_item(view: ViewDef, tables=()):
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=list(tables), views=[view])
    )
    (item,) = [item for item in report.items if item.object_name == view.name]
    return item


def test_a_pg_view_for_share_is_written_for_update() -> None:
    """FAILS WITHOUT THE FIX: the view was copied with its FOR SHARE, graded Automatic with
    no note, and every SELECT from it failed on Aurora DSQL (0A000)."""
    from dsql_migrator.core.converter import pg_view_ddl
    from dsql_migrator.core.models import ConversionNoteKind

    conversion = _pg_convert(_pg_view(_PG_VIEW))
    assert conversion.target_ddl == pg_view_ddl(
        "app.v", _PG_VIEW.replace("FOR SHARE", "FOR UPDATE")
    )
    assert conversion.target_ddl == (
        'CREATE VIEW "app"."v" AS\nSELECT id,\n    x\n   FROM app.a\n  WHERE (id > 0)\n'
        " FOR UPDATE OF a"
    )
    assert conversion.auto_converted
    (warning,) = conversion.warnings
    assert (warning.classification, warning.kind) == (
        Classification.MANUAL,
        ConversionNoteKind.LOSS,
    )
    assert "FOR KEY SHARE in the view's target DDL instead" in warning.message
    assert "40001" in warning.message and "(0A000)" in warning.message


@pytest.mark.parametrize(
    ("wait", "sentence"),
    [("NOWAIT", "_ROW_LOCK_NOWAIT"), ("SKIP LOCKED", "_ROW_LOCK_SKIP_LOCKED")],
)
def test_for_no_key_update_keeps_nowait_and_gives_no_key_share_advice(
    wait: str, sentence: str
) -> None:
    """FAILS WITHOUT THE FIX (no rewrite, no note). The wait policy after the OF list is
    kept, and the note adds the Query Converter's own sentence on it; a FOR NO KEY UPDATE
    note gives no FOR KEY SHARE advice (that would weaken the protection of a row the
    transaction means to update)."""
    from dsql_migrator.core import query_converter

    definition = f" SELECT t.id\n   FROM app.t\n FOR NO KEY UPDATE OF t {wait};"
    conversion = _pg_convert(_pg_view(definition))
    assert conversion.target_ddl.endswith(f"\n FOR UPDATE OF t {wait}"), conversion.target_ddl
    (warning,) = conversion.warnings
    assert warning.message.startswith("Aurora DSQL does not support FOR NO KEY UPDATE")
    assert "FOR KEY SHARE in the view's target DDL instead" not in warning.message
    assert warning.message.endswith(" " + getattr(query_converter, sentence))


def test_a_for_share_nowait_gets_the_nowait_sentence() -> None:
    from dsql_migrator.core.converter import pg_view_lock_rewrite
    from dsql_migrator.core.query_converter import _ROW_LOCK_NOWAIT

    definition = " SELECT t.id\n   FROM t\n FOR SHARE OF t NOWAIT;"
    assert pg_view_lock_rewrite(definition) == (
        definition.replace("FOR SHARE", "FOR UPDATE"),
        ("FOR SHARE NOWAIT",),
    )
    (warning,) = _pg_convert(_pg_view(definition)).warnings
    assert "FOR KEY SHARE in the view's target DDL instead" in warning.message
    assert warning.message.endswith(" " + _ROW_LOCK_NOWAIT)


def test_two_clauses_and_a_subquery_lock_are_each_rewritten() -> None:
    """FAILS WITHOUT THE FIX. Each lock is rewritten in place and gets its note, in order;
    the wait policy belongs to its own clause; two locks of one kind give one note."""
    from dsql_migrator.core.converter import pg_view_lock_note, pg_view_lock_rewrite

    two = " SELECT a.id\n   FROM app.a,\n    app.b\n FOR SHARE OF a\n FOR NO KEY UPDATE OF b NOWAIT;"
    conversion = _pg_convert(_pg_view(two))
    assert conversion.target_ddl.endswith("\n FOR UPDATE OF a\n FOR UPDATE OF b NOWAIT")
    assert [w.message for w in conversion.warnings] == [
        pg_view_lock_note("FOR SHARE"),
        pg_view_lock_note("FOR NO KEY UPDATE NOWAIT"),
    ]
    # A derived table's lock, and one inside an IN-subquery.
    derived = " SELECT s.id\n   FROM ( SELECT a.id\n           FROM app.a a\n         FOR SHARE OF a) s;"
    nested = (
        " SELECT t.id\n   FROM t\n  WHERE (t.id IN ( SELECT u.id\n           FROM u\n"
        "         FOR SHARE OF u));"
    )
    for definition in (derived, nested):
        assert pg_view_lock_rewrite(definition) == (
            definition.replace("FOR SHARE", "FOR UPDATE"),
            ("FOR SHARE",),
        )
    # FOR SHARE beside a FOR UPDATE: only the FOR SHARE is rewritten, and the FOR UPDATE's
    # NOWAIT is not the FOR SHARE's.
    mixed = " SELECT t.id\n   FROM t,\n    u\n FOR SHARE OF t\n FOR UPDATE OF u NOWAIT;"
    assert pg_view_lock_rewrite(mixed) == (
        mixed.replace("FOR SHARE", "FOR UPDATE"),
        ("FOR SHARE",),
    )
    # pg_get_viewdef writes FOR SHARE over two tables as one clause per table: one note.
    both = " SELECT t.id\n   FROM t,\n    u\n FOR SHARE OF t\n FOR SHARE OF u;"
    assert pg_view_lock_rewrite(both) == (
        both.replace("FOR SHARE", "FOR UPDATE"),
        ("FOR SHARE",),
    )
    # A quoted relation name in the OF list does not hide the wait policy.
    quoted = ' SELECT "T".id\n   FROM "T"\n FOR SHARE OF "T" SKIP LOCKED;'
    assert pg_view_lock_rewrite(quoted) == (
        quoted.replace("FOR SHARE", "FOR UPDATE"),
        ("FOR SHARE SKIP LOCKED",),
    )


# The G4 gate's views, byte for byte as pg_get_viewdef(oid, true) returned them (live,
# PostgreSQL 16.15 and 17, identical), over t (id, s, share) and u (id):
#   v_fs    SELECT id FROM t FOR SHARE
#   v_nku   SELECT id FROM t FOR NO KEY UPDATE
#   v_ks    SELECT id FROM t FOR KEY SHARE
#   v_fs_of SELECT t.id FROM t JOIN u ON u.id = t.id FOR SHARE OF t NOWAIT
#   v_fs_sk SELECT id FROM t FOR NO KEY UPDATE SKIP LOCKED
#   v_multi SELECT t.id FROM t JOIN u ON u.id = t.id FOR SHARE OF t FOR UPDATE OF u
#   v_subq  SELECT id FROM t WHERE id IN (SELECT id FROM u FOR SHARE)
#   v_sub   SELECT substring(s from 1 for share) FROM t
_G4_VIEWDEFS = {
    "v_fs": (" SELECT id\n   FROM t\n FOR SHARE OF t;", ("FOR SHARE",)),
    "v_nku": (" SELECT id\n   FROM t\n FOR NO KEY UPDATE OF t;", ("FOR NO KEY UPDATE",)),
    "v_ks": (" SELECT id\n   FROM t\n FOR KEY SHARE OF t;", ()),
    "v_fs_of": (
        " SELECT t.id\n   FROM t\n     JOIN u ON u.id = t.id\n FOR SHARE OF t NOWAIT;",
        ("FOR SHARE NOWAIT",),
    ),
    "v_fs_sk": (
        " SELECT id\n   FROM t\n FOR NO KEY UPDATE OF t SKIP LOCKED;",
        ("FOR NO KEY UPDATE SKIP LOCKED",),
    ),
    "v_multi": (
        " SELECT t.id\n   FROM t\n     JOIN u ON u.id = t.id\n FOR SHARE OF t\n FOR UPDATE OF u;",
        ("FOR SHARE",),
    ),
    "v_subq": (
        " SELECT id\n   FROM t\n  WHERE (id IN ( SELECT u.id\n           FROM u\n"
        "         FOR SHARE OF u));",
        ("FOR SHARE",),
    ),
    "v_sub": (' SELECT SUBSTRING(s FROM 1 FOR share) AS "substring"\n   FROM t;', ()),
    # The introspector reads pg_get_viewdef(oid) (one argument, through SQLAlchemy's
    # get_view_definition). PostgreSQL's ruleutils indents that form too (PRETTYFLAG_INDENT
    # is always set), so each lock is still on its own line; it only adds the parentheses
    # the pretty form leaves out.
    "v_multi, one-argument form": (
        " SELECT t.id\n   FROM (t\n     JOIN u ON ((u.id = t.id)))\n FOR SHARE OF t\n"
        " FOR UPDATE OF u;",
        ("FOR SHARE",),
    ),
    # Not a pg_get_viewdef layout, but a hand-built inventory may hold one line: the wait
    # policy still belongs to its own clause, and the strength match needs no newline.
    "one line, FOR UPDATE ... NOWAIT after FOR SHARE": (
        " SELECT t.id FROM t JOIN u ON u.id = t.id FOR SHARE OF t FOR UPDATE OF u NOWAIT",
        ("FOR SHARE",),
    ),
    "one line, two rewritten clauses": (
        " SELECT a.id FROM app.a, app.b FOR SHARE OF a FOR NO KEY UPDATE OF b NOWAIT;",
        ("FOR SHARE", "FOR NO KEY UPDATE NOWAIT"),
    ),
}


@pytest.mark.parametrize("name", list(_G4_VIEWDEFS))
def test_the_g4_viewdef_shapes(name: str) -> None:
    """Each G4 shape: only FOR SHARE / FOR NO KEY UPDATE are written FOR UPDATE, in place
    and byte for byte otherwise, and the view gets one note per clause, in order."""
    from dsql_migrator.core.converter import pg_view_ddl, pg_view_lock_note, pg_view_lock_rewrite

    definition, clauses = _G4_VIEWDEFS[name]
    rewritten = definition.replace("FOR SHARE", "FOR UPDATE").replace(
        "FOR NO KEY UPDATE", "FOR UPDATE"
    )
    assert pg_view_lock_rewrite(definition) == (rewritten, clauses)
    conversion = _pg_convert(_pg_view(definition))
    assert conversion.target_ddl == pg_view_ddl("app.v", rewritten)
    assert [w.message for w in conversion.warnings] == [pg_view_lock_note(c) for c in clauses]
    expected = Classification.MANUAL if clauses else Classification.AUTO
    assert _pg_item(_pg_view(definition)).classification is expected


def test_the_g4_for_no_key_update_view_without_a_wait_policy() -> None:
    """v_nku exactly: its note is the FOR NO KEY UPDATE one, with no wait-policy sentence
    and no FOR KEY SHARE advice."""
    from dsql_migrator.core import query_converter
    from dsql_migrator.core.converter import pg_view_lock_note

    definition, _ = _G4_VIEWDEFS["v_nku"]
    conversion = _pg_convert(_pg_view(definition))
    assert conversion.target_ddl.endswith("\n FOR UPDATE OF t"), conversion.target_ddl
    (warning,) = conversion.warnings
    assert warning.message == pg_view_lock_note("FOR NO KEY UPDATE")
    assert warning.message.startswith("Aurora DSQL does not support FOR NO KEY UPDATE")
    assert "FOR KEY SHARE in the view's target DDL" not in warning.message
    assert query_converter._ROW_LOCK_NOWAIT not in warning.message
    assert query_converter._ROW_LOCK_SKIP_LOCKED not in warning.message


@pytest.mark.parametrize(
    "definition",
    [
        " SELECT 'FOR SHARE'::text AS s\n   FROM t;",
        " SELECT E'FOR NO KEY UPDATE'::text AS s\n   FROM t;",
        ' SELECT t."FOR SHARE"\n   FROM t;',
        # pg_get_viewdef writes a column named share lower case.
        ' SELECT SUBSTRING(t.s FROM 1 FOR t.share) AS "substring"\n   FROM t;',
        ' SELECT SUBSTRING(s FROM 1 FOR share) AS "substring"\n   FROM t;',
        " SELECT t.id\n   FROM t -- FOR SHARE\n;",
        " SELECT t.id\n   FROM t /* FOR NO KEY UPDATE */;",
        # Aurora DSQL runs these two.
        " SELECT t.id\n   FROM t\n FOR KEY SHARE OF t;",
        " SELECT t.id\n   FROM t\n FOR UPDATE OF a;",
    ],
)
def test_lock_like_text_is_left_verbatim(definition: str) -> None:
    from dsql_migrator.core.assessor_postgres import PgViewRowLockRule
    from dsql_migrator.core.converter import pg_view_ddl, pg_view_lock_rewrite

    assert pg_view_lock_rewrite(definition) == (definition, ())
    conversion = _pg_convert(_pg_view(definition))
    assert conversion.target_ddl == pg_view_ddl("app.v", definition)
    assert conversion.warnings == [] and conversion.auto_converted
    view = _pg_view(definition)
    assert PgViewRowLockRule().evaluate(SourceInventory(views=[view])) == []
    assert _pg_item(view).classification is Classification.AUTO


def test_lock_rewrite_composes_with_options_and_enum_cast() -> None:
    """The enum-cast rewrite, the view's options and the lock rewrite each do their part,
    and the view gets both notes."""
    from dsql_migrator.core.converter import pg_view_lock_note

    orders = TableDef(
        name="app.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="status", mysql_type="app.order_status", type_kind="enum",
                      enum_labels=["new", "paid"]),
        ],
        primary_key=["id"],
    )
    view = ViewDef(
        name="app.v_paid",
        definition=" SELECT o.id\n   FROM app.orders o\n  WHERE (o.status = 'paid'::app.order_status)\n"
        " FOR SHARE OF o;",
        options=("security_barrier=true",),
    )
    conversion = _pg_convert(view, tables=[orders])
    assert conversion.target_ddl == (
        'CREATE VIEW "app"."v_paid" WITH (security_barrier=true) AS\nSELECT o.id\n'
        "   FROM app.orders o\n  WHERE (o.status = 'paid'::text)\n FOR UPDATE OF o"
    )
    remodelled, lock = conversion.warnings
    assert "app.orders.status (app.order_status -> text)" in remodelled.message
    assert lock.message == pg_view_lock_note("FOR SHARE")
    item = _pg_item(view, tables=[orders])
    assert item.classification is Classification.MANUAL
    assert [c.rule_id for c in item.concerns] == [
        "VIEW_REMODELLED_COLUMN",
        "VIEW_ROW_LOCK_REWRITTEN",
    ]


def test_evaluation_grades_the_view_review_needed_with_the_same_note() -> None:
    """FAILS WITHOUT THE FIX: Evaluation graded the view Automatic. One finding per
    rewritten clause, in order, each with the conversion note's own text."""
    from dsql_migrator.core.models import EffortLevel

    two = " SELECT a.id\n   FROM app.a,\n    app.b\n FOR SHARE OF a\n FOR NO KEY UPDATE OF b NOWAIT;"
    for definition in (_PG_VIEW, two):
        view = _pg_view(definition)
        conversion = _pg_convert(view)
        item = _pg_item(view)
        assert item.classification is Classification.MANUAL
        assert item.rule_id == "VIEW_ROW_LOCK_REWRITTEN"
        assert item.effort is EffortLevel.SIMPLE
        assert [(c.rule_id, c.risk) for c in item.concerns] == [
            ("VIEW_ROW_LOCK_REWRITTEN", w.message) for w in conversion.warnings
        ]
        assert all(
            "the conversion already writes FOR UPDATE" in c.recommendation for c in item.concerns
        )
    (concern,) = _pg_item(_pg_view(_PG_VIEW)).concerns
    assert concern.risk == _pg_convert(_pg_view(_PG_VIEW)).warnings[0].message


def test_a_materialized_view_gets_no_row_lock_finding() -> None:
    """A materialized view is not converted at all (PG_UNSUPPORTED_RELATION): its lock
    has nothing to be rewritten in."""
    from dsql_migrator.core.assessor_postgres import PgViewRowLockRule

    view = _pg_view(_PG_VIEW, unsupported_kind="materialized view")
    assert PgViewRowLockRule().evaluate(SourceInventory(views=[view])) == []


@pytest.mark.parametrize(
    ("language", "bullet", "row", "advice"),
    [
        (
            "en",
            "a PostgreSQL view is copied as PostgreSQL stores it, except that a `FOR SHARE` or "
            "`FOR NO KEY UPDATE` in it, which Aurora DSQL does not run, is written `FOR UPDATE` "
            "(`VIEW_ROW_LOCK_REWRITTEN`).",
            "| A view holding `FOR SHARE` or `FOR NO KEY UPDATE` (`VIEW_ROW_LOCK_REWRITTEN`) |",
            "; for a `FOR SHARE`, where only the row's existence with the same key matters, "
            "write `FOR KEY SHARE` in the view's target DDL.",
        ),
        (
            "ko",
            "단, 뷰 안의 `FOR SHARE`나 `FOR NO KEY UPDATE`는 Aurora DSQL이 실행하지 않으므로 "
            "`FOR UPDATE`로 바뀝니다(`VIEW_ROW_LOCK_REWRITTEN`).",
            "| `FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 뷰(`VIEW_ROW_LOCK_REWRITTEN`) |",
            "재시도하세요. `FOR SHARE`였고 같은 키를 가진 행이 존재하는지만 중요하다면 뷰의 "
            "타깃 DDL에 `FOR KEY SHARE`를 쓰세요.",
        ),
        (
            "ja",
            "ただし、ビューの中の `FOR SHARE` や `FOR NO KEY UPDATE` は Aurora DSQL が実行しないため、"
            "`FOR UPDATE` になります (`VIEW_ROW_LOCK_REWRITTEN`)。",
            "| `FOR SHARE` や `FOR NO KEY UPDATE` があるビュー (`VIEW_ROW_LOCK_REWRITTEN`) |",
            "再試行してください。元が `FOR SHARE` で、同じキーの行が存在することだけが重要なら、"
            "ビューのターゲット DDL に `FOR KEY SHARE` と書いてください。",
        ),
    ],
)
def test_the_manual_says_a_pg_view_lock_is_written_for_update(
    language: str, bullet: str, row: str, advice: str
) -> None:
    """The Views bullet says it, and the findings reference lists the finding under
    PostgreSQL only, Review needed (Needs an application change before cut over), with
    the FOR KEY SHARE advice for a FOR SHARE only: as pg_view_lock_note, it is not given for
    a FOR NO KEY UPDATE, where it would let a concurrent update of the row's non-key columns
    commit (a lost update the source's lock prevented)."""
    from pathlib import Path

    text = (
        Path(__file__).resolve().parents[1]
        / f"docs/manual/{language}/02-evaluation-and-schema-conversion.md"
    ).read_text(encoding="utf-8")
    assert bullet in " ".join(text.split()), language
    postgres_only = text.split(
        {"en": "#### PostgreSQL only", "ko": "#### PostgreSQL 전용", "ja": "#### PostgreSQL のみ"}[
            language
        ],
        1,
    )[1].split("\n#### ", 1)[0]
    review = postgres_only.split("(Review needed)")[-1]
    (line,) = [line for line in review.splitlines() if line.startswith(row)]
    assert "`40001`" in line, language
    assert advice in line and line.count("`FOR KEY SHARE`") == 1, language
