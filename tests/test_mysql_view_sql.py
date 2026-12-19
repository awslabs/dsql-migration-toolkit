# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""core/mysql_view_sql.py, the MySQL view / query expression rewriter, imports on its own.

It was split out of core/converter.py (B6), and the converter imports it back to re-export
every name. So it must not import the converter at its top level. If it did, importing it
before the converter, or importing the Query Converter (which reads the rewriter from it)
before the converter, would fail on a partly initialised module. Each check runs in a fresh
interpreter, because this test session has already imported the converter."""

import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    "module", ["dsql_migrator.core.mysql_view_sql", "dsql_migrator.core.query_converter"]
)
def test_imports_without_loading_the_schema_converter(module: str) -> None:
    code = (
        f"import importlib, sys; importlib.import_module({module!r}); "
        "print('dsql_migrator.core.converter' in sys.modules)"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "False", out.stdout


def test_lock_in_share_mode_in_a_view_becomes_for_update() -> None:
    """Aurora DSQL creates a view whose body has FOR SHARE, but every SELECT from it fails
    (0A000, live-probed), so Schema Conversion writes MySQL's LOCK IN SHARE MODE as FOR
    UPDATE, with a note; it wrote FOR SHARE with none."""
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    ddl, _untranslated, _misformatted, issues = _converted_mysql_view(
        "app.v", "select `t`.`id` AS `id` from `t` lock in share mode"
    )
    assert "FOR UPDATE" in ddl and "SHARE" not in ddl, ddl
    (issue,) = [text for text in issues if "LOCK IN SHARE MODE" in text]
    assert "written FOR UPDATE" in issue and "40001" in issue


def test_for_update_in_a_view_is_kept_with_no_note() -> None:
    """Aurora DSQL runs a view with FOR UPDATE (live-probed): kept as written."""
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    ddl, _untranslated, _misformatted, issues = _converted_mysql_view(
        "app.v", "select `t`.`id` AS `id` from `t` for update"
    )
    assert ddl.endswith("FOR UPDATE"), ddl
    assert not [text for text in issues if "FOR UPDATE" in text], issues


@pytest.mark.parametrize(
    "sql, written, was",
    [
        ("SELECT id FROM t FOR SHARE", "SELECT id FROM t FOR UPDATE", "FOR SHARE"),
        ("SELECT id FROM t FOR NO KEY UPDATE NOWAIT", "SELECT id FROM t FOR UPDATE NOWAIT",
         "FOR NO KEY UPDATE"),
        ("SELECT id FROM t FOR SHARE OF t SKIP LOCKED", "SELECT id FROM t FOR UPDATE OF t SKIP LOCKED",
         "FOR SHARE"),
        ("SELECT id FROM t FOR UPDATE", "SELECT id FROM t FOR UPDATE", None),
        ("SELECT id FROM t FOR KEY SHARE", "SELECT id FROM t FOR KEY SHARE", None),
    ],
)
def test_rewrite_unsupported_lock_strength(sql: str, written: str, was: "str | None") -> None:
    import sqlglot
    from sqlglot import exp

    from dsql_migrator.core.mysql_view_sql import rewrite_unsupported_lock_strength

    tree = sqlglot.parse_one(sql, read="postgres")
    assert rewrite_unsupported_lock_strength(tree.find(exp.Lock)) == was
    assert tree.sql(dialect="postgres") == written


# ---------------------------------------------------------------------------
# A view's check option and SQL SECURITY (v0.1.593 A2). Aurora DSQL accepts
# WITH (check_option=...), the trailing WITH ... CHECK OPTION and security_invoker, and
# refuses a check option on a view it cannot write through (a join, no plain column:
# 0A000 "WITH CHECK OPTION is supported only on automatically updatable views"), all
# live-probed.
# ---------------------------------------------------------------------------

_SHOW_CREATE = (
    "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY {security} VIEW `app`.`v` AS "
)
_ONE_TABLE = (
    "select `app`.`t`.`id` AS `id`,`app`.`t`.`s` AS `s` from `app`.`t` "
    "where (`app`.`t`.`s` = 'open')"
)


def _convert(body: str, security: str = "DEFINER"):
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    return _converted_mysql_view("app.v", _SHOW_CREATE.format(security=security) + body)


def test_cascaded_check_option_is_kept_as_a_view_option() -> None:
    """sqlglot cannot read the trailing clause: the whole SHOW CREATE VIEW text fell back to
    a raw command, emitted inside a CREATE VIEW (CREATE VIEW ... AS CREATE ALGORITHM=...)
    and graded AUTO, so Apply failed."""
    import sqlglot
    from sqlglot import exp

    ddl, untranslated, misformatted, issues = _convert(f"{_ONE_TABLE} WITH CASCADED CHECK OPTION")
    assert "CREATE ALGORITHM" not in ddl and "DEFINER" not in ddl, ddl
    assert "check_option=cascaded" in ddl, ddl
    assert (untranslated, misformatted, issues) == ((), (), ())
    reparsed = sqlglot.parse_one(ddl, read="postgres")
    assert isinstance(reparsed, exp.Create)
    assert "WITH (check_option=cascaded) AS SELECT" in reparsed.sql(dialect="postgres")


@pytest.mark.parametrize("clause", ["WITH LOCAL CHECK OPTION", "with local check option;"])
def test_local_check_option(clause: str) -> None:
    ddl, _untranslated, _misformatted, issues = _convert(f"{_ONE_TABLE} {clause}")
    assert "check_option=local" in ddl and "CHECK OPTION" not in ddl.upper(), ddl
    assert issues == ()


def test_a_bare_check_option_is_cascaded() -> None:
    """MySQL's default: WITH CHECK OPTION is WITH CASCADED CHECK OPTION."""
    ddl, _untranslated, _misformatted, _issues = _convert(f"{_ONE_TABLE} WITH CHECK OPTION")
    assert "check_option=cascaded" in ddl, ddl


def test_check_option_on_a_join_view_is_left_out_with_a_note() -> None:
    ddl, _untranslated, _misformatted, issues = _convert(
        "select `a`.`id` AS `id`,`b`.`x` AS `x` from (`app`.`t` `a` join `app`.`u` `b` "
        "on((`a`.`id` = `b`.`id`))) WITH CASCADED CHECK OPTION"
    )
    assert "check_option" not in ddl and "CHECK OPTION" not in ddl, ddl
    assert 'JOIN "app"."u"' in ddl, ddl
    (note,) = issues
    assert "(WITH CASCADED CHECK OPTION)" in note
    assert "the clause is left out" in note and "the view is read-only" in note


def test_check_option_on_a_view_with_no_plain_column_is_left_out() -> None:
    ddl, _untranslated, _misformatted, issues = _convert(
        "select upper(`app`.`t`.`s`) AS `u` from `app`.`t` where (`app`.`t`.`s` = 'open') "
        "WITH LOCAL CHECK OPTION"
    )
    assert "check_option" not in ddl, ddl
    (note,) = issues
    assert "(WITH LOCAL CHECK OPTION)" in note and "at least one column read straight" in note


@pytest.mark.parametrize(
    "body",
    [
        "select distinct `app`.`t`.`id` AS `id` from `app`.`t`",
        "select `app`.`t`.`s` AS `s`,count(0) AS `n` from `app`.`t` group by `app`.`t`.`s`",
        "select `app`.`t`.`id` AS `id` from `app`.`t` limit 5",
        "select `app`.`t`.`id` AS `id` from `app`.`t` union select `app`.`u`.`id` AS `id` "
        "from `app`.`u`",
        "with `c` as (select `app`.`t`.`id` AS `id` from `app`.`t`) select `c`.`id` AS `id` "
        "from `c`",
        "select `a`.`id` AS `id` from `app`.`t` `a`, `app`.`u` `b`",
    ],
)
def test_check_option_is_left_out_where_aurora_dsql_cannot_write_through(body: str) -> None:
    ddl, _untranslated, _misformatted, issues = _convert(f"{body} WITH CASCADED CHECK OPTION")
    assert "check_option" not in ddl, ddl
    assert [note for note in issues if "CHECK OPTION" in note], issues


def test_sql_security_invoker_becomes_security_invoker() -> None:
    """Left out, the view read its tables with its owner's privileges on Aurora DSQL: a
    user who may read the view would read those tables through it."""
    ddl, _untranslated, _misformatted, issues = _convert(
        f"{_ONE_TABLE} WITH LOCAL CHECK OPTION", security="INVOKER"
    )
    assert "security_invoker=TRUE" in ddl, ddl
    assert ddl.index("security_invoker") < ddl.index("check_option=local"), ddl
    assert issues == ()
    ddl, *_rest = _convert("select `app`.`t`.`id` AS `id` from `app`.`t`", security="INVOKER")
    assert "security_invoker=TRUE" in ddl and "check_option" not in ddl, ddl


def test_sql_security_definer_adds_nothing() -> None:
    """MySQL's DEFINER rights are what an Aurora DSQL view has by default (its owner's)."""
    ddl, _untranslated, _misformatted, issues = _convert(_ONE_TABLE)
    assert ddl.startswith('CREATE VIEW "app"."v" AS\nSELECT'), ddl
    assert "security" not in ddl.lower() and issues == ()


@pytest.mark.parametrize(
    "definition",
    [
        # sqlglot falls back to a raw command for what it cannot read.
        _SHOW_CREATE.format(security="DEFINER")
        + "select `app`.`t`.`id` AS `id` from `app`.`t` procedure analyse()",
        # MySQL's TABLE statement, which sqlglot reads as no query at all.
        "table `t`",
    ],
)
def test_an_unparsed_view_text_is_not_converted(definition: str) -> None:
    """None: the view is then Schema Conversion's not-converted MANUAL placeholder
    (VIEW_NOT_CONVERTED), not that text wrapped in a CREATE VIEW and graded AUTO."""
    from dsql_migrator.core.mysql_view_sql import _converted_mysql_view

    assert _converted_mysql_view("app.v", definition) is None
