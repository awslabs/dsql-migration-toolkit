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
