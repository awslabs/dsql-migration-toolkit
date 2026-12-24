# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A MySQL name PostgreSQL reserves (``User``, ``End``) is written quoted, so its spelling
matters: a table's is the Evaluation inventory's, else the query's own; a column the inventory
does not tell stays in lower case, with a note that says what was written."""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import CODE_MIXED_CASE_NAME, QueryConverter

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL

_NAMES = (("shop.User", ("id", "User")), ("shop.t", ("id", "End")))


def _known(sql: str, names=_NAMES, **kwargs):
    types = tuple((table, tuple((c.lower(), "int") for c in columns)) for table, columns in names)
    return QueryConverter(column_types=types, column_names=names, **kwargs).convert(sql)


def _notes(result) -> list[str]:
    return [w.message for w in result.warnings if w.code == CODE_MIXED_CASE_NAME]


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        ("SELECT User FROM User", 'SELECT "User" FROM "User"'),
        ("SELECT id FROM user", 'SELECT id FROM "User"'),
        ("SELECT User.id, User.* FROM User", 'SELECT "User".id, "User".* FROM "User"'),
        ("SELECT u.id FROM shop.User u", 'SELECT u.id FROM shop."User" AS u'),
        ("UPDATE User SET id = 1 WHERE User.id = 2", 'UPDATE "User" SET id = 1 WHERE "User".id = 2'),
        ("DELETE FROM User WHERE id = 1", 'DELETE FROM "User" WHERE id = 1'),
        ("INSERT INTO User (User) VALUES (1)", 'INSERT INTO "User" ("User") VALUES (1)'),
        ("CREATE INDEX i ON User (id)", 'CREATE INDEX ASYNC i ON "User"(id NULLS FIRST)'),
        ("ALTER TABLE User ADD COLUMN a INT", 'ALTER TABLE "User" ADD COLUMN a INT'),
        ("DROP TABLE User", 'DROP TABLE "User"'),
    ],
)
def test_a_table_is_written_as_the_inventory_spells_it(sql: str, converted: str) -> None:
    result = _known(sql)
    assert result.converted_sql == converted
    # Each name is the schema's: nothing to check.
    assert result.classification is AUTO


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        ("SELECT id FROM User", 'SELECT id FROM "User"'),
        ("SELECT User.id FROM User", 'SELECT "User".id FROM "User"'),
        ("SELECT id FROM USER", 'SELECT id FROM "USER"'),
        ("CREATE TABLE User (id INT PRIMARY KEY)", 'CREATE TABLE "User" (id INT PRIMARY KEY)'),
    ],
)
def test_a_table_the_inventory_lacks_is_written_as_the_query_writes_it(
    sql: str, converted: str
) -> None:
    for result in (QueryConverter().convert(sql), _known(sql, names=(("t", ("id",)),))):
        assert result.converted_sql == converted
        assert result.classification is MANUAL
        (note,) = _notes(result)
        assert f'(written "{"USER" if "USER" in sql else "User"}")' in note
        assert "unquoted" not in note


def test_a_server_that_stores_table_names_in_lower_case_gets_them_so() -> None:
    settings = {"lower_case_table_names": "1"}
    result = QueryConverter(server_settings=settings).convert("SELECT User.id FROM User")
    assert result.converted_sql == 'SELECT "user".id FROM "user"'
    settings = {"lower_case_table_names": "0"}
    result = QueryConverter(server_settings=settings).convert("SELECT User.id FROM User")
    assert result.converted_sql == 'SELECT "User".id FROM "User"'


@pytest.mark.parametrize("evaluated", [False, True])
def test_a_qualifier_that_names_the_inserted_table_is_spelled_as_it(evaluated: bool) -> None:
    sql = "INSERT INTO User (id, n) VALUES (1, 2) ON DUPLICATE KEY UPDATE n = User.n + VALUES(n)"
    if evaluated:
        result = _known(sql.replace("User", "user"), names=(("shop.User", ("id", "n")),))
        assert _notes(result) == []
    else:
        result = QueryConverter().convert(sql)
        (note,) = _notes(result)
        assert note.startswith('User (written "User") is')
    assert result.converted_sql == (
        'INSERT INTO "User" (id, n) VALUES (1, 2) ON CONFLICT DO UPDATE SET n = "User".n + EXCLUDED.n'
    )


def test_a_qualifier_that_names_another_table_is_not() -> None:
    result = QueryConverter().convert("INSERT INTO t (n) VALUES (1) ON DUPLICATE KEY UPDATE n = User.n")
    assert result.converted_sql.endswith('SET n = "user".n')


def test_a_qualifier_in_a_new_tables_check_is_spelled_as_it() -> None:
    result = QueryConverter().convert("CREATE TABLE User (id INT PRIMARY KEY, n INT, CHECK (User.n > 1))")
    assert result.converted_sql == (
        'CREATE TABLE "User" (id INT PRIMARY KEY, n INT, CHECK ("User".n > 1))'
    )


def test_a_delete_target_is_spelled_as_the_alias_it_names() -> None:
    result = QueryConverter().convert("DELETE User FROM t AS User")
    assert result.converted_sql == 'DELETE "user" FROM t AS "user"'


def test_two_tables_that_differ_only_in_case_give_no_other_spelling() -> None:
    names = (("User", ("id",)), ("user", ("id",)))
    assert _known("SELECT id FROM USER", names=names).converted_sql == 'SELECT id FROM "USER"'
    assert _known("SELECT id FROM User", names=names).converted_sql == 'SELECT id FROM "User"'


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # One spelling for one name, whatever the query's own case.
        ("SELECT User FROM c GROUP BY user", 'SELECT "user" FROM c GROUP BY "user"'),
        ("SELECT End FROM c", 'SELECT "end" FROM c'),
    ],
)
def test_an_unknown_column_stays_in_lower_case_and_its_note_says_so(sql: str, converted: str) -> None:
    result = QueryConverter().convert(sql)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    (note,) = _notes(result)
    name = sql.split()[1]
    assert note.startswith(f'{name} (written "{name.lower()}") is a reserved word on Aurora DSQL')
    assert "Run Evaluation on the source (Step 1)" in note


def test_another_name_keeps_the_unquoted_note() -> None:
    unquoted, reserved = _notes(QueryConverter().convert("SELECT User, Total FROM c"))
    assert unquoted.startswith("Name(s) Total are written unquoted")
    assert reserved.startswith('User (written "user") is a reserved word')


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        # A name of the statement's own folds where it is defined and where it is used.
        (
            "WITH User AS (SELECT 1 AS id) SELECT User.id FROM User",
            'WITH "user" AS (SELECT 1 AS id) SELECT "user".id FROM "user"',
        ),
        ("SELECT User.id FROM t AS User", 'SELECT "user".id FROM t AS "user"'),
        ("SELECT id FROM t AS End", 'SELECT id FROM t AS "end"'),
    ],
)
def test_an_alias_or_a_cte_is_folded_as_before(sql: str, converted: str) -> None:
    result = _known(sql)
    assert (result.converted_sql, result.classification) == (converted, AUTO)
