# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 12: a MySQL string alias after a JSON path or a DATE / TIME / TIMESTAMP literal
is read as the alias.

MySQL's ``->`` / ``->>`` and its typed temporal literals take exactly one quoted string; a
string after it is the column's alias (MySQL 8.0 and 5.7: ``SELECT attrs->>'$.a' 'a'`` returns
a column ``a``, and so do ``DATE '2024-01-01' 'd'``, ``TIME '10:00' 'x'`` and ``TIMESTAMP
'2024-01-01 10:00:00' 't'``). sqlglot's parser joined the two strings into one CONCAT: the path
``'$.a' || 'a'``, computed at run time, so Review needed with the alias lost; and for a typed
literal a parse error. sqlglot's MySQL tokenizer gives TIMESTAMP as TIMESTAMPTZ. ``DATETIME
'...'`` is no typed literal in MySQL (8.0 refuses it: 1054 alone, 1064 with an alias), so it
is not read so here either.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import QueryConverter

AUTO = Classification.AUTO

_TYPED = (("t", (("id", "int"), ("attrs", "json"), ("name", "varchar(10)"))),)


def _convert(sql: str, *, typed: bool):
    return QueryConverter(
        source_type=SourceType.MYSQL, column_types=_TYPED if typed else ()
    ).convert(sql)


# (the statement with a string alias, the same with AS)
_ALIASED = [
    ("SELECT id, attrs->>'$.a' 'a' FROM t", "SELECT id, attrs->>'$.a' AS 'a' FROM t"),
    ("SELECT id, attrs->'$.a' 'a' FROM t", "SELECT id, attrs->'$.a' AS 'a' FROM t"),
    ("SELECT id, attrs->'$.a' \"a\" FROM t", "SELECT id, attrs->'$.a' AS \"a\" FROM t"),
    ("SELECT attrs->>'$.a' 'a', id FROM t", "SELECT attrs->>'$.a' AS 'a', id FROM t"),
    ("SELECT DATE '2024-01-01' 'd'", "SELECT DATE '2024-01-01' AS 'd'"),
    ("SELECT TIME '10:00' 'x'", "SELECT TIME '10:00' AS 'x'"),
    ("SELECT TIMESTAMP '2024-01-01 10:00:00' 't'", "SELECT TIMESTAMP '2024-01-01 10:00:00' AS 't'"),
]


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize(("sql", "with_as"), _ALIASED, ids=[sql for sql, _ in _ALIASED])
def test_a_string_after_a_json_path_or_a_temporal_literal_is_its_alias(
    sql: str, with_as: str, typed: bool
) -> None:
    result = _convert(sql, typed=typed)
    expected = _convert(with_as, typed=typed)
    assert expected.classification is AUTO and expected.warnings == []
    assert result.converted_sql == expected.converted_sql
    assert result.classification is AUTO
    assert result.warnings == []


def test_the_aliased_forms_read_as_written() -> None:
    assert _convert("SELECT id, attrs->'$.a' 'a' FROM t", typed=True).converted_sql == (
        "SELECT id, JSON_EXTRACT_PATH(attrs, 'a') AS \"a\" FROM t"
    )
    assert _convert("SELECT DATE '2024-01-01' 'd'", typed=False).converted_sql == (
        "SELECT CAST('2024-01-01' AS DATE) AS \"d\""
    )
    assert _convert("SELECT TIMESTAMP '2024-01-01 10:00:00' 't'", typed=False).converted_sql == (
        "SELECT CAST('2024-01-01 10:00:00' AS TIMESTAMP) AS \"t\""
    )


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
def test_a_string_alias_where_mysql_refuses_one_is_refused(typed: bool) -> None:
    # MySQL refuses a string after the path in a WHERE (1064): no alias there.
    result = _convert("SELECT id FROM t WHERE attrs->>'$.a' 'a' = 'x'", typed=typed)
    assert result.converted_sql is None
    assert [w.code for w in result.warnings] == ["PARSE_ERROR"]


def test_adjacent_strings_elsewhere_are_still_one_string() -> None:
    # Guards: quoted strings next to each other anywhere else are the one string MySQL reads.
    assert _convert("SELECT id FROM t WHERE name = 'a' 'b'", typed=True).converted_sql == (
        "SELECT id FROM t WHERE name = 'ab'"
    )
    assert _convert(
        "SELECT id FROM t WHERE DATE '2024-01-01' = '2024-01-' '01'", typed=True
    ).converted_sql == "SELECT id FROM t WHERE CAST('2024-01-01' AS DATE) = '2024-01-01'"
    # A path in parentheses was read with its alias already.
    assert _convert("SELECT (attrs->'$.a') 'a' FROM t", typed=True).converted_sql == (
        "SELECT (JSON_EXTRACT_PATH(attrs, 'a')) AS \"a\" FROM t"
    )


def test_a_postgresql_source_is_untouched() -> None:
    # PostgreSQL's -> takes an expression; 'a' 'b' on one line is its syntax error, and a
    # DATE '...' literal stays as it is.
    pg = QueryConverter(source_type=SourceType.POSTGRES)
    assert pg.convert("SELECT DATE '2024-01-01' AS d").converted_sql == (
        "SELECT CAST('2024-01-01' AS DATE) AS d"
    )
    assert [w.code for w in pg.convert("SELECT DATE '2024-01-01' 'd'").warnings] == [
        "PARSE_ERROR",
        "TEST_AS_WRITTEN",  # a SELECT: Test on target sends it as written
    ]


# MySQL's typed literals are DATE '...', TIME '...' and TIMESTAMP '...' only. Any other type
# word before a string, and one with parentheses (a call), is a column or a function and the
# string its alias (MySQL 8.0: SELECT text 'note' FROM comments returns the column, CHAR(65)
# 'c' returns 'A', DATE(created_at) 'day' the date). sqlglot read each as the string cast to
# that type, graded Automatic: CAST('note' AS TEXT) returned the constant on every row, CAST('c'
# AS VARCHAR(65)) 'c' for 'A', and CAST('day' AS DATE(CREATED_AT)) Aurora DSQL refuses.
_TYPE_WORD_TABLES = (
    ("comments", (("id", "int"), ("text", "text"))),
    ("ev", (("id", "int"), ("datetime", "datetime"), ("year", "year"), ("json", "json"), ("bool", "tinyint(1)"))),
    ("orders", (("id", "int"), ("created_at", "datetime"))),
)
_TYPE_WORD_ALIASED = [
    ("SELECT text 'note' FROM comments", "SELECT text AS 'note' FROM comments"),
    ("SELECT datetime 'dt' FROM ev", "SELECT datetime AS 'dt' FROM ev"),
    ("SELECT year 'y' FROM ev", "SELECT year AS 'y' FROM ev"),
    ("SELECT json 'j' FROM ev", "SELECT json AS 'j' FROM ev"),
    ("SELECT bool 'b' FROM ev", "SELECT bool AS 'b' FROM ev"),
    ("SELECT CHAR(65) 'c'", "SELECT CHAR(65) AS 'c'"),
    ("SELECT DATE(created_at) 'day', COUNT(*) FROM orders GROUP BY DATE(created_at)",
     "SELECT DATE(created_at) AS 'day', COUNT(*) FROM orders GROUP BY DATE(created_at)"),
    ("SELECT TIME(created_at) 'tm' FROM orders", "SELECT TIME(created_at) AS 'tm' FROM orders"),
    ("SELECT TIMESTAMP(created_at) 'ts' FROM orders", "SELECT TIMESTAMP(created_at) AS 'ts' FROM orders"),
    ("SELECT YEAR(created_at) 'y' FROM orders", "SELECT YEAR(created_at) AS 'y' FROM orders"),
]


def _convert_typed_words(sql: str, *, typed: bool):
    return QueryConverter(
        source_type=SourceType.MYSQL, column_types=_TYPE_WORD_TABLES if typed else ()
    ).convert(sql)


@pytest.mark.parametrize("typed", [False, True], ids=["untyped", "typed"])
@pytest.mark.parametrize(("sql", "with_as"), _TYPE_WORD_ALIASED, ids=[sql for sql, _ in _TYPE_WORD_ALIASED])
def test_a_string_after_another_type_word_or_a_call_is_its_alias(sql: str, with_as: str, typed: bool) -> None:
    result = _convert_typed_words(sql, typed=typed)
    expected = _convert_typed_words(with_as, typed=typed)
    assert expected.classification is AUTO and expected.warnings == []
    assert result.converted_sql == expected.converted_sql
    assert result.classification is AUTO
    assert result.warnings == []


def test_the_type_word_aliases_read_as_written() -> None:
    assert _convert_typed_words("SELECT text 'x' FROM comments", typed=True).converted_sql == (
        "SELECT text AS \"x\" FROM comments"
    )
    assert _convert_typed_words("SELECT CHAR(65) 'c'", typed=False).converted_sql == 'SELECT CHR(65) AS "c"'
    assert _convert_typed_words("SELECT DATE(created_at) 'day' FROM orders", typed=True).converted_sql == (
        "SELECT CAST(created_at AS DATE) AS \"day\" FROM orders"
    )
    assert _convert_typed_words("SELECT TIMESTAMP(created_at) 'ts' FROM orders", typed=True).converted_sql == (
        "SELECT CAST(created_at AS TIMESTAMP) AS \"ts\" FROM orders"
    )


def test_what_mysql_reads_before_a_string_is_kept() -> None:
    # Guards: a DATE / TIME / TIMESTAMP literal is still one; NULL, MySQL's BINARY operator and
    # an INTERVAL before a string read as before; a call with no string after it is a call.
    assert _convert_typed_words("SELECT DATE '2024-01-01'", typed=False).converted_sql == (
        "SELECT CAST('2024-01-01' AS DATE)"
    )
    assert _convert_typed_words("SELECT TIME '10:00' 'x'", typed=False).converted_sql == (
        "SELECT CAST('10:00' AS TIME) AS \"x\""
    )
    assert _convert_typed_words("SELECT NULL 'x'", typed=False).converted_sql == 'SELECT NULL AS "x"'
    assert _convert_typed_words("SELECT BINARY 'a' 'x'", typed=False).converted_sql == (
        "SELECT CONVERT_TO('ax', 'UTF8')"
    )
    assert _convert_typed_words(
        "SELECT INTERVAL '1' DAY + created_at FROM orders", typed=True
    ).converted_sql == "SELECT created_at + INTERVAL '1 DAY' FROM orders"
    assert _convert_typed_words("SELECT DATE(created_at) FROM orders", typed=True).converted_sql == (
        "SELECT CAST(created_at AS DATE) FROM orders"
    )


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        # FAILS WITHOUT THE FIX: + INTERVAL 'nx', a second interval, which Aurora DSQL refuses
        # (MySQL 8.0 returns the date a day later, in a column nx).
        ("SELECT created_at + INTERVAL 1 DAY 'nx' FROM orders",
         "SELECT created_at + INTERVAL '1 DAY' AS \"nx\" FROM orders"),
        # FAILS WITHOUT THE FIX: + INTERVAL '2', two seconds; MySQL adds the number 2 to the
        # date's number, which is no interval.
        ("SELECT created_at + INTERVAL 1 DAY + 2 FROM orders",
         "SELECT created_at + INTERVAL '1 DAY' + 2 FROM orders"),
        # Each interval with its own INTERVAL, as before.
        ("SELECT created_at + INTERVAL 1 DAY + INTERVAL 2 HOUR FROM orders",
         "SELECT created_at + INTERVAL '1 DAY' + INTERVAL '2 HOUR' FROM orders"),
    ],
)
def test_a_mysql_interval_is_one_interval(sql: str, written: str) -> None:
    # MySQL has no sum of intervals written INTERVAL 1 DAY '2' HOUR: a string after the unit is
    # the alias.
    assert _convert_typed_words(sql, typed=True).converted_sql == written
