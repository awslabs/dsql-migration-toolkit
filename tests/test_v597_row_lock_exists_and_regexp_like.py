# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 8: outer-join row locks through TRIM, REGEXP, DATE_ADD / DATE_SUB and a
correlated EXISTS; REGEXP_LIKE's match type.

A MySQL ``SELECT ... FOR UPDATE`` over an outer join whose WHERE needs the nullable side's row
is planned by PostgreSQL, and so Aurora DSQL, as an inner join, and its lock is accepted
(ROW_LOCK_OCC). The tool did not count TRIM / LTRIM / RTRIM, REGEXP (``~``), DATE_ADD /
DATE_SUB (``+`` / ``- INTERVAL``) as strict, nor a correlated EXISTS, which PostgreSQL pulls
up into a semi-join whose condition then counts -- so it said ROW_LOCK_REFUSED where the lock
runs -- and, TRIM not being strict, it missed that ``TRIM(NULL) = b.s`` folds to NULL, which
leaves the join outer: it said ROW_LOCK_OCC there, and Aurora DSQL refuses that lock. Every
verdict below was run on PostgreSQL 16 and on Aurora DSQL with the converted SQL (the
v0.1.597 probes), but the OFFSET and UUID() rows, which follow PostgreSQL 16's rule for an
EXISTS it pulls up (no OFFSET, nothing volatile in its WHERE). Three EXISTS shapes PostgreSQL
accepts -- GROUP BY, DISTINCT, a derived table -- are still refused here: a needless rewrite
only.

MySQL's ``REGEXP_LIKE(s, p, 'i')`` was written ``s ~ p``, which is case-sensitive: the match
type was dropped and the statement graded Automatic. A literal match type of ``c`` / ``i``
letters (the last one wins, MySQL 8.0) is ``~`` / ``~*`` now; any other (``m``, ``n``, ``u``,
NULL, one read at run time) is Review needed. So in a Schema Conversion view too; and a kept
``i`` over a pattern that is not ASCII text is Review needed, since Aurora DSQL's ``~*`` folds
the case of A-Z only. A PostgreSQL source's ``regexp_like(s, p, flags)`` keeps its flags.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    CODE_MYSQL_SEMANTICS,
    CODE_ROW_LOCK_OCC,
    CODE_ROW_LOCK_REFUSED,
    QueryConverter,
)

_LJ = "SELECT a.id FROM t a LEFT JOIN u b ON b.k = a.id"


def _convert(sql: str, source: SourceType = SourceType.MYSQL):
    return QueryConverter(source_type=source).convert(sql)


def _lock_code(sql: str) -> str:
    result = _convert(sql)
    (code,) = [
        w.code for w in result.warnings if w.code in (CODE_ROW_LOCK_OCC, CODE_ROW_LOCK_REFUSED)
    ]
    return code


# -- 1. Strict functions ------------------------------------------------------------------
# FAILS WITHOUT THE FIX: each was noted ROW_LOCK_REFUSED.


@pytest.mark.parametrize(
    "where, fragment",
    [
        ("TRIM(b.s) = 'a'", "TRIM(b.s || '') = 'a'"),
        ("LTRIM(b.s) = 'a'", "LTRIM(b.s || '') = 'a'"),
        ("TRIM(BOTH 'x' FROM b.s) = 'a'", "TRIM(BOTH 'x' FROM b.s || '') = 'a'"),
        ("b.s REGEXP '^A'", "CAST(b.s AS TEXT) ~ '^A'"),
        ("b.s NOT REGEXP '^A'", "NOT CAST(b.s AS TEXT) ~ '^A'"),
        ("REGEXP_LIKE(b.s, '^a', 'i')", "CAST(b.s AS TEXT) ~* '^a'"),
        ("DATE_ADD(b.d, INTERVAL 1 DAY) > '2026-01-01'", "b.d + INTERVAL '1 DAY' > '2026-01-01'"),
        ("DATE_SUB(b.d, INTERVAL 1 DAY) > '2026-01-01'", "b.d - INTERVAL '1 DAY' > '2026-01-01'"),
        ("DATE_ADD(b.d, INTERVAL a.x DAY) > '2026-01-01'", "> '2026-01-01'"),
    ],
)
def test_a_strict_function_of_the_nullable_side_makes_the_lock_occ(where, fragment) -> None:
    sql = f"{_LJ} WHERE {where} FOR UPDATE"
    assert _lock_code(sql) == CODE_ROW_LOCK_OCC
    assert fragment in _convert(sql).converted_sql


def test_trim_of_null_folds_to_null_and_leaves_the_join_outer() -> None:
    # FAILS WITHOUT THE FIX: noted ROW_LOCK_OCC; PostgreSQL folds the strict TRIM(NULL) to
    # NULL before it looks at the joins, and Aurora DSQL refuses the lock (0A000).
    assert _lock_code(f"{_LJ} WHERE TRIM(NULL) = b.s FOR UPDATE") == CODE_ROW_LOCK_REFUSED


@pytest.mark.parametrize(
    "where",
    [
        "TRIM(CONCAT(b.s, NULL)) = 'a'",  # b.s || NULL folds to NULL: needs no row of b
        "LOCATE('a', b.s, 2) > 0",  # written as a CASE: not strict
        "COALESCE(b.x, 0) = 0",
    ],
)
def test_a_value_that_is_not_strict_still_leaves_the_join_outer(where) -> None:
    assert _lock_code(f"{_LJ} WHERE {where} FOR UPDATE") == CODE_ROW_LOCK_REFUSED


# -- 2. A correlated EXISTS ---------------------------------------------------------------
# FAILS WITHOUT THE FIX: each was noted ROW_LOCK_REFUSED.


@pytest.mark.parametrize(
    "sql",
    [
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM u b2 WHERE b2.id = b.id) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x LIMIT 1) FOR UPDATE",
        f"{_LJ} WHERE a.x = 1 AND EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        f"{_LJ} WHERE (EXISTS (SELECT 1 FROM c WHERE c.k = b.x)) FOR UPDATE",
        # The outer row in the select list only too: PostgreSQL drops the select list.
        f"{_LJ} WHERE EXISTS (SELECT b.y FROM c WHERE c.k = b.x) FOR UPDATE",
        # An EXISTS inside the subquery's WHERE is part of the semi-join's condition.
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x AND "
        "EXISTS (SELECT 1 FROM c c4 WHERE c4.id = a.id)) FOR UPDATE",
        # In an inner join's ON.
        f"{_LJ} JOIN c c3 ON c3.id = a.id AND EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        # The nullable side of a parenthesized join.
        "SELECT a.id FROM t a LEFT JOIN (u b JOIN c cc ON cc.id = b.id) ON b.k = a.id "
        "WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        # Two outer joins, both made inner by one EXISTS.
        f"{_LJ} LEFT JOIN c c5 ON c5.id = b.id "
        "WHERE EXISTS (SELECT 1 FROM c WHERE c.k = c5.k AND c.id = b.x) FOR UPDATE",
    ],
)
def test_a_correlated_exists_on_the_nullable_side_makes_the_lock_occ(sql) -> None:
    assert _lock_code(sql) == CODE_ROW_LOCK_OCC


@pytest.mark.parametrize(
    "sql",
    [
        # An anti-join, or an EXISTS PostgreSQL does not pull up (under OR or NOT NOT, tested
        # with IS TRUE, in the outer join's own ON).
        f"{_LJ} WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        f"{_LJ} WHERE a.x = 1 OR EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x) OR "
        "EXISTS (SELECT 1 FROM c WHERE c.id = b.y) FOR UPDATE",
        f"{_LJ} WHERE NOT NOT EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x) IS TRUE FOR UPDATE",
        f"{_LJ} AND EXISTS (SELECT 1 FROM c WHERE c.k = b.x) FOR UPDATE",
        # Correlated through the preserved side only, or through a value that is not strict.
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = a.x) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = COALESCE(b.x, 0)) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k <=> b.x) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x OR c.id = 1) FOR UPDATE",
        # The subquery's own b shadows the outer one.
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c b WHERE b.k = a.x) FOR UPDATE",
        # A subquery PostgreSQL does not pull up: an aggregate, LIMIT 0, an OFFSET, a WITH,
        # the correlation in its JOIN's ON, a volatile function in its WHERE.
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x HAVING COUNT(*) > 0) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x LIMIT 0) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x LIMIT 1 OFFSET 0) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x LIMIT 0, 1) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (WITH w AS (SELECT 1 AS k) SELECT 1 FROM w WHERE w.k = b.x) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c JOIN c c2 ON c2.k = b.x WHERE c.id = c2.id) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x AND RAND() < 2) FOR UPDATE",
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM c WHERE c.k = b.x AND c.u = UUID()) FOR UPDATE",
    ],
)
def test_an_exists_postgresql_does_not_pull_up_leaves_the_join_outer(sql) -> None:
    assert _lock_code(sql) == CODE_ROW_LOCK_REFUSED


# -- 3. REGEXP_LIKE's match type ----------------------------------------------------------


@pytest.mark.parametrize(
    "flag, operator",
    [
        # FAILS WITHOUT THE FIX: written ~ (case-sensitive), graded Automatic.
        ("i", "~*"),
        ("ci", "~*"),
        ("cici", "~*"),
        # The last of c / i wins (MySQL 8.0: 'ic' is case-sensitive).
        ("c", "~"),
        ("ic", "~"),
        ("", "~"),
    ],
)
def test_a_c_or_i_match_type_is_kept(flag, operator) -> None:
    result = _convert(f"SELECT id FROM t WHERE REGEXP_LIKE(s, '^a', '{flag}')")
    assert result.converted_sql == f"SELECT id FROM t WHERE CAST(s AS TEXT) {operator} '^a'"
    assert result.classification is Classification.AUTO, result.warnings
    assert result.warnings == []


def test_a_kept_match_type_reads_in_any_place() -> None:
    result = _convert("SELECT NOT REGEXP_LIKE(s, '^a', 'i') AS m FROM t")
    assert result.converted_sql == "SELECT NOT CAST(s AS TEXT) ~* '^a' AS m FROM t"


@pytest.mark.parametrize(
    "flag, shown",
    [
        # FAILS WITHOUT THE FIX: each was dropped, graded Automatic.
        ("'m'", "'m'"),
        ("'n'", "'n'"),
        ("'u'", "'u'"),
        ("'im'", "'im'"),
        ("'I'", "'I'"),  # MySQL refuses it (error 1210)
        ("NULL", "NULL"),
        ("t.flags", "t.flags"),
    ],
)
def test_another_match_type_is_review_needed(flag, shown) -> None:
    result = _convert(f"SELECT id FROM t WHERE REGEXP_LIKE(s, '^a', {flag})")
    assert result.converted_sql == "SELECT id FROM t WHERE CAST(s AS TEXT) ~ '^a'"
    assert result.classification is Classification.MANUAL
    (note,) = [w for w in result.warnings if w.code == CODE_MYSQL_SEMANTICS]
    assert note.classification is Classification.MANUAL
    assert f"match type {shown}" in note.message, note.message
    assert "~*" in note.message and "'c'" in note.message and "'i'" in note.message


def test_one_note_per_match_type() -> None:
    result = _convert(
        "SELECT id FROM t WHERE REGEXP_LIKE(s, '^a', 'm') OR REGEXP_LIKE(s, '^b', 'm')"
    )
    assert [w.code for w in result.warnings] == [CODE_MYSQL_SEMANTICS]


def test_regexp_like_without_a_match_type_is_unchanged() -> None:
    for sql in ("SELECT id FROM t WHERE REGEXP_LIKE(s, '^a')", "SELECT id FROM t WHERE s REGEXP '^a'"):
        result = _convert(sql)
        assert result.converted_sql == "SELECT id FROM t WHERE CAST(s AS TEXT) ~ '^a'"
        assert result.classification is Classification.AUTO


# -- 4. Review follow-up -------------------------------------------------------------------


def test_an_exists_over_a_table_function_of_the_outer_row_leaves_the_join_outer() -> None:
    # FAILS WITHOUT THE FIX: noted ROW_LOCK_OCC. sqlglot holds JSON_TABLE(...) as a table,
    # but it reads b.j outside the subquery's WHERE, so PostgreSQL does not pull the EXISTS up
    # and the join stays outer (PostgreSQL 18, the converted statement: 0A000).
    sql = (
        f"{_LJ} WHERE EXISTS (SELECT 1 FROM JSON_TABLE(b.j, '$[*]' COLUMNS (k INT PATH '$')) jt "
        "WHERE jt.k = b.x) FOR UPDATE"
    )
    assert _lock_code(sql) == CODE_ROW_LOCK_REFUSED


@pytest.mark.parametrize(
    "pattern, match_type, shown",
    [
        # FAILS WITHOUT THE FIX: each graded Automatic with no note. Aurora DSQL's ~* folds
        # the case of A-Z only (C collation: PostgreSQL 16, 'École' COLLATE "C" ~* '^é' is
        # false), MySQL's every letter's (8.0: REGEXP_LIKE('École', '^é', 'i') is 1).
        ("'^é'", "'i'", "'^é'"),
        ("'^é'", "'ci'", "'^é'"),
        ("?", "'i'", "?"),  # read at run time
        ("t.p", "'i'", "t.p"),
    ],
)
def test_a_case_insensitive_match_past_a_to_z_is_review_needed(pattern, match_type, shown) -> None:
    result = _convert(f"SELECT id FROM t WHERE REGEXP_LIKE(s, {pattern}, {match_type})")
    assert "CAST(s AS TEXT) ~* " in result.converted_sql
    assert result.classification is Classification.MANUAL
    (note,) = [w for w in result.warnings if w.code == CODE_MYSQL_SEMANTICS]
    assert note.classification is Classification.MANUAL
    assert f"match type {match_type}" in note.message, note.message
    assert f"pattern {shown}" in note.message and "A-Z" in note.message, note.message


def test_a_case_sensitive_match_past_a_to_z_needs_no_note() -> None:
    result = _convert("SELECT id FROM t WHERE REGEXP_LIKE(s, '^é', 'c')")
    assert result.converted_sql == "SELECT id FROM t WHERE CAST(s AS TEXT) ~ '^é'"
    assert result.classification is Classification.AUTO and result.warnings == []


def _view(where: str):
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ViewDef

    return SchemaConverter().convert_view(
        ViewDef(name="app.v1", definition=f"select `t`.`id` AS `id` from `app`.`t` where {where}")
    )


@pytest.mark.parametrize(
    "match_type, operator",
    [
        ("'i'", "~*"),  # FAILS WITHOUT THE FIX: written ~ (case-sensitive), no note
        ("'ic'", "~"),
    ],
)
def test_a_view_keeps_the_match_type(match_type, operator) -> None:
    result = _view(f"regexp_like(`t`.`s`,'^a',{match_type})")
    assert f"CAST(\"t\".\"s\" AS TEXT) {operator} '^a'" in result.target_ddl, result.target_ddl
    assert result.warnings == []


@pytest.mark.parametrize(
    "pattern, match_type, written, phrase",
    [
        # FAILS WITHOUT THE FIX: written ~, no note.
        ("'^a'", "'m'", "~ '^a'", "match type 'm'"),
        ("'^é'", "'i'", "~* '^é'", "pattern '^é'"),
    ],
)
def test_a_view_reports_a_match_type_it_cannot_keep(pattern, match_type, written, phrase) -> None:
    result = _view(f"regexp_like(`t`.`s`,{pattern},{match_type})")
    assert f"CAST(\"t\".\"s\" AS TEXT) {written}" in result.target_ddl, result.target_ddl
    (note,) = result.warnings
    assert note.classification is Classification.MANUAL
    assert phrase in note.message, note.message


@pytest.mark.parametrize(
    "flags, written",
    [
        # FAILS WITHOUT THE FIX: each written s ~ '^a', its flags dropped.
        ("'i'", "s ~* '^a'"),
        ("'ci'", "s ~* '^a'"),
        ("'n'", "REGEXP_LIKE(s, '^a', 'n')"),
        ("'in'", "REGEXP_LIKE(s, '^a', 'in')"),
        ("t.f", "REGEXP_LIKE(s, '^a', t.f)"),
        # As before: the last of c / i wins in PostgreSQL too ('ic' is case-sensitive).
        ("'c'", "s ~ '^a'"),
        ("'ic'", "s ~ '^a'"),
        ("''", "s ~ '^a'"),
    ],
)
def test_a_postgresql_regexp_like_keeps_its_flags(flags, written) -> None:
    result = _convert(f"SELECT id FROM t WHERE regexp_like(s, '^a', {flags})", SourceType.POSTGRES)
    assert result.converted_sql == f"SELECT id FROM t WHERE {written}"
    assert result.classification is Classification.AUTO, result.warnings


def test_a_postgresql_regexp_like_without_flags_is_unchanged() -> None:
    result = _convert("SELECT id FROM t WHERE regexp_like(s, '^a')", SourceType.POSTGRES)
    assert result.converted_sql == "SELECT id FROM t WHERE s ~ '^a'"
