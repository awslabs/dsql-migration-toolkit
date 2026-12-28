# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Query Converter: no freeze on a long comment, the user's own PostgreSQL text, and the
parameters.

A comment of hyphens after a string, with no line break behind it, kept the converter busy
forever: the pattern that looks for a string's continuation could split a run of hyphens in
two at every place. A PostgreSQL statement was always written again by the SQL library, which
dropped or changed parts of it with no note: ``date_trunc``'s time zone, the operator of
``data->>$1``, ``to_hex``, the quotes in ``date_bin``. And MySQL's ``LIMIT ?, ?`` became ``LIMIT
%s OFFSET %s``, which takes the two values the other way round, graded Automatic.
"""

from __future__ import annotations

import itertools
import re
import signal
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import (
    _PostgresQueryDialect,
    _STRING_CONTINUATION_GAP,
    QueryConversionResult,
    QueryConverter,
)
from tests._rendered_query import rendered
from tests.test_g25_docs import LANGS, _has
from tests.test_v595_manual_query_converter import _section_91

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL


def _pg(sql: str) -> QueryConversionResult:
    return QueryConverter(source_type=SourceType.POSTGRES).convert(sql)


def _mysql(sql: str) -> QueryConversionResult:
    return QueryConverter(source_type=SourceType.MYSQL).convert(sql)


def _codes(result: QueryConversionResult) -> list[str]:
    return [warning.code for warning in result.warnings]


# -- 1. No freeze ----------------------------------------------------------------------


@contextmanager
def _within(seconds: float) -> Iterator[None]:
    """Fail when the block runs longer than ``seconds``, and stop it: a pattern that
    backtracks would never return. The converter may turn the exception into a note."""
    stopped: list[str] = []

    def stop(*_args: object) -> None:
        stopped.append(f"still running after {seconds} s")
        raise TimeoutError(stopped[0])

    before = signal.signal(signal.SIGALRM, stop)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, before)
    assert not stopped, stopped


_HYPHENS = "-" * 5000


@pytest.mark.parametrize(
    "sql",
    [
        # Read after an E'...' string, in a statement that holds a \'.
        f"SELECT E'it\\'s' {_HYPHENS}",
        f"SELECT E'it\\'s' {_HYPHENS} /* c */ x",
        # Read between two strings: the block comment is no continuation.
        f"SELECT 'a' /* c */ {_HYPHENS}\n'b'",
        f"SELECT 'a' {_HYPHENS}\n/* c */ 'b'",
        # A run of spaces after the line break had the same fault.
        f"SELECT 'a'\n{' ' * 5000}/* c */ 'b'",
        f"SELECT 'a' --{' -' * 2500}\n/* c */ 'b'",
    ],
    ids=["after an E string", "comment behind it", "between strings", "before a line break",
         "spaces", "spaced hyphens"],
)
def test_a_long_comment_after_a_string_does_not_freeze_the_converter(sql: str) -> None:
    with _within(5):
        result = _pg(sql)
    assert result.original_sql == sql


@pytest.mark.parametrize("read", ["match", "fullmatch"])
@pytest.mark.parametrize("run", ["-", " -", "\n", "\n ", "\n--"])
def test_the_continuation_pattern_reads_a_long_run_in_linear_time(read: str, run: str) -> None:
    with _within(1):
        getattr(_STRING_CONTINUATION_GAP, read)(run * 5000 + "x")


def test_every_gap_that_continues_a_string_is_still_read() -> None:
    # The pattern before, whose ambiguity is what froze: the same texts, only short ones here.
    ambiguous = re.compile(
        r"(?:[ \t\f]|--[^\n\r]*)*[\n\r](?:[ \t\n\r\f\v]+|--[^\n\r]*[\n\r])*"
    )
    accepted = 0
    for length in range(7):
        for characters in itertools.product(" -\nx\v", repeat=length):
            gap = "".join(characters)
            before, now = ambiguous.match(gap), _STRING_CONTINUATION_GAP.match(gap)
            assert (before and before.end()) == (now and now.end()), repr(gap)
            whole = bool(_STRING_CONTINUATION_GAP.fullmatch(gap))
            assert bool(ambiguous.fullmatch(gap)) == whole, repr(gap)
            accepted += whole
    assert accepted > 500
    for gap in ("\n", " \t\n", " -- c\n", "\n-- c\n  -- d\r\n\t", "--\n", "\r\n", "\n\v "):
        assert rendered(f"SELECT 'a'{gap}'b'").startswith("SELECT 'ab'"), repr(gap)


# -- 2. A PostgreSQL statement -----------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT date_trunc('month', created_at, 'Asia/Seoul') AS m, count(*) FROM orders GROUP BY 1",
        "UPDATE orders SET day = date_trunc('day', created_at, 'Asia/Seoul')",
        "SELECT * FROM t WHERE meta->>$1 = $2",
        "select  id ,\n        name   -- the label\nfrom   t\nwhere  a<>1 and b != 2;",
        "SELECT $$it's$$, 'a'\n'b', x::int4, now(), c ISNULL FROM t",
        "SELECT * FROM t WHERE a = :name AND b = %(other)s AND c = ?",
        "CREATE VIEW v AS SELECT to_hex(id) FROM t",
        "BEGIN; UPDATE t SET a = pow(b, 2); COMMIT",
    ],
)
def test_a_postgresql_statement_with_nothing_to_change_is_the_users_own_text(sql: str) -> None:
    for pretty in (False, True):
        result = QueryConverter(source_type=SourceType.POSTGRES).convert(sql, pretty=pretty)
        assert result.converted_sql == sql
        assert result.classification is AUTO and result.warnings == []


def test_a_flagged_statement_with_nothing_to_change_is_the_users_own_text_too() -> None:
    sql = "select  id from t where a = B'1' for update"
    result = _pg(sql)
    assert result.converted_sql == sql and result.classification is MANUAL
    assert set(_codes(result)) == {"BIT_STRING", "ROW_LOCK_OCC"}


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        ("ABORT", "ROLLBACK"),
        ("END", "COMMIT"),
        ("START TRANSACTION", "BEGIN"),
        ("RELEASE sp1", "RELEASE SAVEPOINT sp1"),
        ("COMMIT AND NO CHAIN", "COMMIT"),
        ("CREATE INDEX ix ON t (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        ("CREATE INDEX ASYNC ix ON t USING btree (a)", "CREATE INDEX ASYNC ix ON t(a)"),
        (
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE PROCEDURE f()",
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
        ),
        ("SELECT 1as x", "SELECT 1 AS x"),
    ],
)
def test_a_statement_aurora_dsql_takes_in_another_form_is_still_written_so(
    sql: str, written: str
) -> None:
    assert _pg(sql).converted_sql == written


@pytest.mark.parametrize(
    ("expression", "written"),
    [
        ("date_trunc('month', c, 'Asia/Seoul')", "DATE_TRUNC('month', c, 'Asia/Seoul')"),
        ("to_hex(id)", "TO_HEX(id)"),
        ("date_bin('15 minutes', c, '2001-01-01')", "DATE_BIN('15 minutes', c, '2001-01-01')"),
        ("date_part($1, c)", "DATE_PART($1, c)"),
        ("current_time", "CURRENT_TIME"),
        ("current_timestamp(0)", "CURRENT_TIMESTAMP(0)"),
        ("d->>$1", "d ->> $1"),
        ("d->$1", "d -> $1"),
        ("d->>key", "d ->> key"),
        ("d->(n + 1)", "d -> (n + 1)"),
        ("d->'items'->-1->>'sku'", "d -> 'items' -> -1 ->> 'sku'"),
        ("d->'a'->>'b'", "d -> 'a' ->> 'b'"),
        ("- a ^ 2", "-a ^ 2"),
        ("log10(n)", "LOG10(n)"),
        ("string_agg(DISTINCT a, ',')", "STRING_AGG(DISTINCT a, ',')"),
        ("json_object('{a,1}')", "JSON_OBJECT('{a,1}')"),
        ("json_object('a': 1)", "JSON_OBJECT('a': 1)"),
        ("extract(epoch FROM c)", "EXTRACT(EPOCH FROM c)"),
        ("substring(s FROM 2 FOR 3)", "SUBSTRING(s FROM 2 FOR 3)"),
    ],
)
def test_a_statement_written_again_keeps_its_calls_and_arguments(
    expression: str, written: str
) -> None:
    # The FOR SHARE is what changes: Aurora DSQL has none.
    result = _pg(f"SELECT {expression} FROM t FOR SHARE")
    assert result.converted_sql == f"SELECT {written} FROM t FOR UPDATE"
    assert _codes(result) == ["ROW_LOCK_REWRITTEN"]


def test_a_lateral_unnest_keeps_the_name_of_its_ordinality_column() -> None:
    # FAILS WITHOUT THE FIX: AS u(tag), so u.n is refused.
    result = _pg(
        "SELECT u.n FROM t JOIN LATERAL unnest(t.tags) WITH ORDINALITY AS u(tag, n) ON true "
        "FOR SHARE OF t"
    )
    assert result.converted_sql == (
        "SELECT u.n FROM t JOIN LATERAL UNNEST(t.tags) WITH ORDINALITY AS u(tag, n) ON TRUE "
        "FOR UPDATE OF t"
    )
    assert _codes(result) == ["ROW_LOCK_REWRITTEN"]


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        ('CREATE INDEX ix ON t ("Func"(a))', 'CREATE INDEX ASYNC ix ON t("Func"(a))'),
        ('SELECT "doThing"(id), s."Other"(id), lower(a) FROM t FOR SHARE',
         'SELECT "doThing"(id), s."Other"(id), LOWER(a) FROM t FOR UPDATE'),
        ('CREATE TABLE t (id serial PRIMARY KEY, c text DEFAULT "newId"())',
         'CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) PRIMARY KEY, '
         'c TEXT DEFAULT "newId"())'),
    ],
)
def test_a_quoted_functions_name_keeps_its_case(
    monkeypatch: pytest.MonkeyPatch, sql: str, written: str
) -> None:
    # Only "Func" names that function: "FUNC" is another one, or none.
    result = _pg(sql)
    assert result.converted_sql == written
    assert "REWRITE_DIFFERENCE" not in _codes(result)
    # A name written in another case is a call lost, and one gained.
    monkeypatch.setattr(_PostgresQueryDialect.Generator, "normalize_func", lambda self, name: name.upper())
    (note,) = [w for w in _pg(sql).warnings if w.code == "REWRITE_DIFFERENCE"]
    assert '() is missing. "' in note.message


@pytest.mark.parametrize(
    ("call", "written"),
    [
        ('"substring"((name)::text, 1, 3)', '"substring"(CAST((name) AS TEXT), 1, 3)'),
        # "position"(string, substring) has its arguments the other way round from POSITION(a IN b).
        ("\"position\"(name, 'x'::text)", "\"position\"(name, CAST('x' AS TEXT))"),
        ("\"overlay\"(name, 'a', 1, 2)", "\"overlay\"(name, 'a', 1, 2)"),
        ("\"json_object\"('{a,1}'::text[])", "\"json_object\"(CAST('{a,1}' AS TEXT[]))"),
        ("\"normalize\"(name, 'NFC')", "\"normalize\"(name, 'NFC')"),
    ],
)
def test_a_call_postgresql_writes_with_a_quoted_name_is_kept(call: str, written: str) -> None:
    # pg_dump, pg_get_indexdef() and pg_get_viewdef() quote a name that is also a keyword.
    result = _pg(f"CREATE INDEX ix ON public.t USING btree ({call})")
    assert result.converted_sql == f"CREATE INDEX ASYNC ix ON public.t({written})"
    assert _codes(result) == _codes(_pg("CREATE INDEX ix ON public.t USING btree (lower(name))"))


def test_a_part_lost_while_the_statement_is_written_again_is_flagged() -> None:
    # The SQL library writes the FROM 1 that a FOR alone means: a value the user did not write.
    result = _pg("SELECT id FROM t WHERE substring(a for 3) = 'abc' FOR SHARE")
    assert result.classification is MANUAL
    (note,) = [w for w in result.warnings if w.code == "REWRITE_DIFFERENCE"]
    assert note.classification is MANUAL
    assert " 1 is new. Compare the two statements" in note.message
    # Left alone, there is nothing to flag.
    assert _pg("SELECT id FROM t WHERE substring(a for 3) = 'abc'").warnings == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT interval '1' day, interval '2 hours', 1.50, .5, 1e3 FROM t FOR SHARE",
        "SELECT 'a'\n'b', $$c$$, E'd\\'e', N'f', :name, ?, $1, %s FROM t WHERE x = 'y' FOR SHARE",
        "SELECT CAST(a AS int), b::text, coalesce(c, 0), count(*) FILTER (WHERE d > 1) FROM t "
        "FOR SHARE",
        "CREATE TABLE t (id serial PRIMARY KEY, c timestamptz DEFAULT now(), n numeric(10,2) "
        "CHECK (char_length(x) > 3))",
        "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY (MINVALUE 1 MAXVALUE 1000) "
        "PRIMARY KEY, tags text[])",
        "CREATE INDEX ix ON t (lower(a), (b + 1)) WHERE c > 10",
    ],
)
def test_a_statement_that_keeps_every_part_is_not_flagged(sql: str) -> None:
    result = _pg(sql)
    assert result.converted_sql != sql
    assert "REWRITE_DIFFERENCE" not in _codes(result)


# -- 3. Parameters -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "written"),
    [
        (
            "SELECT id FROM t WHERE a = ? LIMIT ? OFFSET ?",
            "SELECT id FROM t WHERE a = ? LIMIT ? OFFSET ?",
        ),
        ("SELECT id FROM t WHERE a = :a", "SELECT id FROM t WHERE a = :a"),
        ("INSERT INTO t (a, b) VALUES (?, ?)", "INSERT INTO t (a, b) VALUES (?, ?)"),
        # A named value is bound by its name, wherever it stands.
        ("SELECT id FROM t LIMIT :skip, :size", "SELECT id FROM t LIMIT :size OFFSET :skip"),
    ],
)
def test_a_parameter_is_kept_as_the_source_writes_it(sql: str, written: str) -> None:
    # FAILS WITHOUT THE FIX: psycopg's %s and %(a)s, which a JDBC, PHP or Node driver refuses.
    result = _mysql(sql)
    assert result.converted_sql == written
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("sql", "written", "says"),
    [
        (
            "SELECT id FROM users WHERE a = ? LIMIT ?, ?",
            "SELECT id FROM users WHERE a = ? LIMIT ? OFFSET ?",
            ["in this order: 1, 3, 2.", "takes the row count first, then the offset"],
        ),
        (
            "SELECT IF(a IS NULL, ?, 0), GREATEST(a, ?), ? FROM t",
            "SELECT CASE WHEN a IS NULL THEN ? ELSE 0 END, CASE WHEN a IS NULL OR ? IS NULL THEN "
            "NULL ELSE GREATEST(a, ?) END, ? FROM t",
            ["in this order: 1, 2, 2, 3.", "Bind value 2 each time"],
        ),
        (
            "SELECT LEAST(?, ?)",
            "SELECT CASE WHEN ? IS NULL OR ? IS NULL THEN NULL ELSE LEAST(?, ?) END",
            ["in this order: 1, 2, 1, 2.", "Bind values 1, 2 each time"],
        ),
    ],
)
def test_a_new_bind_order_is_flagged(sql: str, written: str, says: list[str]) -> None:
    # FAILS WITHOUT THE FIX: Automatic, with no note.
    result = _mysql(sql)
    assert result.converted_sql == written
    assert result.classification is MANUAL
    (note,) = result.warnings
    assert note.code == "PARAMETER_ORDER" and note.classification is MANUAL
    for phrase in says:
        assert phrase in note.message


def test_a_postgresql_sources_new_bind_order_is_flagged_only_when_it_is_written_again() -> None:
    sql = "SELECT id FROM t OFFSET ? LIMIT ?"
    assert _pg(sql).converted_sql == sql and _pg(sql).warnings == []
    result = _pg(f"{sql} FOR SHARE")
    assert result.converted_sql == "SELECT id FROM t LIMIT ? OFFSET ? FOR UPDATE"
    assert _codes(result) == ["ROW_LOCK_REWRITTEN", "PARAMETER_ORDER"]
    assert "in this order: 2, 1." in result.warnings[-1].message


# -- 4. The manual ---------------------------------------------------------------------------


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_names_the_parameters_and_the_kept_text(lang: str) -> None:
    section = _section_91(lang)
    for phrase in ("`?`", "`:name`", "`LIMIT ?, ?`", "`LIMIT ? OFFSET ?`", "`GREATEST(a, ?)`"):
        assert _has(lang, section, phrase), phrase
    kept = {
        "en": "A statement that needs no change is returned exactly as you wrote it.",
        "ko": "바꿀 부분이 없는 SQL 문은 쓴 그대로 돌려줍니다.",
        "ja": "変更が不要な文は、書かれたまま返します。",
    }
    assert _has(lang, section, kept[lang])
