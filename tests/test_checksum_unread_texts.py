# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CHECKSUM of a MySQL text column whose applied type is another one.

MySQL uses a text only when it is already what Aurora DSQL prints for the value. Aurora DSQL is
asked how it reads every other text ('Jan 2, 2024', '1e3', 'yes'), so the two sides cannot read
one text differently. The source double runs the tool's own MySQL statements in SQLite; the
target double answers from a table of readings.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from decimal import Decimal
from typing import Any, Iterator, Optional

import psycopg
import pytest

import dsql_migrator.core.validator as v
from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
from dsql_migrator.core.source_dialect.mysql import MySQLSourceDialect
from dsql_migrator.core.validation_sql import (
    _CONCAT_MAX_TERMS,
    _mysql_checksum_expr,
    _mysql_row_token,
    _pg_row_token,
    UNREAD_TOKEN,
    build_mysql_page_checksum_first_sql,
    build_mysql_pk_token_sql,
    build_mysql_unread_rows_sql,
    build_pg_page_checksum_first_sql,
    build_pg_read_texts_sql,
    checksum_target_types,
)

# ---------------------------------------------------------------------------
# Doubles
# ---------------------------------------------------------------------------


class _Sum:
    """SUM as MySQL's DECIMAL gives it: SQLite's integers end at 63 bits."""

    def __init__(self) -> None:
        self.total: Optional[int] = None

    def step(self, value: object) -> None:
        if value is not None:
            number = UNREAD_TOKEN if isinstance(value, float) else int(value)  # type: ignore[call-overload]
            self.total = (self.total or 0) + number

    def finalize(self) -> Optional[str]:
        return None if self.total is None else str(self.total)


def _database() -> sqlite3.Connection:
    """SQLite with the MySQL functions of the statements. Python's $, like MySQL 8's, also
    matches before a line break at the end."""
    db = sqlite3.connect(":memory:", isolation_level=None)
    db.execute("ATTACH ':memory:' AS app")

    def null_or(function: Any) -> Any:
        return lambda *args: None if None in args else function(*args)

    db.create_function("MD5", 1, null_or(lambda s: hashlib.md5(s.encode()).hexdigest()))
    db.create_function("CONV", 3, null_or(lambda s, _from, _to: str(int(s, 16))))
    db.create_function("REGEXP", 2, null_or(lambda p, s: re.search(p, s) is not None))
    db.create_function("RIGHT_", 2, null_or(lambda s, n: s[-n:]))
    db.create_function("LOCATE", 2, null_or(lambda part, s: s.find(part) + 1))
    db.create_function("CONCAT", -1, null_or(lambda *a: "".join(map(str, a))))
    db.create_function(
        "CONCAT_WS", -1, lambda sep, *a: sep.join(str(x) for x in a if x is not None)
    )
    db.create_function("IF", 3, lambda test, yes, no: yes if test else no)
    db.create_aggregate("SUM", 1, _Sum)
    return db


def _run(db: sqlite3.Connection, statement: str, params: Any = ()) -> sqlite3.Cursor:
    return db.execute(statement.replace(" RIGHT(", " RIGHT_("), params)


class _Result:
    def __init__(self, source: "_Source", cursor: Any) -> None:
        self._source, self._cursor = source, cursor

    def __iter__(self) -> Iterator[tuple]:
        return iter(self._cursor)

    def scalar(self) -> object:
        return self._cursor.fetchone()[0]

    def close(self) -> None:
        self._source.closed += 1


class _Source:
    """The MySQL source: ``rows`` of ``table`` in SQLite."""

    def __init__(self, table: TableDef, rows: "list[tuple]") -> None:
        self._db = _database()
        columns = ", ".join(
            f'"{c.name}" {"INTEGER" if c.mysql_type == "int" else "TEXT"}' for c in table.columns
        )
        self._db.execute(f'CREATE TABLE app."t" ({columns})')
        marks = ", ".join("?" * len(table.columns))
        self._db.executemany(f'INSERT INTO app."t" VALUES ({marks})', rows)
        self.statements: "list[tuple[str, dict, object]]" = []
        self.closed = 0

    def execute(
        self, statement: object, parameters: Any = None, execution_options: object = None
    ) -> _Result:
        self.statements.append((str(statement), dict(parameters or {}), execution_options))
        return _Result(self, _run(self._db, str(statement), parameters or {}))

    def seconds(self) -> "list[tuple[str, dict, object]]":
        """The statements that read the rows MySQL did not read."""
        return [s for s in self.statements if s[0].startswith("SELECT CASE WHEN CONCAT(")]


_READ = {
    "Jan 2, 2024": "2024-01-02",
    "20240102": "2024-01-02",
    "01/02/2024": "2024-01-02",
    "2024-01-02\n": "2024-01-02",
    "2024-01-02 03:04": "2024-01-02 03:04",  # a date drops the clock, so the text stays
}


def _token(row: "tuple[int, int, Optional[str]]") -> int:
    """The row token of (id, n, the printed date)."""
    others = hashlib.md5(f"{row[0]}|{row[1]}".encode()).hexdigest()
    return _token_of(others, [row[2]])


def _token_of(digest: str, printed: "list[Optional[str]]") -> int:
    parts = "|".join([digest, *("~N" if p is None else p for p in printed)])
    return int(hashlib.md5(parts.encode()).hexdigest()[:15], 16)


class _Target:
    """Aurora DSQL: adds up the tokens of what it reads from the texts it is given."""

    def __init__(self, error: Optional[Exception] = None) -> None:
        self.questions: "list[list[list]]" = []
        self.opened = self.closed = 0
        self._error = error
        self._sum = 0

    def cursor(self) -> "_Target":
        self.opened += 1
        return self

    def execute(self, statement: Any, arrays: "list[list]") -> None:
        text = statement.as_string(None)
        assert text.count("%s::text[]") == text.count("%") == len(arrays)
        self.questions.append(arrays)
        if self._error is not None:
            raise self._error
        self._sum = 0
        for digest, *texts in zip(*arrays):
            if any(t is not None and t not in _READ and t != "2024-01-02" for t in texts):
                raise psycopg.errors.InvalidDatetimeFormat("invalid input syntax")
            self._sum += _token_of(digest, [_READ.get(t, t) for t in texts])

    def fetchone(self) -> tuple:
        return (Decimal(self._sum),)

    def close(self) -> None:
        self.closed += 1


def _table(primary_key: "tuple[str, ...]" = ("id",)) -> TableDef:
    return TableDef(
        name="app.t",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="n", mysql_type="int", nullable=False),
            ColumnDef(name="d", mysql_type="varchar(40)", target_type="date"),
        ],
        primary_key=list(primary_key),
    )


_ROWS = [
    (1, 10, "2024-01-02"), (2, 20, "Jan 2, 2024"), (3, 30, None), (4, 40, "2024-01-02\n"),
    (5, 50, "2024-01-03"), (6, 60, "2024-01-04"), (7, 70, "2024-01-02 03:04"),
]
_STORED = sum(_token((i, n, _READ.get(d, d))) for i, n, d in _ROWS)  # type: ignore[arg-type]


def _checksum(
    source: _Source, target: Any, table: TableDef, page_size: int = 2, beat: Any = None
) -> str:
    return v._source_checksum_for(
        MySQLSourceDialect(), source, table, page_size, on_page=beat, expected_rows=len(_ROWS),
        unread=v._unread_rows(source, target, table, beat),
    )


# ---------------------------------------------------------------------------
# The reading of a table
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("page_size", [1, 2, 3, 100])
@pytest.mark.parametrize("key", [("id",), ("n", "id"), ()])
def test_a_text_counts_as_what_aurora_dsql_reads_from_it(monkeypatch, key, page_size) -> None:  # noqa: ANN001
    monkeypatch.setattr(v, "_mysql_key_pages_in_order", lambda *_a: True)
    table = _table(key)
    source, target = _Source(table, _ROWS), _Target()
    assert _checksum(source, target, table, page_size) == str(_STORED)
    # Only the three texts in another form are asked for, each once, none of the others.
    asked = [text for _digests, texts in target.questions for text in texts]
    assert asked == ["Jan 2, 2024", "2024-01-02\n", "2024-01-02 03:04"]
    assert target.opened == target.closed == len(target.questions)
    assert source.closed == len(source.seconds())


def test_pages_that_cannot_be_trusted_still_ask_for_the_texts(monkeypatch) -> None:  # noqa: ANN001
    def refused(*_args: object, **_kwargs: object) -> str:
        raise v.PagedReadError("the pages overlap")

    monkeypatch.setattr(v, "_source_checksum_keyset", refused)
    table = _table()
    assert _checksum(_Source(table, _ROWS), _Target(), table) == str(_STORED)


def test_the_second_statement_reads_the_page_of_the_first() -> None:
    table = _table()
    source = _Source(table, _ROWS)
    _checksum(source, _Target(), table)
    pages = [s for s in source.statements if "page_tok" in s[0]]
    seconds = source.seconds()
    # Pages: ids 1-2, 3-4, 5-6 (nothing to ask), 7.
    assert len(pages) == 4
    assert [params for _sql, params, _options in seconds] == [
        {"page": 2}, {"last": 2, "page": 2}, {"last": 6, "page": 2},
    ]
    first, after, _last = [sql for sql, _params, _options in seconds]
    order = " ORDER BY `app`.`t`.`id` LIMIT :page"
    assert first.endswith(" FROM `app`.`t`" + order)
    assert after.endswith(" FROM `app`.`t` WHERE `id` > :last" + order)
    # The texts of a page can be larger than memory: they are streamed.
    assert all(o == {"stream_results": True, "max_row_buffer": 10} for _s, _p, o in seconds)


def test_the_second_statement_of_a_composite_key_has_the_cursor_of_its_page(monkeypatch) -> None:  # noqa: ANN001
    monkeypatch.setattr(v, "_mysql_key_pages_in_order", lambda *_a: True)
    table = _table(("n", "id"))
    source = _Source(table, _ROWS)
    _checksum(source, _Target(), table)
    pages = [(s, p) for s, p, _options in source.statements if "SUM(ck_tok)" in s]
    seconds = [(s, p) for s, p, _options in source.seconds()]
    assert [params for _sql, params in seconds] == [
        params for _sql, params in (pages[0], pages[1], pages[3])
    ]
    for (sql, _params), (page, _same) in zip(seconds, (pages[0], pages[1], pages[3])):
        assert page.endswith(sql[sql.index(" FROM `app`.`t`"):] + ") ckpage")


def test_a_whole_table_statement_returns_only_the_rows_to_ask_for() -> None:
    table = _table(())
    source = _Source(table, _ROWS)
    _checksum(source, _Target(), table)
    ((sql, params, _options),) = source.seconds()
    assert params == {} and sql == build_mysql_unread_rows_sql(table, None)
    assert " ORDER BY " not in sql and " LIMIT " not in sql
    assert sql.endswith(" END IS NOT NULL")


@pytest.mark.parametrize("key", [("id",), ()])
def test_a_table_of_usual_texts_costs_nothing_more(key) -> None:  # noqa: ANN001
    table = _table(key)
    rows = [(i, i, "2024-01-02") for i in range(1, 6)]
    source, target = _Source(table, rows), _Target()
    total = v._source_checksum(
        source, table, 5, unread=v._unread_rows(source, target, table)
    )
    assert total == str(sum(_token(row) for row in rows))
    assert source.seconds() == [] and target.questions == []


def test_a_text_that_aurora_dsql_refuses_is_a_difference() -> None:
    """No row can hold it, so its row counts as no row can."""
    table = _table()
    target = _Target()
    source = _Source(table, [(1, 10, "no date"), (2, 20, "2024-01-02")])
    total = v._source_checksum(source, table, 9, unread=v._unread_rows(source, target, table))
    assert total == str(_token((2, 20, "2024-01-02")) - 1)
    assert target.closed == 1


def test_a_failed_question_fails_the_checksum() -> None:
    table = _table()
    source, target = _Source(table, _ROWS), _Target(psycopg.OperationalError("connection lost"))
    with pytest.raises(psycopg.OperationalError):
        _checksum(source, target, table)
    assert target.closed == 1 and source.closed == 1


@pytest.mark.parametrize("key", [("id",), ("n", "id"), ()])
def test_a_row_that_mysql_does_not_return_fails_the_checksum(monkeypatch, key) -> None:  # noqa: ANN001
    """MySQL gives NULL for a JSON text over max_allowed_packet, like for a row that it read."""
    monkeypatch.setattr(v, "_mysql_key_pages_in_order", lambda *_a: True)
    monkeypatch.setattr(
        v, "build_mysql_unread_rows_sql",
        lambda *args: build_mysql_unread_rows_sql(*args).replace(
            "SELECT CASE WHEN ", "SELECT CASE WHEN `n` = 40 THEN NULL WHEN ", 1
        ),
    )
    table = _table(key)
    source = _Source(table, _ROWS)
    with pytest.raises(RuntimeError, match="^MySQL did not return the texts of at least 1 row") as error:
        _checksum(source, _Target(), table, 9)
    assert "Raise max_allowed_packet on the source" in str(error.value)
    assert "2024" not in str(error.value)


def test_a_sum_without_a_way_to_ask_stays_a_difference() -> None:
    table = _table()
    assert int(v._source_checksum(_Source(table, _ROWS), table, 2)) >= UNREAD_TOKEN


# ---------------------------------------------------------------------------
# The questions
# ---------------------------------------------------------------------------


class _Rows:
    """A source that returns ``rows`` for any statement."""

    def __init__(self, rows: "list[tuple]") -> None:
        self.rows, self.closed = rows, 0

    def execute(self, *_args: object, **_kwargs: object) -> "_Rows":
        return self

    def __iter__(self) -> Iterator[tuple]:
        return iter(self.rows)

    def close(self) -> None:
        self.closed += 1


def _asked(monkeypatch: Any, texts: "list[str]") -> "tuple[list[int], int]":
    """How many rows each question holds, and the beats."""
    questions: "list[int]" = []
    beats: "list[None]" = []
    monkeypatch.setattr(
        v, "_tokens_read_by_target", lambda _c, _t, rows: questions.append(len(rows)) or 1
    )
    source = _Rows([(None,), *((json.dumps(["d", text]),) for text in texts)])
    unread = v._unread_rows(source, object(), _table(), lambda: beats.append(None))
    assert unread("", {"page": 5000}, len(texts)) == len(questions)
    assert source.closed == 1
    return questions, len(beats)


def test_a_question_holds_at_most_one_mebibyte_or_one_row(monkeypatch) -> None:  # noqa: ANN001
    assert _asked(monkeypatch, ["x" * 600_000] * 3) == ([1, 1, 1], 3)
    assert _asked(monkeypatch, ["x" * 300_000] * 4) == ([3, 1], 2)
    assert _asked(monkeypatch, ["x", "y" * 3_000_000, "z"]) == ([1, 1, 1], 3)


def test_a_question_holds_at_most_5000_rows(monkeypatch) -> None:  # noqa: ANN001
    assert _asked(monkeypatch, ["x"] * 10_001) == ([5000, 5000, 1], 3)


def _kinds(**applied: str) -> TableDef:
    ddl = ", ".join(f'"{name}" {kind}' for name, kind in applied.items())
    targets = checksum_target_types(f'CREATE TABLE "app"."t" ({ddl})')
    return TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False)] + [
            ColumnDef(name=name, mysql_type="varchar(60)", target_type=targets[name])
            for name in applied
        ],
        primary_key=["id"],
    )


@pytest.mark.parametrize(
    ("applied", "read"),
    [
        ("smallint", 'CAST("t0" AS bigint)::text'),
        ("integer", 'CAST("t0" AS bigint)::text'),
        ("bigint", 'CAST("t0" AS bigint)::text'),
        ("numeric(12,2)", 'round(CAST("t0" AS numeric), 6)::text'),
        ("boolean", 'CAST("t0" AS boolean)::text'),
        ("timestamp(3)", 'CAST("t0" AS timestamp)::text'),
        ("timestamptz", "(CAST(\"t0\" AS timestamptz) AT TIME ZONE 'UTC')::text"),
        ("timestamp(3) with time zone", "(CAST(\"t0\" AS timestamptz) AT TIME ZONE 'UTC')::text"),
        ("inet", 'CAST("t0" AS inet)::text'),
        ("cidr", 'CAST("t0" AS cidr)::text'),
        ("macaddr", "replace(CAST(\"t0\" AS macaddr)::text, ':', '')"),
        ("bytea", "encode(CAST(\"t0\" AS bytea), 'hex')"),
        ("date", 'CASE WHEN CAST("t0" AS timestamp) = CAST("t0" AS date) '
                 'THEN CAST("t0" AS date)::text ELSE "t0" END'),
    ],
)
def test_aurora_dsql_reads_the_text_as_the_applied_type(applied: str, read: str) -> None:
    """Without the length and the precision of the type: what they drop is a difference."""
    statement = build_pg_read_texts_sql(_kinds(c=applied)).as_string(None)
    assert f"COALESCE(replace(replace({read}, '~', '~~'), '|', '~|'), '~N')" in statement
    assert statement.count("%") == 2  # psycopg reads any other as a placeholder
    assert statement.startswith("SELECT SUM(('x' || lpad(substr(md5(concat_ws('|', ")
    assert statement.endswith(' FROM unnest(%s::text[], %s::text[]) AS r(digest, "t0")')


def test_the_date_that_a_time_drops_of_a_text_shows() -> None:
    statement = build_pg_read_texts_sql(_kinds(c="time")).as_string(None)
    assert 'THEN ("t0")::text ELSE CAST("t0" AS time)::text END' in statement
    assert statement.count("%") == 2


# ---------------------------------------------------------------------------
# The row token
# ---------------------------------------------------------------------------


def test_a_table_without_such_a_column_keeps_its_statements() -> None:
    table = TableDef(
        name="app.t",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="n", mysql_type="varchar(10)"),
            ColumnDef(name="p", mysql_type="decimal(10,2)"),
        ],
        primary_key=["id"],
    )
    assert build_mysql_page_checksum_first_sql(table, "id") == (
        "SELECT COALESCE(SUM(page_tok), 0), MAX(page_pk), COUNT(*) FROM (SELECT `id` AS page_pk, "
        "CAST(CONV(SUBSTRING(MD5(CONCAT_WS('|', "
        "COALESCE(REPLACE(REPLACE(CAST(`id` AS CHAR), '~', '~~'), '|', '~|'), '~N'), "
        "COALESCE(REPLACE(REPLACE(CAST(`n` AS CHAR), '~', '~~'), '|', '~|'), '~N'), "
        "COALESCE(REPLACE(REPLACE(CAST(`p` AS DECIMAL(65, 2)), '~', '~~'), '|', '~|'), '~N'))), "
        "1, 15), 16, 10) AS DECIMAL(65, 0)) AS page_tok "
        "FROM `app`.`t` ORDER BY `id` LIMIT :page) ckpage"
    )
    assert build_pg_page_checksum_first_sql(table, "id", 5000).as_string(None) == (
        "SELECT COALESCE(SUM(page_tok), 0), (array_agg(page_pk::text ORDER BY page_pk))[COUNT(*)], "
        "COUNT(*) FROM (SELECT \"id\" AS page_pk, ('x' || lpad(substr(md5(concat_ws('|', "
        "COALESCE(replace(replace(\"id\"::text, '~', '~~'), '|', '~|'), '~N'), "
        "COALESCE(replace(replace(\"n\"::text, '~', '~~'), '|', '~|'), '~N'), "
        "COALESCE(replace(replace(round(\"p\", 2)::text, '~', '~~'), '|', '~|'), '~N'))), "
        "1, 15), 16, '0'))::bit(64)::bigint AS page_tok "
        "FROM \"app\".\"t\" ORDER BY \"id\" LIMIT 5000) ckpage"
    )
    assert build_mysql_pk_token_sql(table, "id") == (
        f"SELECT `id` AS pk, {_mysql_row_token(table)} AS tok FROM `app`.`t` "
        "ORDER BY `id` LIMIT :sample_size"
    )


def test_a_row_without_another_compared_column_has_the_same_digest_on_both_ends() -> None:
    table = _kinds(c="date")
    table = table.model_copy(update={"columns": table.columns[1:], "primary_key": []})
    assert "MD5(CONCAT(MD5(CONCAT_WS('|', '~N')), '|', " in _mysql_row_token(table)
    assert "md5(concat_ws('|', md5(concat_ws('|', '~N')), " in _pg_row_token(table).as_string(None)


def test_a_postgres_source_keeps_one_flat_token() -> None:
    """PostgreSQL reads the text itself, on both ends."""
    table = _kinds(c="date")
    assert _pg_row_token(table, True).as_string(None).count("md5(") == 1
    assert _pg_row_token(table, False).as_string(None).count("md5(") == 2


def test_the_texts_are_groups_of_the_same_size_on_both_ends() -> None:
    count = 2 * _CONCAT_MAX_TERMS
    table = _kinds(**{f"c{i}": "integer" for i in range(count)})
    # The digest and the columns are three groups; the digest of the other columns is one more.
    assert _mysql_row_token(table).count("MD5(CONCAT(") == 3 + 1
    assert _pg_row_token(table).as_string(None).count("md5(concat_ws(") == 3 + 1 + 1
    asked = build_pg_read_texts_sql(table).as_string(None)
    assert asked.count("md5(concat_ws(") == 3 + 1

    def split(sql: str, term: str) -> "list[int]":
        return [part.count(term) for part in re.split(r"(?i)md5\(concat(?:_ws)?\(", sql)]

    assert split(_mysql_row_token(table), " IS NULL, '~N'")[-3:] == [95, 96, 1]
    assert split(asked, "'~N')")[-3:] == [95, 96, 1]
    # Here with the id, which is in the digest.
    assert split(_pg_row_token(table).as_string(None), "'~N')")[-3:] == [1 + 95, 96, 1]


def test_each_text_is_tested_once_in_a_statement() -> None:
    for count in (1, 20):
        table = _kinds(**{f"c{i}": "integer" for i in range(count)})
        assert _mysql_row_token(table).count(" REGEXP '^") == count
        assert build_mysql_unread_rows_sql(table, "").count(" REGEXP '^") == count


# ---------------------------------------------------------------------------
# What MySQL reads by itself
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("applied", "as_printed", "asked"),
    [
        ("integer", ["7", "0", "-7", "100"],
         ["", "007", "+7", "-0", " 7", "7 ", "7\n", "7.0", "1e3", "0x1F", "\uff17", "abc"]),
        ("numeric(12,2)", ["1.50", "-7", "007", "0"],
         ["", ".5", "1.", "1e3", "+7", " 7", "7\n", "NaN", "Infinity", "1,000", "\uff17"]),
        ("date", ["2024-01-02"],
         ["2024-1-2", "20240102", "2024/01/02", "01/02/2024", "2024-01-02 03:04", "2024-01-02\n",
          "12024-01-02", "infinity", "0044-03-15 BC", "Jan 2, 2024"]),
        ("timestamp", ["2024-01-02 03:04:05", "2024-01-02 03:04:05.12"],
         ["2024-01-02", "2024-01-02 3:04", "2024-01-02T03:04:05", "2024-01-02 03:04:05.120",
          "2024-01-02 03:04:05.1234567", "2024-01-02 03:04:05.0", "2024-01-02 24:00:00",
          "2024-01-02 03:04:05+09", "2024-01-02 03:04:05\n", "-infinity"]),
        ("timestamptz", ["2024-01-02 03:04:05", "2024-01-02 03:04:05.12"],
         ["2024-01-02 03:04:05+00", "2024-01-02 03:04:05Z", "2024-01-02 03:04:05\n"]),
        ("time", ["12:30:45", "23:59:59.000001"],
         ["12:30", "1:02:03", "24:00:00", "12:30:45.50", "12:30:45Z", "12:30:45\n",
          "2024-01-02 12:30:45"]),
        ("inet", ["1.2.3.4", "1.2.3.4/8"],
         ["", "::1", "01.2.3.4", "1.2.3", "1.2.3.4/", "1.2.3.4/08", "1.2.3.4\n", "1.2.3.4/8\n"]),
        ("cidr", ["1.2.3.4", "1.2.0.0/16"], ["10.1", "2001:db8::/32"]),
        ("boolean", [], ["1", "0", "true", "false", "yes"]),
        ("macaddr", [], ["08:00:2b:01:02:03"]),
        ("bytea", [], ["\\x00ff", "abc", ""]),
    ],
)
def test_mysql_uses_only_a_text_that_aurora_dsql_prints(
    applied: str, as_printed: "list[str]", asked: "list[str]"
) -> None:
    column = _kinds(c=applied).columns[1]
    expression = _mysql_checksum_expr(column)
    db = _database()

    def used(text: Optional[str]) -> object:
        return _run(db, f"SELECT {expression} FROM (SELECT ? AS `c`)", (text,)).fetchone()[0]

    for text in as_printed:
        if applied == "numeric(12,2)":
            assert used(text) == float(text), text
        else:
            printed = text + "/32" if applied in ("inet", "cidr") and "/" not in text else text
            assert used(text) == printed, text
    for text in [*asked, None]:
        assert used(text) is None, text


def test_the_length_of_a_text_is_tested_before_its_characters() -> None:
    """MySQL 8.0 gives up on a pattern over megabytes of text."""
    raw = "CAST(`c` AS CHAR)"
    assert _mysql_checksum_expr(_kinds(c="date").columns[1]) == (
        f"CASE WHEN LENGTH({raw}) <= 1000 AND {raw} REGEXP '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
        f"AND RIGHT({raw}, 1) REGEXP '[0-9]' THEN {raw} END"
    )


# ---------------------------------------------------------------------------
# The row sample
# ---------------------------------------------------------------------------


def test_the_row_sample_asks_for_the_same_texts() -> None:
    table = _table()
    source, target = _Source(table, _ROWS), _Target()
    tokens = v._source_pk_tokens_for(
        MySQLSourceDialect(), source, table, "id", 5, target_connection=target
    )
    assert tokens == {
        str(i): str(_token((i, n, _READ.get(d, d)))) for i, n, d in _ROWS[:5]  # type: ignore[arg-type]
    }
    assert [texts for _digests, texts in target.questions] == [["Jan 2, 2024"], ["2024-01-02\n"]]


def test_a_sampled_row_that_only_spells_its_date_otherwise_is_no_finding(monkeypatch) -> None:  # noqa: ANN001
    table = _table()
    stored = {str(i): str(_token((i, n, _READ.get(d, d)))) for i, n, d in _ROWS}  # type: ignore[arg-type]
    monkeypatch.setattr(v, "_target_pk_tokens", lambda *_a, **_k: stored)
    sample = v._diff_pks(_Source(table, _ROWS), _Target(), table, 9, MySQLSourceDialect())
    assert sample is not None and sample.findings == []


def test_validation_asks_the_connection_of_the_target(monkeypatch) -> None:  # noqa: ANN001
    """The callback of a table is bound to both connections of its validation."""
    from dsql_migrator.core.models import (
        SourceConnectionConfig,
        TargetConnectionConfig,
        ValidationMode,
    )
    from tests.test_validator import _FakeSourceConnection, _FakeTargetConnection, _validator

    source = _FakeSourceConnection(counts={"app`.`t": 1, "app.t": 1})
    target = _FakeTargetConnection(counts={"app.t": 1})
    seen: "list[tuple]" = []

    def unread_rows(source_connection: Any, target_connection: Any, table: TableDef, beat: Any) -> Any:
        target_connection.cursor().execute("SELECT 'asked'")
        beat()
        seen.append((source_connection, table.name))
        return "unread"

    monkeypatch.setattr(v, "_unread_rows", unread_rows)
    monkeypatch.setattr(
        v, "_source_checksum_for", lambda *_a, **kwargs: seen.append(kwargs["unread"]) or "7"
    )
    _validator(source, target).validate(
        SourceConnectionConfig(host="db.example.com", database="app", source_type=SourceType.MYSQL),
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"),
        [_table()], ValidationMode.CHECKSUM,
    )
    assert seen == [(source, "app.t"), "unread"]
    assert "SELECT 'asked'" in target.executed
