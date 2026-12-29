# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CHECKSUM of every pair of a source type and an applied target type.

A pair is compared by one text that is equal on both ends exactly when the stored value is
right, or the column is left out and named. No pair may give a statement that the server
refuses: one such column left the whole table without a checksum.

The statements themselves were run on MySQL 5.7, 8.0 and 8.4 and on PostgreSQL 13 and 16;
here their shape is pinned, and the patterns that read a MySQL text are run on its spellings.
"""

from __future__ import annotations

import re
from typing import Optional

import pytest
from sqlalchemy import text

from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.validation_sql import (
    _checksum_kind,
    _checksum_omits_column,
    _mysql_checksum_expr,
    _PG_DATED_CLOCK_PATTERN,
    _PG_DECIMAL_PATTERN,
    _pg_checksum_expr,
    _TYPE_FAMILIES,
    build_pg_pk_token_sql,
    checksum_target_types,
    text_read_as,
)

_APPLIED = {
    name: family for name, family in _TYPE_FAMILIES.items()
    if family not in ("money", "bit", "varbit", "hstore", "vector")  # not on Aurora DSQL
    and name not in ("tinyint", "mediumint", "year", "enum", "set", "binary", "varbinary",
                     "tinytext", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob",
                     "longblob", "datetime", "citext")
} | {"numeric(12,2)": "numeric", "numeric(38,18)": "numeric", "interval": "interval",
     "app.label": None}
_MYSQL_SOURCES = (
    "tinyint(1)", "tinyint", "smallint", "mediumint", "int", "int(5) unsigned zerofill", "bigint",
    "bigint unsigned", "year", "decimal(10,2)", "decimal(20,0)", "float", "float(10,2)", "double",
    "bit(1)", "bit(8)", "bit(64)", "date", "datetime", "datetime(6)", "timestamp", "timestamp(3)",
    "time", "time(6)", "char(36)", "varchar(60)", "tinytext", "text", "mediumtext", "longtext",
    "enum('a','b c')", "set('a','b')", "binary(16)", "varbinary(16)", "tinyblob", "blob",
    "mediumblob", "longblob", "json", "geometry", "point", "linestring", "polygon", "multipoint",
    "multilinestring", "multipolygon", "geometrycollection", "geomcollection",
)
_PG_SOURCES = (
    "smallint", "integer", "bigint", "numeric", "numeric(12,2)", "money", "real",
    "double precision", "boolean", "bit(1)", "bit(8)", "bit(70)", "bit varying(8)", "date",
    "time without time zone", "time(3) with time zone", "timestamp without time zone",
    "timestamp(3) with time zone", "interval", "interval day to second(3)", "character(10)",
    "character varying(60)", "text", "citext", "ext.citext", "uuid", "json", "jsonb", "bytea",
    "inet", "cidr", "macaddr", "macaddr8", "oid", "xml", "tsvector", "point", "polygon",
    "int4range", "integer[]", "numeric(10,2)[]", "ext.hstore", "vector(3)", '"ext".halfvec(3)',
)
_USER_TYPES = {
    "enum": ColumnDef(name="c", mysql_type="app.mood", type_kind="enum"),
    "domain over integer": ColumnDef(
        name="c", mysql_type="app.d", type_kind="domain", base_type="integer"),
    "domain over text": ColumnDef(
        name="c", mysql_type="app.d", type_kind="domain", base_type="text"),
    "composite": ColumnDef(name="c", mysql_type="app.pair", type_kind="composite"),
}


def _column(source: str, applied: Optional[str]) -> ColumnDef:
    column = _USER_TYPES.get(source) or ColumnDef(name="c", mysql_type=source)
    return column.model_copy(update={"target_type": applied})


# What the server has for a bare column: the families each function or operator takes.
_TAKES = {
    r'encode\("c",': {"bytea"},
    r'to_char\("c"[, ]': {"date", "time", "timestamp", "timestamptz", "interval"},
    r'isfinite\("c"\)': {"date", "timestamp", "timestamptz", "interval"},
    r'round\("c",': {"integer", "numeric"},
    r'"c" AT TIME ZONE': {"date", "time", "timetz", "timestamp", "timestamptz"},
    r'\("c"\)::numeric': {"integer", "numeric", "float", "money", "character"},
    r'\("c"\)::bigint': {"integer", "numeric", "float", "bit"},
    r'trunc\("c"\)': {"integer", "numeric", "float"},
    r'abs\("c"\)': {"integer", "numeric", "float"},
    r'\("c"\)::real': {"integer", "numeric", "float"},
    r'\("c"\)::inet': {"inet", "cidr", "character"},
    r'\("c"\)::interval': {"interval", "character"},
    r'CAST\("c" AS timestamp\)': {"date", "timestamp", "timestamptz", "character"},
    r'CAST\("c" AS timestamptz\)': {"date", "timestamp", "timestamptz", "character"},
    r'CAST\("c" AS time\)': {"time", "timetz", "timestamp", "timestamptz", "character"},
}


def _assert_the_server_has_it(statement: str, family: Optional[str], where: str) -> None:
    for pattern, families in _TAKES.items():
        if re.search(pattern, statement):
            assert family in families, f"{where}: {statement}"


@pytest.mark.parametrize("applied", [None, *sorted(_APPLIED)])
@pytest.mark.parametrize("source", _MYSQL_SOURCES)
def test_every_mysql_pair_is_compared_on_both_ends_or_left_out(
    source: str, applied: Optional[str]
) -> None:
    column = _column(source, applied)
    for key in (False, True):
        on_source = _mysql_checksum_expr(column, key=key)
        on_target = _pg_checksum_expr(column, False)
        assert (on_source is None) == (on_target is None)
        assert _checksum_omits_column(column, False) == (on_source is None)
        if on_source is None:
            continue
        # A ':' of the expression is no bind parameter of SQLAlchemy's text().
        assert not text(on_source).compile().params
        assert "REGEXP_" not in on_source  # MySQL 5.7 has neither function
        if applied is not None:
            _assert_the_server_has_it(
                on_target.as_string(None), _APPLIED[applied], f"{source} on {applied}")


@pytest.mark.parametrize("applied", [None, *sorted(_APPLIED)])
@pytest.mark.parametrize("source", [*_PG_SOURCES, *_USER_TYPES])
def test_every_postgres_pair_is_compared_on_both_ends_or_left_out(
    source: str, applied: Optional[str]
) -> None:
    from dsql_migrator.core.validation_sql import _source_family

    column = _column(source, applied)
    rendered = _pg_checksum_expr(column, True)
    assert _checksum_omits_column(column, True) == (rendered is None)
    if rendered is None or applied is None:
        return
    statement = rendered.as_string(None)
    family = "enum" if source == "enum" else _source_family(column, True)
    _assert_the_server_has_it(statement, family, f"{source} (source) on {applied}")
    _assert_the_server_has_it(statement, _APPLIED[applied], f"{source} on {applied} (target)")
    if source == "enum":  # it has a cast to text only
        for target in re.findall(r'CAST\("c" AS ([a-z ]+)\)|\("c"\)::([a-z]+)', statement):
            assert "".join(target) == "text", statement


@pytest.mark.parametrize(
    ("source", "applied"),
    [
        ("geometry", "integer"), ("geometry", "jsonb"), ("time", "timetz"),
        ("datetime", "timetz"), ("timestamp", "timetz"), ("binary(16)", "uuid"),
        ("varbinary(16)", "uuid"), ("json", "integer"), ("json", "bytea"), ("float", "text"),
        ("double", "varchar"), ("bigint", "timestamptz"), ("varchar(60)", "json"),
        ("varchar(60)", "jsonb"), ("text", "real"), ("text", "double precision"),
        ("text", "timetz"), ("text", "interval"), ("text", "macaddr8"), ("text", "app.label"),
        ("enum('a','b')", "jsonb"), ("set('a','b')", "interval"),
    ],
)
def test_a_mysql_pair_without_one_text_for_both_ends_is_left_out(source, applied) -> None:  # noqa: ANN001
    assert _checksum_omits_column(_column(source, applied), False) is True


@pytest.mark.parametrize(
    ("source", "applied"),
    [
        ("uuid", "bytea"), ("bigint", "timestamptz"), ("hstore", "json"), ("json", "json"),
        ("money", "double precision"), ("timestamp with time zone", "timetz"),
        ("xml", "bytea"), ("point", "bytea"), ("macaddr", "macaddr8"), ("composite", "jsonb"),
        ("enum", "json"),
    ],
)
def test_a_postgres_pair_without_one_text_for_both_ends_is_left_out(source, applied) -> None:  # noqa: ANN001
    assert _checksum_omits_column(_column(source, applied), True) is True


# ---------------------------------------------------------------------------
# PostgreSQL source: one expression for both ends
# ---------------------------------------------------------------------------


def _pg(source: str, applied: str) -> Optional[str]:
    rendered = _pg_checksum_expr(_column(source, applied), True)
    return rendered and rendered.as_string(None)


def _with_era(value: str, clock: str) -> str:
    return (
        f"CASE WHEN isfinite({value}) THEN to_char({clock}, 'YYYY-MM-DD HH24:MI:SS.US BC') "
        f"ELSE {value}::text END"
    )


def test_a_time_of_day_that_a_date_dropped_shows() -> None:
    wall, instant = 'CAST("c" AS timestamp)', 'CAST("c" AS timestamptz)'
    assert _pg("timestamp without time zone", "date") == _with_era(wall, wall)
    assert _pg("timestamp with time zone", "date") == _with_era(
        instant, f"{instant} AT TIME ZONE 'UTC'")


@pytest.mark.parametrize("source", [
    "timestamp without time zone", "timestamp with time zone", "time with time zone"])
def test_a_time_target_is_compared_as_a_time_and_an_infinite_source_is_not_null(source) -> None:  # noqa: ANN001
    assert _pg(source, "time") == (
        "COALESCE(to_char(CAST(\"c\" AS time), 'HH24:MI:SS.US'), \"c\"::text)"
    )


@pytest.mark.parametrize(
    ("applied", "expected"),
    [
        ("integer", 'CAST(CAST("c" AS text) AS integer)::text'),
        ("boolean", 'CAST(CAST("c" AS text) AS boolean)::text'),
        ("date", _with_era(*['CAST(CAST("c" AS text) AS timestamp)'] * 2)),
        ("numeric(12,2)", 'round((CAST("c" AS text))::numeric, 6)::text'),
        ("jsonb", '(CAST(CAST("c" AS text) AS jsonb))::text'),
        ("text", '"c"::text'),
        ("varchar(20)", '"c"::text'),
    ],
)
def test_a_postgres_enum_is_read_as_the_applied_type(applied: str, expected: str) -> None:
    """'007' stored as 7 and '0' stored as false were differences."""
    assert _pg("enum", applied) == expected
    assert (text_read_as(_column("enum", applied)) is not None) == (
        applied in ("integer", "boolean", "date"))


@pytest.mark.parametrize(
    ("applied", "read_as"),
    [
        ("timestamp without time zone", "timestamp"), ("timestamp(3) with time zone", "timestamptz"),
        ("time without time zone", "time"), ("time(3) with time zone", "timetz"),
        ("bool", "boolean"), ("int8", "int8"), ("bigserial", "bigint"), ("serial", "int"),
        ("smallserial", "smallint"), ("float8", "float8"), ("interval hour to second", "interval"),
        ("numeric(12,2)", None), ("uuid", None), ("jsonb", None), ("text", None), ("app.d", None),
    ],
)
def test_a_postgres_text_is_read_as_the_applied_type_however_it_is_spelled(
    applied: str, read_as: Optional[str]
) -> None:
    """The live catalog spells a type in full; isfinite() and to_char() take no text."""
    assert text_read_as(_column("text", applied)) == read_as
    assert text_read_as(_column("integer", applied)) is None


def test_a_postgres_hstore_on_jsonb_is_compared_as_jsonb() -> None:
    assert _pg("hstore", "jsonb") == _pg("ext.hstore", "jsonb") == 'to_jsonb("c")::text'
    assert _pg("hstore", "text") == '"c"::text'


def test_a_float_key_on_a_numeric_is_read_as_the_token_renders_it() -> None:
    table = TableDef(
        name="app.t", columns=[_column("double precision", "numeric(12,2)")], primary_key=["c"])
    statement = build_pg_pk_token_sql(table, "c", 5, True).as_string(None)
    assert statement.startswith('SELECT CASE ("c")::text WHEN ')
    table = TableDef(name="app.t", columns=[_column("real", "bigint")], primary_key=["c"])
    statement = build_pg_pk_token_sql(table, "c", 5, True).as_string(None)
    assert statement.startswith('SELECT CASE WHEN ("c")::text IN ')
    # 0.10000000149011612 on the source is the key that the real prints as 0.1.
    table = TableDef(name="app.t", columns=[_column("double precision", "real")], primary_key=["c"])
    statement = build_pg_pk_token_sql(table, "c", 5, True).as_string(None)
    assert statement.startswith('SELECT CASE WHEN "c" = CASE WHEN abs("c") ')


def test_the_days_of_an_interval_that_a_time_does_not_hold_show() -> None:
    """to_char(.., 'HH24:MI:SS') printed '1 day 02:00:00' as 02:00:00. A time prints the same
    text as an interval of its length."""
    assert _pg("interval", "time") == _pg("time without time zone", "interval") == '"c"::text'


def _postgres_pattern(pattern: str) -> "re.Pattern[str]":
    return re.compile(pattern.replace("[:space:]", r"\s"))


def test_a_text_that_holds_a_date_is_told_from_a_time_of_day() -> None:
    """Every spelling that PostgreSQL 13 and 16 read as a time."""
    dated = _postgres_pattern(_PG_DATED_CLOCK_PATTERN)
    for value in ("2024-01-02 10:11:12", "2024/1/2 10:11", "2024.01.02 10:11", "2-Jan-2024 10:11",
                  "J2451187 04:05:06", " 2024-01-02  04:05 PM", "2024-01-02\t10:11:12+09"):
        assert dated.search(value), value
    for value in ("10:11:12", " 10:11 ", "101112", "10:11:12.5 +09:00", "10:11 PM", "allballs",
                  "10:11:12 -05:30", "10:11:12 Etc/GMT-5", "\n10:11\n", "10:11:12.123457+00"):
        assert not dated.search(value), value


def test_only_a_decimal_number_of_a_text_is_read_as_a_numeric() -> None:
    """A real reads the others too, and a numeric of PostgreSQL 13 refuses them, which would
    fail the statement."""
    decimal = _postgres_pattern(_PG_DECIMAL_PATTERN)
    for value in ("7", "-7.50", "+.5", "5.", " 1e30\n", "1.2345679e+09"):
        assert decimal.search(value), value
    for value in ("nan", "NaN", "inf", "-Infinity", "0x1F", "1_000", "", ".", "1e"):
        assert not decimal.search(value), value


# ---------------------------------------------------------------------------
# MySQL source
# ---------------------------------------------------------------------------

_RAW = "CAST(`c` AS CHAR)"


def _mysql(source: str, applied: str) -> "tuple[Optional[str], Optional[str]]":
    applied = checksum_target_types(f'CREATE TABLE "t" ("c" {applied})')["c"]
    column = _column(source, applied)
    target = _pg_checksum_expr(column, False)
    return _mysql_checksum_expr(column), target and target.as_string(None)


def test_a_mysql_time_of_day_that_a_date_dropped_shows() -> None:
    source, target = _mysql("datetime(6)", "date")
    assert target == '"c"::text'
    assert source.startswith("TRIM(TRAILING ' 00:00:00.000000' FROM DATE_FORMAT(CASE WHEN (YEAR(")
    assert source.endswith(", '%Y-%m-%d %H:%i:%s.%f'))")


_TARGET_OF_TEXT = {
    "integer": '"c"::text',
    "bigint": '"c"::text',
    "date": '"c"::text',
    "time": '"c"::text',
    "timestamp": '"c"::text',
    "timestamptz": "(\"c\" AT TIME ZONE 'UTC')::text",
    "inet": '"c"::text',
    "cidr": '"c"::text',
    "macaddr": "replace(\"c\"::text, ':', '')",
    "bytea": "encode(\"c\", 'hex')",
    "boolean": '"c"::text',
    "numeric": 'round("c", 6)::text',
}


@pytest.mark.parametrize("source", ["varchar(60)", "longtext", "enum('7','007')", "set('7','8')"])
@pytest.mark.parametrize("applied", sorted(_TARGET_OF_TEXT))
def test_a_mysql_text_is_read_by_its_characters_and_never_becomes_null(
    source: str, applied: str
) -> None:
    """An ENUM and a SET too: as a number they are a position and a bit mask."""
    on_source, on_target = _mysql(source, applied)
    assert on_target == _TARGET_OF_TEXT[applied]
    if applied == "boolean":
        assert on_source.endswith(f"ELSE {_RAW} END")
        return
    assert "`c`" not in on_source.replace(_RAW, "")
    if applied == "macaddr":
        return
    assert on_source.endswith(f"ELSE {_RAW} END")
    # What MySQL cannot read stays the text itself.
    if applied not in ("bytea", "numeric"):
        assert f", {_RAW}) ELSE {_RAW} END" in on_source
    # MySQL 8.0 gives up on a pattern over megabytes of text: the length is checked first.
    if applied != "bytea":
        assert on_source.startswith(f"CASE WHEN LENGTH({_RAW}) <= 1000 AND ")


def _pattern(applied: str) -> "re.Pattern[str]":
    """The pattern that decides whether a text is rewritten: the last one of the expression,
    or, for an address, the first."""
    source, _target = _mysql("varchar(60)", applied)
    # Each one is anchored at its start; the date's own YYYYMMDD test comes before it.
    patterns = [p for p in re.findall(r"REGEXP '([^']*)'", source)]
    return re.compile(patterns[0] if applied in ("inet", "cidr") else max(patterns, key=len))


@pytest.mark.parametrize(
    ("applied", "read", "kept"),
    [
        ("integer", ["7", "007", "+7", "-7", "-0", " 7", "7 ", "\t7", "7\n"],
         ["", "7.0", "1e3", "0x1F", "1_000", "- 7", "7 7", "abc"]),
        ("numeric(12,2)", ["1.50", ".5", "1.", "1e3", "-1.5E-3", " +7 ", "007"],
         ["NaN", "Infinity", "", ".", "1,000", "1e", "1.2.3", "0x1F"]),
        ("date", ["2024-01-02", "2024-1-2", "2024-01-02 03:04", "2024-01-02T03:04:05.120+09:00"],
         ["infinity", "JAN 2, 2024", "01-02-2024", "0044-03-15 BC", "2024-01-02 3 PM", "EPOCH"]),
        ("timestamp",
         ["2024-01-02", "2024-01-02 3:04", "2024-01-02T03:04:05Z", "2024-01-02 03:04:05.1234567",
          "2024-01-02 03:04:05 +0900", "2024-01-02 03:04:05-03:30", "2024-01-02 03:04:05+09"],
         ["-infinity", "2024-01-02 03:04:05 AMERICA-NEW_YORK", "2024-01-02+09", "2024-01-02 03",
          "0044-03-15 00:00:00 BC", "2024-01-02 03:04:05+9", "12024-01-02 03:04:05"]),
        ("time", ["12:30", "1:02:03", "24:00:00", "12:30:45.5", "123045", "12:30Z", "12:30+09"],
         ["12:30 PM", "2024-01-02 03:04:05", "ALLBALLS", "12", "12:3"]),
        ("inet", ["1.2.3.4", "1.2.3.4/32", "2001:DB8::/32", "::1"], ["", "/8", "1.2.3.4/", "a/b/c"]),
    ],
)
def test_the_usual_spellings_of_a_mysql_text_are_read_and_others_are_kept(
    applied: str, read: "list[str]", kept: "list[str]"
) -> None:
    pattern = _pattern(applied)
    for value in read:
        assert pattern.search(value), value
    for value in kept:
        assert not pattern.search(value), value


def test_a_mysql_text_with_an_offset_is_compared_as_the_instant() -> None:
    with_offset, _ = _mysql("varchar(60)", "timestamptz")
    without, _ = _mysql("varchar(60)", "timestamp")
    assert "HOUR_MINUTE" in with_offset
    # timestamp ignores the offset, as PostgreSQL does.
    assert "HOUR_MINUTE" not in without


def test_the_offset_of_a_mysql_time_text_is_cut_off_before_it_is_read() -> None:
    """MySQL reads '10:11:12 -05' as days and hours: 05:00:00."""
    source, _ = _mysql("varchar(60)", "time")
    clock = f"UPPER(TRIM({_RAW}))"
    for end in "+-Z ":
        clock = f"SUBSTRING_INDEX({clock}, '{end}', 1)"
    assert f"CAST({clock} AS TIME(6))" in source
    assert f"CAST(UPPER(TRIM({_RAW})) AS TIME" not in source


@pytest.mark.parametrize("applied", ["timestamp", "timestamptz", "time"])
def test_a_longer_fraction_of_a_mysql_text_is_rounded_as_the_target_rounds_it(applied) -> None:  # noqa: ANN001
    """PostgreSQL reads '.2735765' as .273576, a double rounded half to even. A MySQL cast gives
    .273577, and cuts a TIME's fraction after its 7th digit."""
    source, _ = _mysql("varchar(60)", applied)
    as_type = "TIME" if applied == "time" else "DATETIME"
    assert re.search(
        rf"IF\(LENGTH\(SUBSTRING\(.*\)\) > 6, CAST\(.* AS {as_type}\) \+ "
        r"INTERVAL ROUND\(CONCAT\('0\.', .*\) \* 1e6\) MICROSECOND, "
        rf"CAST\(.* AS {as_type}\(6\)\)\)", source)


def test_a_mysql_text_key_on_a_time_is_read_as_text() -> None:
    """24:00:00 is no Python time."""
    table = TableDef(name="app.t", columns=[_column("varchar(20)", "time")], primary_key=["c"])
    statement = build_pg_pk_token_sql(table, "c", 5, False).as_string(None)
    assert statement.startswith('SELECT "c"::text AS pk')


def test_a_source_type_without_a_rule_is_rendered_by_the_applied_type_alone() -> None:
    assert _checksum_kind(_column("newtype", "text"), False) == "plain"
    assert _checksum_kind(_column("newtype", "bytea"), False) == "binary"
    assert _checksum_kind(_column("tsvector", "text"), True) == "plain"
    assert _checksum_kind(_column("app.money", "app.money"), True) == "plain"
