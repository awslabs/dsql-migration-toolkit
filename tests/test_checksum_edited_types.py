# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""CHECKSUM of a column whose target type was edited in Schema Conversion.

The checksum compares TEXT, so a target type that prints the same value differently from the
source needs one text for both ends. Without it a correctly loaded table was a MISMATCH no
reload could fix (jsonb, uuid, boolean), or a real difference was rounded away and the table
was a MATCH (numeric).

The tables below also pin the SQL of every column left at its default type: only a MySQL YEAR
and a PostgreSQL timestamp are rendered differently from before (the zero year, a BC year and
an infinite timestamp).
"""

from __future__ import annotations

import re
import sqlite3
import struct
from pathlib import Path
from typing import Optional

import pytest

from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import (
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    TableDef,
    TargetConnectionConfig,
    ValidationMode,
)
from dsql_migrator.core.validation_sql import (
    _checksum_omits_column,
    _mysql_checksum_expr,
    _pg_checksum_expr,
    build_pg_pk_token_sql,
    checksum_target_types,
    has_numeric_checksum_column,
    stale_numeric_render_scales,
)


def _rendered(column: ColumnDef, postgres: bool) -> "tuple[Optional[str], Optional[str]]":
    """``(source, target)`` text of ``column``'s render expression."""
    target = _pg_checksum_expr(column, postgres)
    target_sql = None if target is None else target.as_string(None)
    return (target_sql if postgres else _mysql_checksum_expr(column)), target_sql


def _edited(source_type: str, target_type: str, postgres: bool, **extra):  # noqa: ANN003, ANN202
    """The render of ``c source_type`` whose applied DDL declares ``c target_type``."""
    applied = checksum_target_types(f'CREATE TABLE "app"."t" ("c" {target_type})')["c"]
    column = ColumnDef(name="c", mysql_type=source_type, target_type=applied, **extra)
    return _rendered(column, postgres)


# ---------------------------------------------------------------------------
# A table without edited types renders what it rendered before
# ---------------------------------------------------------------------------

_CHAR = "CAST(`c` AS CHAR)"
_TEXT = '"c"::text'
_ZERO = "(YEAR(`c`) = 0 OR MONTH(`c`) = 0 OR DAYOFMONTH(`c`) = 0)"
_IMPOSSIBLE = "WHEN DAYOFMONTH(`c`) > DAYOFMONTH(LAST_DAY(`c`)) THEN"
_HEX = ("LOWER(HEX(`c`))", "encode(\"c\", 'hex')")
_WKB = ("LOWER(HEX(ST_AsBinary(`c`)))", "encode(\"c\", 'hex')")
_DATETIME = (
    f"DATE_FORMAT(CASE WHEN {_ZERO} THEN NULL {_IMPOSSIBLE} TIMESTAMP'1970-01-01 00:00:00' "
    "ELSE `c` END, '%Y-%m-%d %H:%i:%s.%f')",
    "to_char(\"c\", 'YYYY-MM-DD HH24:MI:SS.US')",
)
_TIMESTAMP = (
    f"DATE_FORMAT(CASE WHEN {_ZERO} THEN TIMESTAMP'1970-01-01 00:00:00' "
    "ELSE `c` END, '%Y-%m-%d %H:%i:%s.%f')",
    "to_char(\"c\" AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')",
)
_TIME = ("TIME_FORMAT(`c`, '%H:%i:%s.%f')", "to_char(\"c\", 'HH24:MI:SS.US')")

_MYSQL_BEFORE: "dict[str, tuple[Optional[str], Optional[str]]]" = {
    "tinyint(1)": (
        "CASE WHEN `c` IS NULL THEN NULL WHEN `c` = 0 THEN 'false' ELSE 'true' END", _TEXT
    ),
    **dict.fromkeys(
        ["tinyint(4)", "tinyint unsigned", "smallint", "mediumint", "int", "int(11)",
         "int unsigned", "bigint", "bigint(20)", "year", "year(4)", "char(36)", "varchar(255)",
         "tinytext", "text", "mediumtext", "longtext", "enum('a','b')", "set('a','b')"],
        (_CHAR, _TEXT),
    ),
    "int(5) unsigned zerofill": ("CAST(`c` + 0 AS CHAR)", _TEXT),
    **dict.fromkeys(
        ["bigint unsigned", "bigint(20) unsigned", "decimal(10,0)"],
        ("CAST(`c` AS DECIMAL(65, 0))", 'round("c", 0)::text'),
    ),
    **dict.fromkeys(
        ["decimal(10,2)", "decimal(10,2) unsigned"],
        ("CAST(`c` AS DECIMAL(65, 2))", 'round("c", 2)::text'),
    ),
    "decimal(65,30)": ("CAST(`c` AS DECIMAL(65, 30))", 'round("c", 30)::text'),
    **dict.fromkeys(
        ["float", "float(10,2)", "double", "double(10,2)", "double unsigned", "json"],
        (None, None),
    ),
    **dict.fromkeys(["bit(1)", "bit(8)", "bit(64)"], ("CAST(`c` AS UNSIGNED)", _TEXT)),
    "date": (
        f"CAST(CASE WHEN {_ZERO} THEN NULL {_IMPOSSIBLE} DATE'1970-01-01' "
        "ELSE `c` END AS CHAR)",
        _TEXT,
    ),
    "datetime": _DATETIME,
    "datetime(6)": _DATETIME,
    "timestamp": _TIMESTAMP,
    "timestamp(3)": _TIMESTAMP,
    "time": _TIME,
    "time(6)": _TIME,
    **dict.fromkeys(
        ["binary(16)", "varbinary(32)", "tinyblob", "blob", "mediumblob", "longblob"], _HEX
    ),
    **dict.fromkeys(["point", "geometry", "polygon"], _WKB),
}
_MYSQL_CHANGED = {
    "year": ("CAST(`c` + 0 AS CHAR)", _TEXT),
    "year(4)": ("CAST(`c` + 0 AS CHAR)", _TEXT),
}

# A PostgreSQL source: one expression renders both ends.
_PG_WALL = "to_char(\"c\", 'YYYY-MM-DD HH24:MI:SS.US')"
_PG_INSTANT = "to_char(\"c\" AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"
_PG_BEFORE: "dict[str, Optional[str]]" = {
    **dict.fromkeys(
        ["smallint", "integer", "bigint", "boolean", "character(36)", "character varying(255)",
         "character varying", "text", "bpchar", "citext", "uuid", "jsonb", "bit(1)",
         "bit varying(8)", "date", "interval", "interval day to second(3)", "cidr", "macaddr",
         "macaddr8", "xml", "tsvector", "point", "polygon"],
        _TEXT,
    ),
    "numeric": 'round(("c")::numeric, 6)::text',
    "numeric(12,2)": 'round(("c")::numeric, 2)::text',
    "numeric(5)": 'round(("c")::numeric, 0)::text',
    "numeric(100,10)": 'round(("c")::numeric, 10)::text',
    "money": 'round(("c")::numeric, 6)::text',
    "real": 'to_jsonb("c")::text',
    "double precision": 'to_jsonb("c")::text',
    "json": None,
    "bytea": "encode(\"c\", 'hex')",
    "timestamp without time zone": _PG_WALL,
    "timestamp(3) without time zone": _PG_WALL,
    "timestamp with time zone": _PG_INSTANT,
    "timestamp(3) with time zone": _PG_INSTANT,
    "time without time zone": "to_char(\"c\", 'HH24:MI:SS.US')",
    "time(3) without time zone": "to_char(\"c\", 'HH24:MI:SS.US')",
    "time with time zone": "(\"c\" AT TIME ZONE 'UTC')::text",
    "time(3) with time zone": "(\"c\" AT TIME ZONE 'UTC')::text",
    "inet": '("c")::inet::text',
    **dict.fromkeys(["text[]", "integer[]", "numeric[]"], 'to_jsonb("c")::text'),
}


def _unedited(source_type: str, engine: SourceType) -> "tuple[Optional[str], Optional[str]]":
    """The render of a column at the type Schema Conversion itself gives it."""
    table = TableDef(
        name="app.t",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="c", mysql_type=source_type),
        ],
        primary_key=["id"],
    )
    ddl = SchemaConverter(source_type=engine).convert_table(table).target_ddl
    column = table.columns[1].model_copy(
        update={"target_type": checksum_target_types(ddl)["c"]}
    )
    return _rendered(column, engine is SourceType.POSTGRES)


@pytest.mark.parametrize("source_type", sorted(_MYSQL_BEFORE))
def test_an_unedited_mysql_column_is_rendered_as_before(source_type: str) -> None:
    expected = _MYSQL_CHANGED.get(source_type, _MYSQL_BEFORE[source_type])
    assert _unedited(source_type, SourceType.MYSQL) == expected


@pytest.mark.parametrize("source_type", sorted(_PG_BEFORE))
def test_an_unedited_postgres_column_is_rendered_as_before(source_type: str) -> None:
    expected = _PG_BEFORE[source_type]
    if source_type.startswith("timestamp"):  # the era and the infinities are new
        with_era = expected.replace(".US'", ".US BC'")
        expected = f'CASE WHEN isfinite("c") THEN {with_era} ELSE "c"::text END'
    assert _unedited(source_type, SourceType.POSTGRES) == (expected, expected)


# ---------------------------------------------------------------------------
# numeric: digits the target stores are compared, or the column is named as left out
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_type", "target_type", "scale"),
    [
        ("numeric", "numeric(38,18)", 18),    # what the conversion note advises
        ("numeric", "numeric(10,2)", 6),      # a narrower target still shows its rounding
        ("numeric", "numeric", 6),
        ("numeric(12,2)", "numeric(12,2)", 2),
        ("numeric(12,2)", "numeric(14,4)", 4),
        ("numeric(12,2)", "numeric", 6),      # stored as numeric(18,6): 1.234567 is no 1.23
        ("numeric(12,2)", "integer", 2),      # 1.00 is 1, and 1.50 is not 2
        ("numeric(12,2)", "numeric(12,0)", 2),
        ("money", "bigint", 6),
        ("money", "numeric(19,2)", 6),
        ("integer", "numeric(20,0)", 6),
        ("character varying(50)", "numeric(10,2)", 6),  # its length is no scale
        ("text", "numeric(30,12)", 12),
    ],
)
def test_a_postgres_numeric_is_compared_at_the_applied_scale(
    source_type: str, target_type: str, scale: int
) -> None:
    expected = f'round(("c")::numeric, {scale})::text'
    assert _edited(source_type, target_type, True) == (expected, expected)


def test_a_domains_declared_scale_is_its_base_types() -> None:
    expected = 'round(("c")::numeric, 8)::text'
    assert _edited("app.rate", "numeric(20,4)", True, base_type="numeric(20,8)") == (
        expected, expected)


_NUMBER = (
    "CASE (\"c\")::text WHEN 'true' THEN '1' WHEN 'false' THEN '0' WHEN 'NaN' THEN 'NaN' "
    "WHEN 'Infinity' THEN 'Infinity' WHEN '-Infinity' THEN '-Infinity' "
    "ELSE trim_scale(((\"c\")::text)::numeric)::text END"
)


@pytest.mark.parametrize(
    ("source_type", "target_type"),
    [
        ("double precision", "numeric(30,12)"),
        ("double precision", "numeric(15,2)"),
        ("double precision", "numeric"),
        ("real", "numeric(7,2)"),
        ("real", "numeric"),
    ],
)
def test_a_postgres_float_on_a_numeric_is_compared_by_its_own_digits(
    source_type: str, target_type: str
) -> None:
    """A float cast to numeric keeps 6 or 15 significant digits, so a wider numeric was left
    out and a narrower one was compared by fewer digits than it stores."""
    assert _edited(source_type, target_type, True) == (_NUMBER, _NUMBER)
    domain = _edited("app.ratio", target_type, True, base_type=source_type)
    assert domain == (_NUMBER, _NUMBER)


def _exact(value: str) -> str:
    return (
        f"CASE WHEN ({value})::text IN ('NaN', 'Infinity', '-Infinity') THEN ({value})::text "
        f"WHEN {value} = trunc({value}) AND {value} >= -9223372036854775808 "
        f"AND {value} < 9223372036854775808 THEN ({value})::bigint::text "
        f"ELSE trim_scale((({value})::text)::numeric)::text END"
    )


@pytest.mark.parametrize(
    ("source_type", "target_type"),
    [
        ("real", "integer"),
        ("real", "bigint"),
        ("double precision", "bigint"),
        ("integer", "real"),
        ("bigint", "double precision"),
        ("numeric(12,2)", "real"),
        ("numeric", "double precision"),
    ],
)
def test_a_whole_postgres_float_is_compared_as_the_integer_it_holds(
    source_type: str, target_type: str
) -> None:
    """A real that holds 1234567936 prints 1.2345679e+09, and a double precision that holds
    1234567890123456768 prints 1.2345678901234568e+18: by that text a right integer was a
    difference, and 1234567900 in the real a match."""
    expected = _exact('"c"')
    assert _edited(source_type, target_type, True) == (expected, expected)
    domain = _edited("app.ratio", target_type, True, base_type=source_type)
    assert domain == (expected, expected)


@pytest.mark.parametrize("source_type", ["double precision", "float8"])
@pytest.mark.parametrize("target_type", ["real", "float4"])
def test_a_double_precision_that_a_real_holds_exactly_is_compared_as_that_real(
    source_type: str, target_type: str
) -> None:
    """0.10000000149011612, a single-precision 0.1 in a double precision column, is the value
    that the real stores and prints as 0.1: it was a difference in nearly every row of such a
    column. 0.123456789, of which the real keeps 0.12345679, still is one."""
    expected = (
        'CASE WHEN "c" = CASE WHEN abs("c") BETWEEN 1e-45 AND 3.4028234663852886e38 '
        f"""THEN ("c")::real END THEN {_exact('("c")::real')} ELSE {_exact('"c"')} END"""
    )
    assert _edited(source_type, target_type, True) == (expected, expected)
    domain = _edited("app.ratio", target_type, True, base_type=source_type)
    assert domain == (expected, expected)


def test_a_double_precision_is_cast_to_a_real_only_within_the_range_of_one() -> None:
    """The server refuses the cast of 1e300 or 1e-300, which fails the statement."""
    rendered, _ = _edited("double precision", "real", True)
    low, high = (float(n) for n in re.search(r"BETWEEN (\S+) AND (\S+) THEN", rendered).groups())
    smallest = struct.unpack("<f", bytes.fromhex("01000000"))[0]
    largest = struct.unpack("<f", bytes.fromhex("ffff7f7f"))[0]
    assert low <= smallest and high == largest
    assert struct.unpack("<f", struct.pack("<f", low))[0] == smallest  # it does not become 0


def test_a_real_on_a_double_precision_is_compared_as_the_exact_value() -> None:
    """The target stores 0.10000000149011612 for 0.1."""
    expected = 'to_jsonb(CAST("c" AS double precision))::text'
    assert _edited("real", "double precision", True) == (expected, expected)


@pytest.mark.parametrize("target_type", ["text", "character varying(30)", "character(30)"])
@pytest.mark.parametrize("source_type", ["real", "double precision"])
def test_a_postgres_float_in_a_text_column_is_compared_with_no_negative_zero(
    source_type: str, target_type: str
) -> None:
    """Both write paths store 0 for -0. The key of the row-diff sample is spelled the same."""
    expected = """CASE ("c")::text WHEN '-0' THEN '0' ELSE ("c")::text END"""
    assert _edited(source_type, target_type, True) == (expected, expected)
    table = TableDef(
        name="app.t", primary_key=["c"],
        columns=[ColumnDef(name="c", mysql_type=source_type, target_type=target_type)],
    )
    assert expected in build_pg_pk_token_sql(table, "c", 10, True).as_string(None)


@pytest.mark.parametrize("source_type", ["float", "float(7,2)", "double", "double unsigned"])
def test_a_mysql_float_on_a_numeric_is_left_out_and_named(source_type: str) -> None:
    """It was compared at scale 0: 19.10 and 19.40 were a match."""
    column = ColumnDef(name="c", mysql_type=source_type, target_type="numeric(10,2)")
    assert _rendered(column, False) == (None, None)
    assert _checksum_omits_column(column, False) is True


@pytest.mark.parametrize(
    ("target_type", "scale"), [("numeric(10,2)", 6), ("numeric(38,18)", 18), ("numeric(60,40)", 30)]
)
def test_a_mysql_text_on_a_numeric_is_compared_at_the_applied_scale(
    target_type: str, scale: int
) -> None:
    source, target = _edited("varchar(50)", target_type, False)
    assert target == f'round("c", {scale})::text'
    # Any other text is NULL: Aurora DSQL is asked how it reads it.
    assert source.endswith(f" THEN CAST({_CHAR} AS DECIMAL(65, {scale})) END")


@pytest.mark.parametrize(
    ("source_type", "target_type", "scale"),
    [
        ("int", "numeric(10,2)", 2),          # was compared at 0: 7.40 was a match for 7
        ("int", "numeric", 6),
        ("bigint unsigned", "numeric(20,0)", 0),
        ("decimal(10,2)", "numeric(19,4)", 4),  # was 2: 1.0040 was a match for 1.00
        ("decimal(10,2)", "numeric(10,1)", 2),
        ("decimal(10,2)", "integer", 2),      # 1.00 is 1
        ("decimal(10,2)", "bigint", 2),
        ("decimal(65,30)", "numeric(80,40)", 30),
        ("bit(8)", "numeric(10,2)", 2),
        ("year", "numeric(6,1)", 1),
    ],
)
def test_a_mysql_number_is_compared_at_the_larger_scale(
    source_type: str, target_type: str, scale: int
) -> None:
    column = '("c")::numeric' if target_type in ("integer", "bigint") else '"c"'
    assert _edited(source_type, target_type, False) == (
        f"CAST(`c` AS DECIMAL(65, {scale}))", f"round({column}, {scale})::text"
    )


@pytest.mark.parametrize("source_type", ["float", "float unsigned", "double"])
def test_a_whole_mysql_float_is_compared_as_the_integer_it_holds(source_type: str) -> None:
    """MySQL prints a FLOAT of 16777216 as 16777200, and casts a DOUBLE of 1234567890123456768
    to the DECIMAL 1234567890123456800."""
    assert _edited(source_type, "bigint", False) == (
        "IF(`c` = CAST(`c` AS SIGNED), CAST(CAST(`c` AS SIGNED) AS CHAR), "
        "CAST(`c` + 0e0 AS CHAR))",
        _TEXT,
    )


def test_the_stale_scale_check_uses_the_applied_scale() -> None:
    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="c", mysql_type="numeric(12,2)", target_type="numeric(14,4)")],
        primary_key=["c"],
    )
    assert has_numeric_checksum_column(table, True) is True
    # Both ends are compared at 4 whatever the source declares up to it.
    assert stale_numeric_render_scales(table, {"c": "numeric(14,4)"}, True) == []
    assert stale_numeric_render_scales(table, {"c": "numeric(14,6)"}, True) == [
        ("c", "numeric(12,2)", "numeric(14,6)")
    ]
    # A float is compared by its own digits: no scale of it can be out of date.
    unrounded = table.model_copy(update={"columns": [
        ColumnDef(name="c", mysql_type="double precision", target_type="numeric(15,6)")
    ]})
    assert has_numeric_checksum_column(unrounded, True) is False
    assert stale_numeric_render_scales(unrounded, {"c": "numeric(20,10)"}, True) == []


def test_the_stale_scale_check_reads_a_domains_new_type() -> None:
    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="c", mysql_type="app.price", type_kind="domain",
                           base_type="numeric(12,2)", target_type="numeric(12,2)")],
        primary_key=["c"],
    )
    assert stale_numeric_render_scales(table, {"c": "app.price"}, True) == []
    assert stale_numeric_render_scales(table, {"c": "numeric(12,4)"}, True) == [
        ("c", "app.price", "numeric(12,4)")
    ]


# ---------------------------------------------------------------------------
# jsonb, uuid and boolean targets
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source_type", ["json", "text", "character varying(4000)", "character varying"]
)
def test_postgres_json_text_edited_to_jsonb_is_compared_as_jsonb(source_type: str) -> None:
    expected = '(CAST(CAST("c" AS text) AS jsonb))::text'
    assert _edited(source_type, "jsonb", True) == (expected, expected)


def _with_era(value: str, clock: str) -> str:
    return (
        f"CASE WHEN isfinite({value}) THEN to_char({clock}, 'YYYY-MM-DD HH24:MI:SS.US BC') "
        f"ELSE {value}::text END"
    )


def _undated(clock: str) -> str:
    return (
        "CASE WHEN (\"c\")::text ~ '[^[:space:]][[:space:]]+[0-9]' THEN (\"c\")::text "
        f"ELSE {clock} END"
    )


def _float_of_text(cast: str) -> str:
    return (
        f'CASE WHEN ("c")::text = ({cast})::text OR ("c")::text !~ '
        "'^[[:space:]]*[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][-+]?[0-9]+)?[[:space:]]*$' "
        f'THEN {_exact(cast)} ELSE trim_scale((("c")::text)::numeric)::text END'
    )


@pytest.mark.parametrize(
    ("target_type", "expected"),
    [
        ("timestamp", _with_era('CAST("c" AS timestamp)', 'CAST("c" AS timestamp)')),
        ("timestamp(3) without time zone",
         _with_era('CAST("c" AS timestamp)', 'CAST("c" AS timestamp)')),
        ("timestamptz", _with_era(
            'CAST("c" AS timestamptz)', "CAST(\"c\" AS timestamptz) AT TIME ZONE 'UTC'")),
        # What the type drops shows: a date before the clock, a time of day, a float's digits.
        ("time", _undated("to_char(CAST(\"c\" AS time), 'HH24:MI:SS.US')")),
        ("timetz", _undated("(CAST(\"c\" AS timetz) AT TIME ZONE 'UTC')::text")),
        ("bytea", "encode(CAST(\"c\" AS bytea), 'hex')"),
        ("date", _with_era('CAST("c" AS timestamp)', 'CAST("c" AS timestamp)')),
        ("interval", 'CAST("c" AS interval)::text'),
        ("integer", 'CAST("c" AS int)::text'),
        ("bigint", 'CAST("c" AS bigint)::text'),
        ("smallint", 'CAST("c" AS smallint)::text'),
        ("double precision", _float_of_text('CAST("c" AS double precision)')),
        ("real", _float_of_text('CAST("c" AS real)')),
        ("inet", 'CAST("c" AS inet)::text'),
    ],
)
@pytest.mark.parametrize("source_type", ["text", "character varying(64)", "character(40)"])
def test_postgres_text_edited_to_another_type_is_compared_as_that_type(
    source_type: str, target_type: str, expected: str
) -> None:
    """One expression runs on both ends, and the source's is text: to_char, isfinite and
    encode do not take text (42883), and '2024/01/02' or '007' is not the text of the value
    that Aurora DSQL stored."""
    assert _edited(source_type, target_type, True) == (expected, expected)
    assert _edited("app.label", target_type, True, base_type=source_type) == (expected, expected)


@pytest.mark.parametrize("target_type", ["text", "varchar(20)", "char(5)", "json"])
def test_postgres_text_kept_as_text_is_not_cast(target_type: str) -> None:
    expected = None if target_type == "json" else _TEXT
    assert _edited("text", target_type, True) == (expected, expected)


@pytest.mark.parametrize("source_type", ["longtext", "text", "varchar(4000)"])
def test_mysql_text_edited_to_jsonb_is_left_out_and_named(source_type: str) -> None:
    column = ColumnDef(name="c", mysql_type=source_type, target_type="jsonb")
    assert _rendered(column, False) == (None, None)
    assert _checksum_omits_column(column, False) is True


def test_mysql_json_edited_to_jsonb_is_still_compared() -> None:
    source, target = _edited("json", "jsonb", False)
    assert source.startswith(f"REPLACE({_CHAR}, ") and target == _TEXT  # with \n for a line break


def test_a_text_edited_to_uuid_is_compared_without_case_dashes_and_braces() -> None:
    target = "lower(replace(replace(replace((\"c\")::text, '-', ''), '{', ''), '}', ''))"
    source, mysql_target = _edited("char(36)", "uuid", False)
    assert source == (
        "LOWER(REPLACE(REPLACE(REPLACE(CAST(`c` AS CHAR), '-', ''), '{', ''), '}', ''))"
    )
    assert mysql_target == target
    assert _edited("varchar(36)", "uuid", False) == (source, target)
    assert _edited("character varying(36)", "uuid", True) == (target, target)
    assert _edited("uuid", "uuid", True) == (_TEXT, _TEXT)

    # Every spelling uuid accepts reads as the stored value; another value does not.
    def run(expression: str, value: str) -> str:
        plain = expression.replace("::text", "")
        return sqlite3.connect(":memory:").execute(
            f"SELECT {plain} FROM (SELECT ? AS c)", (value,)
        ).fetchone()[0]

    stored = run(target, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
    for spelling in ("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "a0eebc999c0b4ef8bb6d6bb9bd380a11",
                     "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}"):
        assert run(source, spelling) == run(target, spelling) == stored
    assert run(source, "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11") != stored


def test_a_mysql_bit_edited_to_boolean_is_compared_as_true_and_false() -> None:
    assert _edited("bit(1)", "boolean", False) == _MYSQL_BEFORE["tinyint(1)"]
    assert _edited("bit(1)", "integer", False) == _MYSQL_BEFORE["bit(1)"]


@pytest.mark.parametrize(
    "source_type",
    ["smallint", "integer", "bigint", "numeric(1,0)", "real", "double precision", "bit(1)"],
)
def test_a_postgres_number_edited_to_boolean_is_compared_as_a_number(source_type: str) -> None:
    """Not by a cast to integer: NaN and 3000000000 failed the statement for the whole table."""
    assert _edited(source_type, "boolean", True) == (_NUMBER, _NUMBER)


@pytest.mark.parametrize(
    "target_type", ["smallint", "bigint", "numeric(5,0)", "real", "double precision"]
)
def test_a_postgres_boolean_edited_to_a_number_is_compared_as_0_and_1(target_type: str) -> None:
    assert _edited("boolean", target_type, True) == (_NUMBER, _NUMBER)


def test_a_postgres_bit_string_on_an_integer_is_compared_as_the_number_it_means() -> None:
    """B'10101010' is 170, not 10101010."""
    expected = '("c")::bigint::text'
    assert _edited("bit(8)", "integer", True) == (expected, expected)
    assert _edited("bit(64)", "bigint", True) == (expected, expected)
    assert _edited("bit(65)", "bigint", True) == (None, None)
    for target_type in ("boolean", "numeric(20,0)", "double precision"):
        assert _edited("bit(8)", target_type, True) == (None, None)
        assert _edited("bit(1)", target_type, True) == (_NUMBER, _NUMBER)


@pytest.mark.parametrize("target_type", ["smallint", "integer", "text", "varchar(4)"])
def test_the_zero_year_is_compared_as_the_number_the_target_stores(target_type: str) -> None:
    """MySQL prints it as 0000; Full Load and CDC store 0, in a text column too."""
    assert _edited("year", target_type, False) == ("CAST(`c` + 0 AS CHAR)", _TEXT)


@pytest.mark.parametrize("target_type", ["text", "varchar(80)", "char(80)"])
@pytest.mark.parametrize(
    "source_type",
    ["binary(2)", "varbinary(32)", "tinyblob", "blob", "mediumblob", "longblob", "point",
     "geometry"],
)
def test_mysql_bytes_edited_to_text_are_compared_as_the_text_that_is_stored(
    source_type: str, target_type: str
) -> None:
    """Aurora DSQL's cast from bytea writes them as \\x and hexadecimal digits, on both write
    paths. MySQL's own text of the bytes never matched, and encode() of a text column fails."""
    contract = (Path(__file__).parent / "fixtures" / "text_key_contract.tsv").read_text("utf-8")
    assert "binary(2)\tbytes\t00ab\tbytes\t00ab\t\\x00ab" in contract
    value = "ST_AsBinary(`c`)" if source_type in ("point", "geometry") else "`c`"
    # CHAR(92) is the backslash whatever NO_BACKSLASH_ESCAPES says.
    source = f"CONCAT(CHAR(92 USING utf8mb4), 'x', LOWER(HEX({value})))"
    assert _edited(source_type, target_type, False) == (source, _TEXT)


# ---------------------------------------------------------------------------
# A source value that the new type refuses
# ---------------------------------------------------------------------------


class _DriverError(Exception):
    def __init__(self, sqlstate: str, message: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    ("sqlstate", "target_type", "mode", "named"),
    [
        ("22P02", "jsonb", ValidationMode.CHECKSUM, True),
        ("22P05", "jsonb", ValidationMode.CHECKSUM, True),
        ("22007", "timestamp", ValidationMode.CHECKSUM, True),
        ("22008", "timestamptz", ValidationMode.CHECKSUM, True),
        ("22003", "integer", ValidationMode.CHECKSUM, True),
        ("22P02", "numeric", ValidationMode.CHECKSUM, True),
        ("22P02", "text", ValidationMode.CHECKSUM, False),
        ("22007", "text", ValidationMode.CHECKSUM, False),
        ("42501", "jsonb", ValidationMode.CHECKSUM, False),
        ("22P02", "jsonb", ValidationMode.ROW_COUNT, False),
    ],
)
def test_a_source_value_the_new_type_refuses_leaves_the_table_unverified_with_a_next_step(
    monkeypatch, sqlstate: str, target_type: str, mode: ValidationMode, named: bool
) -> None:
    from dsql_migrator.core.source_dialect import dialect_for
    from dsql_migrator.core.validator import Validator

    # As SQLAlchemy wraps it: the driver's error under ``orig``.
    wrapped = Exception(
        "(psycopg.errors.InvalidTextRepresentation) invalid input syntax for type json\n"
        'DETAIL:  Token "secret" is invalid.'
    )
    wrapped.orig = _DriverError(sqlstate, "invalid input syntax for type json")
    validator = Validator()

    def fail(*_args, **_kwargs):  # noqa: ANN002, ANN003, ANN202
        raise wrapped

    monkeypatch.setattr(validator, "_compare_table", fail)
    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="integer"),
                 ColumnDef(name="doc", mysql_type="text", target_type=target_type)],
        primary_key=["id"],
    )
    item = validator._validate_table(
        None, None, table, mode, None, False, None, dialect_for(SourceType.POSTGRES)
    )
    assert item.matched is False and "invalid input syntax for type json" in item.error
    assert "secret" not in item.error
    assert (f"Column(s) doc are {target_type} on Aurora DSQL" in item.error) is named
    assert ("choose Re-check" in item.error) is named


@pytest.mark.parametrize("source_type, facts", [
    ("text", {}), ("varchar(20)", {}), ("character(9)", {}), ("citext", {}),
    ("app.mood", {"type_kind": "enum"}), ("app.amount", {"type_kind": "domain", "base_type": "text"}),
])
def test_a_text_that_numeric_refuses_is_named_whatever_text_type_it_has(source_type, facts) -> None:
    from dsql_migrator.core.validator import _unreadable_text_hint

    table = TableDef(name="app.t", primary_key=["id"], columns=[
        # A number changed to numeric cannot be the value that was refused.
        ColumnDef(name="id", mysql_type="integer", target_type="numeric(12,2)"),
        ColumnDef(name="v", mysql_type=source_type, target_type="numeric(12,2)", **facts),
        ColumnDef(name="w", mysql_type="text", target_type="decimal(9)"),
        ColumnDef(name="d", mysql_type="text", target_type="date"),
    ])
    hint = _unreadable_text_hint(_DriverError("22P02", "invalid input syntax"), table)
    assert hint.startswith("Column(s) v, w are numeric; d are date on Aurora DSQL, and ")


# ---------------------------------------------------------------------------
# The applied DDL reaches the comparison with its precision and scale
# ---------------------------------------------------------------------------


def test_checksum_target_types_keeps_a_numerics_precision_and_scale() -> None:
    assert checksum_target_types(
        'CREATE TABLE "t" ("id" bigint GENERATED BY DEFAULT AS IDENTITY (CACHE 65536), '
        '"a" numeric(38,18), "b" DECIMAL(5), "c" numeric, "d" varchar(36), "e" uuid, '
        'PRIMARY KEY ("id"))'
    ) == {
        "id": "bigint", "a": "numeric(38,18)", "b": "numeric(5,0)", "c": "decimal",
        "d": "varchar", "e": "uuid",
    }
    assert checksum_target_types("not a table") == {}


def test_validation_compares_by_the_edited_ddl(monkeypatch) -> None:
    from dsql_migrator.config import SecretValue
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.core.models import AssessmentReport, TargetInventory, ValidationReport
    from dsql_migrator.ui import validation as uiv
    from dsql_migrator.ui.data_migration import DataMigrationStore
    from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore

    monkeypatch.setattr(uiv, "log_activity", lambda *_a, **_k: None)
    store, evals, migrations = SessionStore(), EvaluationStore(), DataMigrationStore()
    conversions, validations, jobs = SchemaConversionStore(), uiv.ValidationStore(), JobManager()
    session = store.get_or_create("s")
    session.set_source(
        SourceConnectionConfig(host="db", database="app", source_type=SourceType.POSTGRES),
        SecretValue("pw"),
    )
    session.set_target(TargetConnectionConfig(
        cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1"))
    session.set_source_verified(True)
    session.set_target_verified(True)
    table = TableDef(
        name="app.t",
        columns=[ColumnDef(name="id", mysql_type="integer", nullable=False),
                 ColumnDef(name="amt", mysql_type="numeric"),
                 ColumnDef(name="ratio", mysql_type="double precision")],
        primary_key=["id"],
    )
    evals.get_or_create("s").set_result(EvaluationResult(
        inventory=SourceInventory(tables=[table]), assessment=AssessmentReport.from_items([]),
        target_inventory=TargetInventory(), target_conflicts=[]))
    conversions.get_or_create("s").set_edited_target_ddl(
        "app.t",
        'CREATE TABLE "app"."t" ("id" integer NOT NULL, "amt" numeric(38,18), '
        '"ratio" numeric(30,12), PRIMARY KEY ("id"))',
    )
    compared: list[TableDef] = []

    class _Recorder:
        def validate(self, _source, _target, tables, mode, **_kwargs):  # noqa: ANN001, ANN003, ANN202
            compared.extend(tables)
            return ValidationReport.build(mode=mode, items=[])

    _content, run = uiv.build_validation_screen(
        store, "s", job_manager=jobs, eval_store=evals, migration_store=migrations,
        validation_store=validations, conversion_store=conversions,
        validator_factory=lambda _inputs: _Recorder(),
        sync_sequences=lambda names, *, connection_factory, **_kw: {},
    )
    run()
    assert jobs.wait(validations.get_or_create("s").job_id, timeout=5.0) is True
    columns = {column.name: column for column in compared[0].columns}
    assert _rendered(columns["amt"], True)[0] == 'round(("amt")::numeric, 18)::text'
    assert _rendered(columns["ratio"], True)[0] == _NUMBER.replace('"c"', '"ratio"')
