# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597 step 13: a PostgreSQL N'...', B'...' or X'...' string continued on the next line,
and an E'...' or U&'...' one continued after a -- comment, is read as PostgreSQL reads it; a
bit string (B'...', X'...') is Review needed, since Aurora DSQL has no bit type.

PostgreSQL joins a string and a '...' after it when only spaces holding a line break, and --
comments, are between them (PostgreSQL 16 and Aurora DSQL, live: N'ab' then 'cd' is 'abcd' of
type character, E'a\\tb' -- c then 'c\\td' one escape string, U&'d\\0061t' -- c then '\\0061'
'data'). The converter joined only plain, E'...' and U&'...' strings, and an E'...' / U&'...'
one only with no comment between the parts: each other run was a parse error (Review needed).
An E'...' / U&'...' run is still copied as written, so its comments are in the literal's text
and not repeated after it. Still a parse error: an E'...' string continued with \\' in a later
part (sqlglot ends that part where PostgreSQL does not).

Aurora DSQL refuses a bit value (live, 0A000 "datatype bit not supported": SELECT B'101', the
same continued, X'1F' and CAST(B'101' AS varbit)); a bit-string literal was graded Automatic.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import QueryConversionResult, QueryConverter
from tests._rendered_query import rendered

AUTO = Classification.AUTO
MANUAL = Classification.MANUAL

_TEMPLATES = (
    "SELECT {}",
    "SELECT * FROM t WHERE s = {} AND x = 1",
    "INSERT INTO t (a) VALUES ({})",
)


def _convert(
    sql: str, source: SourceType = SourceType.POSTGRES, *, pretty: bool = False
) -> QueryConversionResult:
    return QueryConverter(source_type=source).convert(sql, pretty=pretty)


# -- N'...', B'...', X'...' continued on the next line -----------------------------------------


@pytest.mark.parametrize("template", _TEMPLATES)
@pytest.mark.parametrize(
    ("literal", "joined"),
    [
        ("N'ab'\n'cd'", "N'abcd'"),
        ("N'it''s'\n' ok'", "N'it''s ok'"),
        ("n'ab'\n  'cd'\n\t'ef'", "N'abcdef'"),
        ("N'ab'\r\n'cd'", "N'abcd'"),
    ],
)
def test_a_continued_national_string_is_one_literal(
    template: str, literal: str, joined: str
) -> None:
    sql = template.format(literal)
    result = _convert(sql)
    assert result.converted_sql == sql and rendered(sql) == template.format(joined)
    assert result.classification is AUTO
    assert result.warnings == []


def test_a_comment_in_a_continued_national_string_is_kept() -> None:
    # Like a plain run's (SELECT 'a' -- c then 'b' is 'ab' /* c */): the string is rendered
    # from its joined text, so the comment is written after it.
    sql = "SELECT N'ab' -- c\n'cd' AS v"
    result = _convert(sql)
    assert result.converted_sql == sql and rendered(sql) == "SELECT N'abcd' AS v /* c */"
    assert result.classification is AUTO


@pytest.mark.parametrize("template", _TEMPLATES)
@pytest.mark.parametrize(
    ("literal", "joined"),
    [
        ("B'101'\n'01'", "b'10101'"),
        ("X'1F'\n'2A'", "x'1F2A'"),
        ("X'1'\n'F'", "x'1F'"),
        ("b'1'\n\n   '0'\n'1'", "b'101'"),
    ],
)
def test_a_continued_bit_string_is_one_literal(template: str, literal: str, joined: str) -> None:
    sql = template.format(literal)
    result = _convert(sql)
    assert result.converted_sql == sql and rendered(sql) == template.format(joined)
    # Aurora DSQL has no bit type: Review needed (below).
    assert result.classification is MANUAL
    assert [w.code for w in result.warnings] == ["BIT_STRING"]


# -- E'...' / U&'...' continued after a -- comment --------------------------------------------


@pytest.mark.parametrize("template", _TEMPLATES)
@pytest.mark.parametrize(
    "literal",
    [
        "E'a\\tb' -- c\n'c\\td'",
        "E'a'\n-- c\n'b'",
        "E'a' -- it's a comment\n'b'",
        "E'a' -- c\n-- d\n'b'\n'c'",
        "e'a' -- c\n'b' -- d\n'c'",
        "U&'d\\0061t' -- c\n'\\0061'",
        "U&'d!0061t' -- c\n'!0061' UESCAPE '!'",
    ],
)
def test_an_escape_string_continued_after_a_comment_is_kept_as_written(
    template: str, literal: str
) -> None:
    sql = template.format(literal)
    result = _convert(sql)
    # The comments are in the literal as written, once: not repeated as /* ... */ after it.
    assert result.converted_sql == sql
    assert result.classification is AUTO
    assert result.warnings == []
    pretty = _convert(sql, pretty=True)
    assert literal in pretty.converted_sql
    assert "/*" not in pretty.converted_sql
    assert pretty.classification is AUTO


def test_a_comment_after_or_before_the_run_is_kept_once() -> None:
    after = "SELECT E'a'\n-- c\n'b' -- t"
    assert rendered(after) == "SELECT E'a'\n-- c\n'b' /* t */"
    assert _convert(after).classification is AUTO
    around = "SELECT\n-- lead\nE'a' -- trail\n'b' AS v -- after"
    written = rendered(around)
    for comment in ("lead", "trail", "after"):
        assert written.count(comment) == 1, comment
    assert "E'a' -- trail\n'b'" in written
    assert _convert(around).classification is AUTO


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT U&'a'\n'b\\'",  # an invalid Unicode escape on PostgreSQL too
        "SELECT 'a'\n'b\\'c'",  # no escape string: the part ends at \'
        "SELECT E'a'\n'x\\' , 'y'",
        "SELECT E'a' 'b'",  # one line: 42601 on PostgreSQL too
        "SELECT N'a' 'b'",
        "SELECT B'1' '0'",
        "SELECT 'a'\nE'b'",
        "SELECT $$a$$\n'b'",
        "SELECT E'a' /* c */\n'b'",
    ],
)
def test_strings_the_converter_does_not_join_stay_a_parse_error(sql: str) -> None:
    result = _convert(sql)
    assert result.converted_sql is None
    assert result.classification is MANUAL
    # A SELECT, so Test on target sends it as written: Aurora DSQL's reading is the verdict --
    # but for one whose tokens the converter cannot tell (its last string has no end), which is
    # not sent.
    as_written = [] if "\\'c" in sql else ["TEST_AS_WRITTEN"]
    assert [w.code for w in result.warnings] == ["PARSE_ERROR", *as_written]


@pytest.mark.parametrize(
    "sql",
    [
        # \' in a continued part of an E'...' string, and a part that ends in \\\\.
        "SELECT E'a'\n'it\\'s'",
        "SELECT E'a' -- it's\n'b\\'c'\n'd\\'e'",
        "SELECT E'a'\n'b\\\\'",
        "SELECT E'a'\n'b\\\\\\'c' AS x, 'y'",
        "SELECT E'a'\n'\\'' AS x",
        "SELECT U&'a'\n'b\\\\'",
        "SELECT '\\', E'a'\n'it\\'s'",
        "SELECT 'it''s', E'a'\n'it\\'s'",
        "SELECT \"x E'\", E'a'\n'it\\'s'",
        "INSERT INTO t (a) VALUES (E'a'\n'it\\'s')",
        # The \'; does not end the statement.
        "SELECT 1; SELECT E'a'\n'b\\';c'; SELECT 2",
        # The characters of one inside another string, untouched.
        "CREATE FUNCTION f() RETURNS text LANGUAGE sql AS $$ SELECT E'a'\n'b\\'c' $$",
    ],
)
def test_an_escaped_quote_in_a_continued_part_is_kept_as_written(sql: str) -> None:
    result = _convert(sql)
    assert (result.converted_sql, result.classification) == (sql, AUTO)
    assert _convert(sql, pretty=True).classification is AUTO


def test_the_characters_of_one_in_a_dollar_string_or_a_comment_are_not_read_as_one() -> None:
    from dsql_migrator.core.query_converter import _with_doubled_quotes

    part = "E'a'\n'b\\'c'"
    for sql in (f"SELECT $$ {part} $$", f"SELECT $t$ {part} $t$", f"SELECT /* /* */ {part} */ 1",
                f'SELECT "{part}"', f"SELECT 1 -- {part[:4]}"):
        assert _with_doubled_quotes(sql) == sql
    # Elsewhere each \' of a continued part is '', as long, so no token moves; the first part
    # and a doubled backslash stay.
    assert _with_doubled_quotes("E'\\''\n'b\\'c\\\\' 'd'") == "E'\\''\n'b''c\\\\' 'd'"


# -- A bit string is Review needed -------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "converted", "bits", "number"),
    [
        ("SELECT B'101'", "SELECT b'101'", "'101'", "5"),
        ("SELECT X'1F'", "SELECT x'1F'", "'00011111'", "31"),
        ("SELECT * FROM t WHERE c = B'1'", "SELECT * FROM t WHERE c = b'1'", "'1'", "1"),
        ("INSERT INTO t (a) VALUES (x'a0')", "INSERT INTO t (a) VALUES (x'a0')", "'10100000'",
         "160"),
        ("SELECT B'101'::int", "SELECT CAST(b'101' AS INT)", "'101'", "5"),
    ],
)
def test_a_bit_string_is_review_needed(sql: str, converted: str, bits: str, number: str) -> None:
    result = _convert(sql)
    # Left as written.
    assert result.converted_sql == sql and rendered(sql) == converted
    assert result.classification is MANUAL
    (warning,) = result.warnings
    assert warning.code == "BIT_STRING" and warning.classification is MANUAL
    assert "bit type" in warning.message and "0A000" in warning.message
    # What to write instead: the bits as text (Schema Conversion's column type), or the number.
    assert f"({bits})" in warning.message and f"({number})" in warning.message
    assert "text" in warning.message


def test_one_note_names_every_bit_string() -> None:
    result = _convert("SELECT B'1', X'F', B'1'")
    (warning,) = result.warnings
    assert warning.code == "BIT_STRING"
    assert "b'1'" in warning.message and "x'F'" in warning.message
    assert warning.message.count("b'1'") == 1


@pytest.mark.parametrize(
    "sql", ["SELECT B'1'\n'2'", "SELECT X'1'\n'G'", "SELECT B''", f"SELECT X'{'F' * 17}'"]
)
def test_a_bit_string_with_no_number_is_still_flagged(sql: str) -> None:
    # A digit PostgreSQL refuses in a continued part, no digit, or over 64 bits: no example.
    result = _convert(sql)
    assert result.classification is MANUAL
    (warning,) = result.warnings
    assert warning.code == "BIT_STRING" and "as the number it is where" in warning.message


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT '101'",
        "SELECT E'\\x1F'",
        "SELECT '\\x1f'::bytea",
        "SELECT * FROM t WHERE c = '00011111'",
    ],
)
def test_other_strings_stay_automatic(sql: str) -> None:
    result = _convert(sql)
    assert result.classification is AUTO
    assert result.warnings == []


# -- Review follow-up: a MySQL source's bit-value and hexadecimal literals ---------------------


@pytest.mark.parametrize(
    ("sql", "converted", "number", "bytea"),
    [
        ("SELECT * FROM t WHERE active = b'1'", "SELECT * FROM t WHERE active = b'1'", "1",
         "'\\x01'::bytea"),
        ("SELECT 0x1F + 1", "SELECT x'1F' + 1", "31", "'\\x1F'::bytea"),
        ("SELECT X'1F'", "SELECT x'1F'", "31", "'\\x1F'::bytea"),
        ("SELECT 0b101", "SELECT b'101'", "5", "'\\x05'::bytea"),
        ("SELECT 0x1", "SELECT x'1'", "1", "'\\x01'::bytea"),
        ("UPDATE t SET flags = b'1010' WHERE id = 1", "UPDATE t SET flags = b'1010' WHERE id = 1",
         "10", "'\\x0A'::bytea"),
    ],
)
def test_a_mysql_bit_value_or_hexadecimal_literal_is_review_needed(
    sql: str, converted: str, number: str, bytea: str
) -> None:
    # Written as a PostgreSQL bit string, which Aurora DSQL refuses (0A000, live): MySQL reads
    # it as a number in a numeric context and as a binary string otherwise.
    result = _convert(sql, SourceType.MYSQL)
    assert result.converted_sql == converted
    assert result.classification is MANUAL
    (warning,) = [w for w in result.warnings if w.code == "BIT_STRING"]
    assert warning.classification is MANUAL
    assert "MySQL" in warning.message and "bit type" in warning.message
    assert "0A000" in warning.message
    assert f"({number})" in warning.message and f"({bytea})" in warning.message
    assert "BIT column" in warning.message and "BINARY" in warning.message


def test_a_mysql_binary_key_literal_gets_its_bytea_string() -> None:
    # A 16-byte key (a binary UUID): over 64 bits, so no number, but its bytea string.
    key = "0123456789ABCDEF0123456789ABCDEF"
    result = _convert(f"SELECT * FROM t WHERE id = x'{key}'", SourceType.MYSQL)
    (warning,) = result.warnings
    assert warning.code == "BIT_STRING" and result.classification is MANUAL
    assert f"('\\x{key}'::bytea)" in warning.message
    assert "as the number" not in warning.message


def test_one_note_names_every_mysql_bit_string() -> None:
    result = _convert("SELECT b'1', 0x1F, b'1'", SourceType.MYSQL)
    (warning,) = result.warnings
    assert "b'1', x'1F' are" in warning.message and warning.message.count("b'1'") == 1


@pytest.mark.parametrize("sql", ["SELECT b''", "SELECT X''"])
def test_a_mysql_bit_string_with_no_digit_is_still_flagged(sql: str) -> None:
    result = _convert(sql, SourceType.MYSQL)
    (warning,) = result.warnings
    assert warning.code == "BIT_STRING" and result.classification is MANUAL
    assert "::bytea)" not in warning.message


# -- Review follow-up: PostgreSQL 16's number forms --------------------------------------------


@pytest.mark.parametrize(
    ("sql", "text", "value", "read"),
    [
        ("SELECT 0o17", "0o17", "15", "0 followed by o17"),
        ("SELECT 0O17 + 1", "0O17", "15", "0 followed by O17"),
        ("SELECT 1_000", "1_000", "1000", "1 followed by _000"),
        ("SELECT * FROM t WHERE qty > 1_000", "1_000", "1000", "1 followed by _000"),
        ("SELECT 1_000_000 AS n", "1_000_000", "1000000", "1 followed by _000_000"),
        ("SELECT 1.5_0", "1.5_0", "1.50", "1.5 followed by _0"),
        ("SELECT 1_000.5", "1_000.5", "1000.5", "1 followed by _000.5"),
        ("SELECT .5_5", ".5_5", ".55", ".5 followed by _5"),
        ("SELECT 1_0e1_0", "1_0e1_0", "10e10", "1 followed by _0e1_0"),
        ("SELECT 0x1F + 1", "0x1F", "31", "0 followed by x1F"),
        ("SELECT 0X1f", "0X1f", "31", "0 followed by X1f"),
        ("SELECT 0x_1F", "0x_1F", "31", "0 followed by x_1F"),
        ("SELECT 0xFFFF_FFFF", "0xFFFF_FFFF", "4294967295", "0 followed by xFFFF_FFFF"),
        ("SELECT 0b101", "0b101", "5", "0 followed by b101"),
        ("SELECT 0B1_01", "0B1_01", "5", "0 followed by B1_01"),
        ("SELECT 0x1F\n'2A'", "0x1F", "31", "0 followed by x1F"),
    ],
)
def test_a_postgresql_16_number_form_is_review_needed(
    sql: str, text: str, value: str, read: str
) -> None:
    # PostgreSQL 16 reads each as the number; 15 refuses it, and 14 and earlier read a number
    # and then a name (SELECT 0o17 is SELECT 0 AS o17). It was converted so, Automatic -- the
    # wrong value -- or, for 0x / 0b, written as a bit string Aurora DSQL refuses.
    result = _convert(sql)
    assert result.converted_sql is None
    assert result.classification is MANUAL
    # Aurora DSQL reads PostgreSQL 16's number, so Test on target sends it as written.
    warning, as_written = result.warnings
    assert (warning.code, as_written.code) == ("PARSE_ERROR", "TEST_AS_WRITTEN")
    assert f"{text} is the number {value} in PostgreSQL 16" in warning.message
    assert f"14 and earlier read it as {read}," in warning.message
    assert f"write it as {value}." in warning.message


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        ("SELECT 1e5", "SELECT 1e5"),
        ("SELECT 1.5, .5, 5.", "SELECT 1.5, 0.5, 5."),
        ("SELECT 017", "SELECT 017"),
        ("SELECT 1::int4", "SELECT CAST(1 AS INT)"),
        ("SELECT 1 AS x, t.c1 FROM t", "SELECT 1 AS x, t.c1 FROM t"),
        ("SELECT a[1:2] FROM t", "SELECT a[1:2] FROM t"),
        ("SELECT 1+2", "SELECT 1 + 2"),
    ],
)
def test_other_numbers_stay_automatic(sql: str, converted: str) -> None:
    result = _convert(sql)
    assert result.converted_sql == sql and rendered(sql) == converted
    assert result.classification is AUTO and result.warnings == []


@pytest.mark.parametrize(
    ("sql", "converted"),
    [
        ("SELECT 123abc", "SELECT 123 AS abc"),
        ("SELECT 1as x", "SELECT 1 AS x"),
        ("SELECT 0o19", "SELECT 0 AS o19"),
        ("SELECT 1_000abc", "SELECT 1 AS _000abc"),
    ],
)
def test_a_name_right_after_a_number_is_its_alias(sql: str, converted: str) -> None:
    # PostgreSQL 15 and later, and Aurora DSQL, refuse the text (trailing junk): it is written
    # as 14 reads it, a number and then an alias, though nothing else in it changes.
    result = _convert(sql)
    assert result.converted_sql == converted
    assert result.classification is AUTO and result.warnings == []
