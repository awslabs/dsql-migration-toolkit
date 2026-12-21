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
    result = _convert(template.format(literal))
    assert result.converted_sql == template.format(joined)
    assert result.classification is AUTO
    assert result.warnings == []


def test_a_comment_in_a_continued_national_string_is_kept() -> None:
    # Like a plain run's (SELECT 'a' -- c then 'b' is 'ab' /* c */): the string is rendered
    # from its joined text, so the comment is written after it.
    result = _convert("SELECT N'ab' -- c\n'cd' AS v")
    assert result.converted_sql == "SELECT N'abcd' AS v /* c */"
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
    result = _convert(template.format(literal))
    assert result.converted_sql == template.format(joined)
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
    after = _convert("SELECT E'a'\n-- c\n'b' -- t")
    assert after.converted_sql == "SELECT E'a'\n-- c\n'b' /* t */"
    assert after.classification is AUTO
    around = _convert("SELECT\n-- lead\nE'a' -- trail\n'b' AS v -- after")
    assert around.converted_sql is not None
    for comment in ("lead", "trail", "after"):
        assert around.converted_sql.count(comment) == 1, comment
    assert "E'a' -- trail\n'b'" in around.converted_sql
    assert around.classification is AUTO


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT E'a'\n'it\\'s'",  # \' in a continued part: the narrowed known issue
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
    assert [w.code for w in result.warnings] == ["PARSE_ERROR"]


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
    assert result.converted_sql == converted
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
