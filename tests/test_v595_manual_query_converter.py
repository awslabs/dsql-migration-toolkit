# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595 step 11: chapter 9.1 and the 2.3 TINYINT(1) row say what the Query Converter does.

- The Convert step reads the input in the source's dialect (MySQL or PostgreSQL, as chosen on
  Connect): 9.1 no longer calls it MySQL-source-specific.
- Each example 9.1 quotes (a chained COMMIT / ROLLBACK, MySQL's session SETs, a number tested
  as a condition, a PostgreSQL ESCAPE E'...' and a continued string) converts as it says,
  with the real QueryConverter, and appears in every language.
- A TINYINT(1) column changed to smallint needs flag <> 0 in a condition, and the 2.3 row
  says the Query Converter writes it (v0.1.597: it reads Schema Conversion's edited type; up
  to v0.1.596 it read Evaluation's source type and the row said a condition needed it).
- No manual page (the index, 2.3, 7.4) says the Query Converter converts a MySQL query.

Fact pins over the flattened text (ja's has no spaces), so a re-wrap does not break them.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import Classification, ColumnDef, SourceType, TableDef
from dsql_migrator.core.mysql_view_sql import table_type_index
from dsql_migrator.core.query_converter import QueryConverter
from tests.test_g25_docs import LANGS, _flat, _has, _page
from tests.test_g25_docs import MANUAL as MANUAL_DIR

AUTO, MANUAL = Classification.AUTO, Classification.MANUAL
MYSQL, POSTGRES = SourceType.MYSQL, SourceType.POSTGRES

_TABLES = [
    TableDef(
        name="shop.t",
        columns=[
            ColumnDef(name=name, mysql_type=mysql_type)
            for name, mysql_type in (
                ("id", "int"), ("qty", "int"), ("flag", "tinyint(1)"), ("s", "varchar(20)"),
                ("dt", "date"), ("j", "json"),
            )
        ],
        primary_key=["id"],
    )
]


def _convert(source: SourceType, sql: str, *, typed: bool = True):
    column_types = tuple(table_type_index(_TABLES).values()) if typed else ()
    return QueryConverter(source_type=source, column_types=column_types).convert(sql)


def _section_91(lang: str) -> str:
    text = _page(lang, "09-query-validation.md")
    return text.split(_flat(lang, "## 9.1"), 1)[1].split(_flat(lang, "## 9.2"), 1)[0]


_DIALECT = {
    "en": "(**MySQL** or **PostgreSQL**, as chosen on Connect)",
    "ko": "(Connect에서 고른 **MySQL** 또는 **PostgreSQL**)",
    "ja": "(Connect で選択した **MySQL** または **PostgreSQL**)",
}
_STALE = {"en": "MySQL-source-specific", "ko": "MySQL 소스 전용", "ja": "MySQL ソース専用"}


@pytest.mark.parametrize("lang", LANGS)
def test_9_1_says_convert_reads_the_source_dialect(lang: str) -> None:
    section = _section_91(lang)
    assert _has(lang, section, _DIALECT[lang]), lang
    assert not _has(lang, section, _STALE[lang]), lang
    # The QueryConverter takes the engine as its source_type: a PostgreSQL END AND CHAIN is
    # read as PostgreSQL (MySQL has no END statement).
    assert _convert(POSTGRES, "END AND CHAIN").converted_sql == "COMMIT; BEGIN"


# (source, statement, what it becomes, grade, code spans 9.1 quotes for it)
_FACTS = [
    (MYSQL, "COMMIT AND CHAIN", "COMMIT; BEGIN", AUTO, ["`COMMIT AND CHAIN`", "`COMMIT; BEGIN`"]),
    (MYSQL, "ROLLBACK WORK AND CHAIN", "ROLLBACK; BEGIN", AUTO,
     ["`ROLLBACK AND CHAIN`", "`WORK`", "`ROLLBACK; BEGIN`"]),
    (MYSQL, "COMMIT AND NO CHAIN", "COMMIT", AUTO, ["`AND NO CHAIN`"]),
    (MYSQL, "COMMIT NO RELEASE", "COMMIT", AUTO, ["`NO RELEASE`"]),
    (MYSQL, "COMMIT RELEASE", "COMMIT", MANUAL, ["`RELEASE`"]),
    (MYSQL, "SET NAMES utf8mb4", "SET client_encoding = 'UTF8'", AUTO,
     ["`SET NAMES utf8mb4`", "`SET client_encoding = 'UTF8'`"]),
    (MYSQL, "SET NAMES utf8", "SET client_encoding = 'UTF8'", AUTO, ["`utf8`"]),
    (MYSQL, "SET CHARACTER SET utf8mb4", "SET client_encoding = 'UTF8'", AUTO,
     ["`SET CHARACTER SET`"]),
    (MYSQL, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
     "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ", AUTO,
     ["`SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`",
      "`SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ`"]),
    (MYSQL, "SET transaction_isolation = 'REPEATABLE-READ'",
     "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ", AUTO,
     ["`SET transaction_isolation = 'REPEATABLE-READ'`"]),
    (MYSQL, "SET sql_mode = ''", "SET sql_mode = ''", MANUAL, ["`sql_mode`"]),
    (MYSQL, "SET autocommit = 0", "SET autocommit = 0", MANUAL, ["`autocommit`"]),
    (MYSQL, "SET foreign_key_checks = 0", "SET foreign_key_checks = 0", MANUAL,
     ["`foreign_key_checks`"]),
    (MYSQL, "SET unique_checks = 0", "SET unique_checks = 0", MANUAL, ["`unique_checks`"]),
    (MYSQL, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
     "SET TRANSACTION ISOLATION LEVEL READ COMMITTED", MANUAL, ["`REPEATABLE READ`"]),
    (MYSQL, "SET GLOBAL sql_mode = ''", "SET GLOBAL sql_mode = ''", MANUAL, ["`SET GLOBAL`"]),
    # "Any other MySQL setting": a PostgreSQL parameter Aurora DSQL takes is not flagged.
    (MYSQL, "SET search_path = public", "SET search_path = public", AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE qty", "SELECT id FROM t WHERE qty <> 0", AUTO,
     ["`WHERE qty`", "qty <> 0`"]),
    (MYSQL, "SELECT id FROM t WHERE NOT qty", "SELECT id FROM t WHERE NOT (qty <> 0)", AUTO,
     ["`NOT qty`"]),
    (MYSQL, "SELECT id FROM t WHERE qty IS TRUE", "SELECT id FROM t WHERE (qty <> 0) IS TRUE",
     AUTO, ["`qty IS TRUE`"]),
    (MYSQL, "SELECT IF(qty, 1, 0) FROM t", "SELECT CASE WHEN qty <> 0 THEN 1 ELSE 0 END FROM t",
     AUTO, ["`IF(qty, …)`"]),
    (MYSQL, "SELECT id FROM t WHERE flag", "SELECT id FROM t WHERE flag", AUTO, ["`TINYINT(1)`"]),
    (MYSQL, "SELECT id FROM t WHERE s", "SELECT id FROM t WHERE s", MANUAL, []),
    (MYSQL, "SELECT id FROM t WHERE dt", "SELECT id FROM t WHERE dt", MANUAL, []),
    (MYSQL, "SELECT id FROM t WHERE j", "SELECT id FROM t WHERE j", MANUAL, []),
    (POSTGRES, "COMMIT AND CHAIN", "COMMIT; BEGIN", AUTO, []),
    (POSTGRES, "END AND CHAIN", "COMMIT; BEGIN", AUTO, ["`END AND CHAIN`"]),
    (POSTGRES, "ABORT AND CHAIN", "ROLLBACK; BEGIN", AUTO, ["`ABORT AND CHAIN`"]),
    (POSTGRES, "SELECT 1 WHERE 'a_b' LIKE 'a!_b' ESCAPE E'!'",
     "SELECT 1 WHERE 'a_b' LIKE 'a!_b' ESCAPE E'!'", AUTO, ["`ESCAPE`", "`E'...'`"]),
    (POSTGRES, "SELECT E'a\\n'\n'b'", "SELECT E'a\\n'\n'b'", AUTO, ["`'...'`"]),
    # A statement something changes in is written again.
    (POSTGRES, "ABORT; SELECT '2024-01-'\n'01'", "ROLLBACK; SELECT '2024-01-01'", AUTO,
     ["`'2024-01-'`", "`'01'`", "`'2024-01-01'`"]),
]


@pytest.mark.parametrize(("source", "sql", "written", "grade", "spans"), _FACTS,
                         ids=[f"{s.value}:{q}" for s, q, *_ in _FACTS])
def test_each_example_9_1_quotes_converts_as_it_says(source, sql, written, grade, spans) -> None:
    result = _convert(source, sql)
    assert (result.converted_sql, result.classification) == (written, grade)
    for lang in LANGS:
        section = _section_91(lang)
        missing = [span for span in spans if not _has(lang, section, span)]
        assert not missing, (lang, missing)


def test_a_number_column_of_unknown_type_is_flagged_with_the_test_to_write() -> None:
    # "once Evaluation has read the column's type": before it, qty is Review needed, and the
    # note gives the rewrite.
    result = _convert(MYSQL, "SELECT id FROM t WHERE qty", typed=False)
    assert result.converted_sql == "SELECT id FROM t WHERE qty"
    assert result.classification is MANUAL
    assert any("(qty <> 0)" in warning.message for warning in result.warnings)


def _tinyint_row(lang: str) -> str:
    text = (MANUAL_DIR / lang / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8")
    (row,) = [line for line in text.splitlines()
              if line.startswith("| `TINYINT(1)` (`BOOL`, `BOOLEAN`) |")]
    return _flat(lang, row)


# The 2.3 row's sentence: a condition on a TINYINT(1) changed to smallint needs flag <> 0, and
# the Query Converter writes it (v0.1.597); up to v0.1.596 it still took the column as a boolean.
_WRITES_IT = {
    "en": "needs `flag <> 0`. The Query Converter writes that for you.",
    "ko": "`flag <> 0`으로 바꿔야 합니다. Query Converter가 이 부분을 대신 고쳐 줍니다.",
    "ja": "`flag <> 0` が必要です。Query Converter を使うと、そのように書き換えられます。",
}
_STILL_BOOLEAN = {
    "en": "the Query Converter still takes it as a boolean",
    "ko": "Query Converter는 여전히 boolean으로 봅니다",
    "ja": "Query Converter は引き続き boolean とみなします",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_2_3_tinyint_row_says_a_smallint_condition_needs_flag_not_zero(lang: str) -> None:
    row = _tinyint_row(lang)
    assert _has(lang, row, "`TINYINT_BOOLEAN`"), lang
    # The page says it under the table.
    page = MANUAL_DIR / lang / "02-evaluation-and-schema-conversion.md"
    row = _flat(lang, page.read_text(encoding="utf-8"))
    assert _has(lang, row, "`WHERE flag`") and _has(lang, row, _WRITES_IT[lang]), lang
    assert not _has(lang, row, _STILL_BOOLEAN[lang]), lang
    # The claim behind it: with Schema Conversion's edit making flag a smallint, the Query
    # Converter writes WHERE flag as flag <> 0 (without the edit it is a boolean, left as is).
    from dsql_migrator.ui.query_playground import query_column_types

    edit = "CREATE TABLE shop.t (id integer NOT NULL, flag smallint, PRIMARY KEY (id));"
    edited = QueryConverter(
        source_type=MYSQL, column_types=query_column_types(_TABLES, {"shop.t": edit})
    ).convert("SELECT id FROM t WHERE flag")
    assert (edited.converted_sql, edited.classification) == ("SELECT id FROM t WHERE flag <> 0", AUTO)
    result = _convert(MYSQL, "SELECT id FROM t WHERE flag")
    assert (result.converted_sql, result.classification) == ("SELECT id FROM t WHERE flag", AUTO)


# 9.1's sentence on a TINYINT(1) says it is left as it is unless Schema Conversion changed its
# type, which the Query Converter reads (v0.1.597; the claim is checked by the 2.3 row's test).
_UNLESS_CHANGED = {
    "en": "If you changed its type in Schema Conversion, it is read as the new type.",
    "ko": "그대로 둡니다. Schema Conversion에서 타입을 바꿨다면 바꾼 타입으로 읽습니다.",
    "ja": "Schema Conversion で型を変更した場合は、変更後の型として扱います。",
}


@pytest.mark.parametrize("lang", LANGS)
def test_9_1_says_a_tinyint_changed_in_schema_conversion_is_read_as_its_new_type(lang: str) -> None:
    assert _has(lang, _section_91(lang), _UNLESS_CHANGED[lang]), lang


# The manual's index row for chapter 9, 2.3's "Check your application's queries" and 7.4 said
# the Query Converter converts a MySQL query, as chapter 9 itself did before: it converts a
# query from the source, MySQL or PostgreSQL (step 11 review).
_MYSQL_ONLY = {"en": ["MySQL query"], "ko": ["MySQL 쿼리"], "ja": ["MySQL クエリ", "MySQL のクエリ"]}
_FROM_THE_SOURCE = {
    "en": {
        "README.md": "convert a single query from your source to Aurora DSQL",
        "02-evaluation-and-schema-conversion.md": "To convert a query from your source,",
        "07-performance-and-tuning.md": "converts a query from your source,",
    },
    "ko": {
        "README.md": "소스의 쿼리 하나를 Aurora DSQL로 변환하고",
        "02-evaluation-and-schema-conversion.md": "소스의 쿼리를 변환하거나",
        "07-performance-and-tuning.md": "소스의 쿼리를 변환하고",
    },
    "ja": {
        "README.md": "ソースのクエリを 1 つずつ Aurora DSQL 向けに変換し",
        "02-evaluation-and-schema-conversion.md": "ソースのクエリを変換したり、",
        "07-performance-and-tuning.md": "ソースのクエリを変換し、",
    },
}


@pytest.mark.parametrize("lang", LANGS)
def test_no_manual_page_says_the_query_converter_converts_a_mysql_query(lang: str) -> None:
    for page, phrase in _FROM_THE_SOURCE[lang].items():
        assert _has(lang, _page(lang, page), phrase), (lang, page)
    stale = [
        (md.name, phrase)
        for md in sorted((MANUAL_DIR / lang).glob("*.md"))
        for phrase in _MYSQL_ONLY[lang]
        if _has(lang, _flat(lang, md.read_text(encoding="utf-8")), phrase)
    ]
    assert stale == [], lang
