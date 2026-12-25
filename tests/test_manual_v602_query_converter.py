"""What the manual says of the Query Converter's v0.1.602 changes, in each language, and that
the converter does it (the bit operators' sentences: tests/test_manual_v597.py)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.query_converter import QueryConverter

_MANUAL = Path(__file__).resolve().parents[1] / "docs" / "manual"
LANGS = ("en", "ko", "ja")

_CH9 = "09-query-validation.md"
_CH2 = "02-evaluation-and-schema-conversion.md"
# What each sentence must name, whatever its wording: (chapter, tokens in one paragraph).
_FACTS = [
    (_CH9, ("MySQL 5.7", "`WHERE v`", "0.4", "Evaluation")),
    (_CH9, ("`CREATE PROCEDURE`", "`CREATE EVENT`", "PL/pgSQL")),
    (_CH9, ("`BIGINT UNSIGNED`", "`DECIMAL`", "`FLOAT`", "`DOUBLE`")),
    (_CH9, ("9223372036854775808", "`BIGINT UNSIGNED`", "`DECIMAL`")),
    (_CH9, ("`REGEXP_LIKE(s, p, 'i')`", "`s ~* p`", "`Straße`", "`strasse`")),
    (_CH2, ("CI_COLLATION", "`RLIKE`", "`REGEXP_REPLACE`", "`REGEXP_LIKE`")),
]


def _paragraphs(lang: str, chapter: str) -> "list[str]":
    text = (_MANUAL / lang / chapter).read_text(encoding="utf-8")
    return [re.sub(r"\s*\n(?:> ?)?\s*", " ", block) for block in re.split(r"\n\s*\n", text)]


@pytest.mark.parametrize("lang", LANGS)
@pytest.mark.parametrize(("chapter", "tokens"), _FACTS, ids=[t[0] for _c, t in _FACTS])
def test_the_manual_names_the_fact(lang: str, chapter: str, tokens: "tuple[str, ...]") -> None:
    assert any(all(token in block for token in tokens) for block in _paragraphs(lang, chapter)), (lang, tokens)


def test_a_bit_operators_operand_is_cast_or_flagged_by_its_type() -> None:
    columns = [("shop.t", [("u", "bigint unsigned"), ("d", "decimal(20,0)"), ("r", "float"), ("f", "double")])]
    converter = QueryConverter(column_types=columns)
    for name in ("u", "d"):
        result = converter.convert(f"SELECT {name} & 1 FROM t")
        assert result.converted_sql == f"SELECT CAST({name} AS BIGINT) & 1 FROM t"
        assert result.classification is Classification.AUTO
    for name in ("r", "f"):
        result = converter.convert(f"SELECT {name} & 1 FROM t")
        assert result.converted_sql == f"SELECT {name} & 1 FROM t"
        assert result.classification is Classification.MANUAL


def test_a_mysql_57_fraction_is_flagged_and_an_80_one_is_not() -> None:
    columns = [("shop.t", [("id", "int"), ("v", "decimal(5,2)")])]
    grades = [
        QueryConverter(column_types=columns, server_settings={"version": version})
        .convert("SELECT id FROM t WHERE v").classification
        for version in ("5.7.44", "8.0.46")
    ]
    assert grades == [Classification.MANUAL, Classification.AUTO]


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE PROCEDURE p() BEGIN SELECT 1; END",
        "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM t",
    ],
)
def test_a_mysql_stored_program_is_flagged(sql: str) -> None:
    assert QueryConverter().convert(sql).classification is Classification.MANUAL


def test_a_postgresql_function_is_kept_as_written() -> None:
    sql = "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$"
    result = QueryConverter(source_type=SourceType.POSTGRES).convert(sql)
    assert result.converted_sql == sql and result.classification is Classification.AUTO


@pytest.mark.parametrize("operator", ["s REGEXP 'a'", "s RLIKE 'a'", "REGEXP_LIKE(s, 'a')"])
def test_a_mysql_regexp_becomes_the_case_sensitive_operator(operator: str) -> None:
    result = QueryConverter().convert(f"SELECT id FROM t WHERE {operator}")
    assert result.converted_sql == "SELECT id FROM t WHERE CAST(s AS TEXT) ~ 'a'"
