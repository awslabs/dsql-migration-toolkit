# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The manual quotes the messages of 0.1.612 as the screens show them, in every language, and
its list of changed types that CDC writes differently is the prerequisite check's."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core.key_rounding import rounded_keys
from dsql_migrator.core.models import ColumnDef, TableDef
from dsql_migrator.core.prerequisites import check_rounded_key
from dsql_migrator.core.prerequisites_postgres import altered_columns_of

_ROOT = Path(__file__).resolve().parents[1]
_MANUAL = _ROOT / "docs" / "manual"
_START = {
    "en": "### Other Start CDC messages",
    "ko": "### 그 밖의 Start CDC 메시지",
    "ja": "### そのほかの Start CDC のメッセージ",
}
_KEYS = {
    "en": "### Primary keys whose new type keeps less",
    "ko": "### 새 타입에 값이 다 담기지 않는 기본 키",
    "ja": "### 新しい型に値が収まりきらない主キー",
}
_FORMS = {
    "en": "### Columns that CDC writes differently from Full Load",
    "ko": "### CDC가 Full Load와 다르게 쓰는 컬럼",
    "ja": "### CDC が Full Load と異なる形で書き込む列",
}


def _section(lang: str, chapter: str, heading: str) -> str:
    text = next((_MANUAL / lang).glob(f"{chapter}-*.md")).read_text(encoding="utf-8")
    after = text.split(f"\n{heading}\n", 1)[1]
    return re.split(r"\n#{2,3} ", after, maxsplit=1)[0]


def _rows(section: str) -> "list[list[str]]":
    rows = [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in section.splitlines() if line.startswith("| ")
    ]
    return rows[1:]


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_the_start_cdc_messages_are_the_ones_the_screen_shows(lang) -> None:
    source = (_ROOT / "src/dsql_migrator/ui/data_migration/_cdc_ui.py").read_text(encoding="utf-8")
    quoted = [re.search(r"\*(.+?)\*", row[0])[1] for row in _rows(_section(lang, "04", _START[lang]))]
    assert len(quoted) == 4
    for message in quoted:
        assert f'"{message}"' in source, message


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_the_key_section_names_the_check_and_only_types_that_keep_less(lang) -> None:
    section = _section(lang, "06", _KEYS[lang])
    table = TableDef(
        name="shop.orders",
        columns=[ColumnDef(name="at", mysql_type="datetime", nullable=False)],
        primary_key=["at"],
    )
    check = check_rounded_key(table, 'CREATE TABLE "orders" ("at" date PRIMARY KEY)')
    assert f"*{check.title}*" in section
    pairs = [
        ("datetime(6)", "timestamp(0)"), ("timestamp with time zone", "date"),
        ("time(6)", "time(0)"), ("int", "real"), ("numeric(20,4)", "real"),
        ("double precision", "real"), ("float", "numeric(10,2)"), ("real", "numeric(10,2)"),
    ]
    for source_type, target_type in pairs:
        table = TableDef(
            name="t", columns=[ColumnDef(name="k", mysql_type=source_type, nullable=False)],
            primary_key=["k"],
        )
        ddl = f'CREATE TABLE "t" ("k" {target_type} PRIMARY KEY)'
        assert rounded_keys(table, ddl), (source_type, target_type)
    assert len(_rows(section)) == 4


@pytest.mark.parametrize("lang", ["en", "ko", "ja"])
def test_the_changed_types_are_the_ones_the_check_still_reports(lang) -> None:
    rows = _rows(_section(lang, "06", _FORMS[lang]))
    named = " ".join(row[0] for row in rows)

    def reported(declared: str, target: str, base: "str | None" = None) -> bool:
        column = ColumnDef(
            name="v", mysql_type=declared, nullable=True,
            **({"type_kind": "domain", "base_type": base} if base else {}),
        )
        table = TableDef(name="public.t", columns=[column], primary_key=[])
        return bool(altered_columns_of(table, f'CREATE TABLE "t" ("v" {target})'))

    assert len(rows) == 5
    for word, args in {
        "`money`": ("money", "text"),
        "`time with time zone`": ("time with time zone", "text"),
        "`interval`": ("interval", "time"),
        "`hstore`": ("public.tags", "text", "hstore"),
    }.items():
        assert word in named and reported(*args), word
    assert reported("integer[]", "text")
    for word, args in {
        "`numeric`": ("numeric", "text"),
        "`bit varying(n)`": ("bit varying(8)", "text"),
        "`bit(1)`": ("public.flag", "text", "bit(1)"),
        "`char(n)`": ("public.code", "text", "character(4)"),
    }.items():
        assert word not in named and not reported(*args), word
