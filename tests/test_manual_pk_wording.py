# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.595 D2: the primary key is this tool's requirement, not Aurora DSQL's.

Aurora DSQL can create a table without a primary key (verified live; the
``NO_PRIMARY_KEY`` finding and FAQ Q21 already say so). The tool needs one because Full
Load pages each table by it and CDC applies changes by key. Chapters 0, 3 and 6 said
Aurora DSQL requires one too, and so did a few source comments and the Schema
Conversion tree's PK legend.

Fact pins over the flattened text (ja's has no spaces), so a re-wrap does not break them.
"""

from __future__ import annotations

import re

import pytest

from tests.test_g25_docs import LANGS, MANUAL, ROOT, _flat, _has, _page

_PAGES = ("00-before-you-begin.md", "03-full-load.md", "06-limitations.md")

# What chapters 0, 3 and 6 said before: Aurora DSQL requires (or distributes data by) a PK.
_OLD = {
    "en": ("because DSQL requires a PK too", "DSQL distributes data by primary key",
           "A primary key is required (`NO_PRIMARY_KEY`)"),
    "ko": ("DSQL도 PK를 요구", "DSQL은 PK로 데이터를 분산", "기본 키가 필요합니다(`NO_PRIMARY_KEY`)"),
    "ja": ("DSQL も PK を要求", "DSQL は主キーでデータを分散", "主キーが必須です (`NO_PRIMARY_KEY`)"),
}
_CAN_CREATE = {
    "en": "can create a table without one",
    "ko": "기본 키 없는 테이블도 만들 수",
    "ja": "主キーのないテーブルも作成できます",
}
_TOOLS_REQUIREMENT = {
    "en": "this tool's requirement",
    "ko": "이 도구의 요구 사항",
    "ja": "このツールの要件",
}


def _limits_row(lang: str) -> str:
    """Chapter 6's ``NO_PRIMARY_KEY`` row, flattened."""
    text = (MANUAL / lang / "06-limitations.md").read_text(encoding="utf-8")
    (row,) = [line for line in text.splitlines()
              if line.startswith("| ") and "(`NO_PRIMARY_KEY`)" in line.split("|")[1]]
    return _flat(lang, row)


@pytest.mark.parametrize("lang", LANGS)
def test_chapters_0_3_and_6_no_longer_say_aurora_dsql_requires_a_primary_key(lang) -> None:
    # FAILS WITHOUT THE FIX: each of the three pages said Aurora DSQL needs the key.
    for page in _PAGES:
        text = _page(lang, page)
        for old in _OLD[lang]:
            assert not _has(lang, text, old), (lang, page, old)


@pytest.mark.parametrize("lang", LANGS)
def test_chapters_0_and_3_say_aurora_dsql_can_create_a_table_without_one(lang) -> None:
    # FAILS WITHOUT THE FIX: neither page said so.
    for page in ("00-before-you-begin.md", "03-full-load.md"):
        assert _has(lang, _page(lang, page), _CAN_CREATE[lang]), (lang, page)


@pytest.mark.parametrize("lang", LANGS)
def test_the_limits_row_names_the_key_as_the_tools_requirement(lang) -> None:
    # FAILS WITHOUT THE FIX: the row sat under the "Aurora DSQL" column as "A primary key is
    # required". It stays the first row of the blocking table, so its place does not move.
    row = _limits_row(lang)
    left = row.split("|")[1]
    assert _has(lang, left, _TOOLS_REQUIREMENT[lang]), lang
    assert _has(lang, left, _CAN_CREATE[lang]), lang
    text = (MANUAL / lang / "06-limitations.md").read_text(encoding="utf-8")
    table = text.split("|---|---|", 1)[1]
    first = next(line for line in table.splitlines() if line.startswith("| "))
    assert "(`NO_PRIMARY_KEY`)" in first, lang


def test_no_source_file_says_aurora_dsql_requires_a_primary_key() -> None:
    # FAILS WITHOUT THE FIX: assessor.py, target_introspector.py, the Full Load table
    # picker and the Schema Conversion tree said so (the tool requires it, not Aurora DSQL),
    # and the Schema Conversion tree's legend read "No primary key (required for Aurora
    # DSQL)" (the passive form). "required to migrate to Aurora DSQL" is right and passes.
    claim = re.compile(
        r"DSQL\s+(?:always\s+)?(?:requires|needs)\s+(?:a\s+)?(?:PK|primary\s+key)"
        r"|(?:PK|primary\s+key)[^.]{0,40}?(?:required|needed)\s+(?:for|by)\s+(?:Aurora\s+)?DSQL",
        re.I,
    )
    hits = []
    for path in sorted((ROOT / "src").rglob("*.py")):
        source = re.sub(r"\s*\n\s*#?\s*", " ", path.read_text(encoding="utf-8"))
        hits += [f"{path.relative_to(ROOT)}: {m.group(0)}" for m in claim.finditer(source)]
    assert hits == []


# Chapter 6.1's intro sentence and the exception it now makes for the first row.
_LIMITS_INTRO = {
    "en": ("Aurora DSQL does not support, or caps, the items below",
           "except the first: the primary key is this tool's own requirement"),
    "ko": ("아래는 Aurora DSQL이 지원하지 않거나 상한을 두는 항목입니다",
           "첫 항목인 기본 키는 이 도구의 요구 사항입니다"),
    "ja": (
        "以下は、Aurora DSQL がサポートしていない項目と、上限を設けている項目です",
        "最初に挙げる主キーは、このツール独自の要件です",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_limits_intro_says_the_first_row_is_the_tools_requirement(lang) -> None:
    # FAILS WITHOUT THE FIX: the sentence above the table said every row below is something
    # Aurora DSQL does not support or caps, and the first row then said it does support it.
    text = _page(lang, "06-limitations.md")
    intro, exception = (_flat(lang, phrase) for phrase in _LIMITS_INTRO[lang])
    start = text.index(intro)
    before_table = text[start:text.index("|---|---|", start)]
    assert exception in before_table, lang
