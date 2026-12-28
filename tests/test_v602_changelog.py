# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.602 changelog entries (en, ko, ja) say what the code does.

The entry's shape, then its facts: each pin on the text sits next to a test of what it states,
so a later change to the code fails here rather than leaving the entry wrong. The behavior
itself is tested in the other test_v602_* modules.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.models import Classification, SourceType
from dsql_migrator.core.pg_names import pg_stored_name
from dsql_migrator.core.query_converter import QueryConverter

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}
_HEADINGS = {
    "en": ("Fixed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("수정", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("修正", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_FIXED, _KNOWN, _DOCS, _UPGRADE = range(4)
_TESTED_LIVE = {"en": "**Tested live:**", "ko": "**실환경 테스트:**", "ja": "**実環境でのテスト:**"}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.602\n", 1)[1].split("## v0.1.601\n", 1)[0]


def _lines(language: str, index: int) -> "list[str]":
    heading = _HEADINGS[language][index]
    section = _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]
    return [line for line in section.splitlines() if line.strip()]


def _mysql(sql: str):
    return QueryConverter(source_type=SourceType.MYSQL).convert(sql)


# -- The entry ------------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_603_with_its_sections_in_order(language: str) -> None:
    versions = re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)
    assert versions.index("v0.1.602") == versions.index("v0.1.603") + 1, language
    assert versions.index("v0.1.601") == versions.index("v0.1.602") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence_and_each_bullet_one_line(language: str) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and f"{summary} ".count(stop) == 1, language
    for index in range(4):
        for line in _lines(language, index):
            assert line.startswith("- **") and line.count("**") >= 2, (language, line)


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 540


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_sections_match_across_languages(language: str) -> None:
    for index in range(4):
        assert len(_lines(language, index)) == len(_lines("en", index)), (language, index)
    fixed = _lines(language, _FIXED)
    assert fixed[-1].startswith(f"- {_TESTED_LIVE[language]}"), language
    assert all(_TESTED_LIVE[language] not in line for line in fixed[:-1]), language


# -- What it states -------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_query_converter_lines(language: str) -> None:
    fixed = "\n".join(_lines(language, _FIXED))
    assert "Review needed" in fixed and "`DISCARD`" in fixed, language
    routine = _mysql("CREATE PROCEDURE p() BEGIN SELECT 1; SELECT 2; END")
    assert routine.classification is Classification.MANUAL
    assert "SELECT 1" in routine.converted_sql and "SELECT 2" in routine.converted_sql
    assert _mysql("SELECT 1 << 40").converted_sql == "SELECT CAST(1 AS BIGINT) << 40"
    assert _mysql("SELECT ~0").warnings


@pytest.mark.parametrize("language", LANGUAGES)
def test_long_column_names_load_and_cdc_still_refuses_them(language: str) -> None:
    assert "63" in _lines(language, _FIXED)[2] and "63" in _lines(language, _KNOWN)[0], language
    assert len(pg_stored_name("c" * 64)) == 63


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_upgrade_notes_say_who_needs_the_new_sink_plugin(language: str) -> None:
    lines = _lines(language, _UPGRADE)
    assert "IAM" in lines[0], language
    assert "v58" in lines[1] and "v59" in lines[1] and "v60" in lines[1], language
    assert "Delete CDC infrastructure" in lines[1], language
    assert "`inet`" in lines[2] and "Drop & reload" in lines[2], language
    assert "v0.1.601" in lines[3], language
    assert int(s3_provision.PLUGIN_VERSION[1:]) >= 60
    # v0.1.602 bundled v60: for MySQL it changed only dead-letter text (v61, later, changed
    # what the sink writes from both).
    for plugin in ("v58", "v59"):
        assert cdc.dead_letter_changes_since(plugin, "v60")
    assert "v60" in cdc.POSTGRES_WRITE_BUMPS
    assert cdc.plugin_writes_inet_netmask("v60") and not cdc.plugin_writes_inet_netmask("v59")


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_says_the_limits_that_stay(language: str) -> None:
    line = _lines(language, _KNOWN)[-1]
    assert "`24:00`" in line and "§2.3" in line and "§9.1" in line, language
    manual = _ROOT / "docs" / "manual" / language
    assert "24:00:00" in (manual / "02-evaluation-and-schema-conversion.md").read_text("utf-8")
    assert "strasse" in (manual / "09-query-validation.md").read_text("utf-8")
