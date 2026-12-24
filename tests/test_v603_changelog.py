# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.603 changelog entries (en, ko, ja) say what the deploy command does.

The entry's shape, then its facts, each next to the code it states. The command's behavior is
tested in test_app_deploy; what the guides say of it in test_docs_deploy_command.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

from dsql_migrator.cli.main import build_parser
from dsql_migrator.core import s3_provision

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}
_HEADINGS = {
    "en": ("Added", "Changed", "Known issues", "Documentation", "Upgrade notes"),
    "ko": ("추가", "변경", "알려진 문제", "문서", "업그레이드 참고"),
    "ja": ("追加", "変更", "既知の問題", "ドキュメント", "アップグレードの注意"),
}
_ADDED, _CHANGED, _KNOWN, _DOCS, _UPGRADE = range(5)
_TESTED_LIVE = {"en": "**Tested live:**", "ko": "**실환경 테스트:**", "ja": "**実環境でのテスト:**"}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.603\n", 1)[1].split("## v0.1.602\n", 1)[0]


def _lines(language: str, index: int) -> "list[str]":
    heading = _HEADINGS[language][index]
    section = _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]
    return [line for line in section.splitlines() if line.strip()]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_is_on_top_with_its_sections_in_order(language: str) -> None:
    versions = re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)
    assert versions[:2] == ["v0.1.603", "v0.1.602"], language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_pyprojects_version() -> None:
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "0.1.603"


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 540


@pytest.mark.parametrize("language", LANGUAGES)
def test_each_bullet_is_one_line_and_the_sections_match(language: str) -> None:
    for index in range(5):
        lines = _lines(language, index)
        assert len(lines) == len(_lines("en", index)), (language, index)
        assert all(line.startswith("- **") for line in lines), (language, index)
    assert _lines(language, _CHANGED)[-1].startswith(f"- {_TESTED_LIVE[language]}"), language


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_command_and_option_it_names_exists(language: str) -> None:
    parser = build_parser()
    commands = next(a.choices for a in parser._actions if isinstance(a.choices, dict))
    assert {"deploy", "status", "destroy"} <= set(commands), language
    options = {o for a in commands["deploy"]._actions for o in a.option_strings}
    named = set(re.findall(r"`(--[a-z-]+)", _entry(language)))
    assert {"--dry-run", "--target", "--public", "--config", "--yes"} == named, language
    assert named <= options, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_shorter_update_needs_the_new_template(language: str) -> None:
    template = (_ROOT / "deploy" / "cloudformation.yaml").read_text(encoding="utf-8")
    assert re.search(
        r'deregistration_delay\.timeout_seconds\n\s+Value: "10"', template
    )
    assert "`deploy`" in _lines(language, _UPGRADE)[1], language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_sink_plugin_is_unchanged(language: str) -> None:
    assert "v60" in _lines(language, _UPGRADE)[2] and "v0.1.602" in _lines(language, _UPGRADE)[3]
    assert int(s3_provision.PLUGIN_VERSION[1:]) >= 60
