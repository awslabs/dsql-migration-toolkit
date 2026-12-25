# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.604 changelog entries (en, ko, ja): their shape, and the names they rely on.

What they say of Require TLS is tested in test_require_tls.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

from dsql_migrator.core import s3_provision

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}
_HEADINGS = {
    "en": ["Added", "Fixed", "Upgrade notes"],
    "ko": ["추가", "수정", "업그레이드 참고"],
    "ja": ["追加", "修正", "アップグレードの注意"],
}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.604\n", 1)[1].split("## v0.1.603\n", 1)[0]


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_is_on_top_and_the_languages_match(language: str) -> None:
    versions = re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)
    assert versions[:2] == ["v0.1.604", "v0.1.603"]
    assert re.findall(r"^### (.+)$", _entry(language), re.MULTILINE) == _HEADINGS[language]

    def bullets(lang: str) -> "list[int]":
        sections = _entry(lang).split("\n### ")[1:]
        return [section.count("\n- **") for section in sections]

    assert bullets(language) == bullets("en")
    for name in ("Require TLS", "`DB_REQUIRE_TLS=true`", "Start CDC", "v60"):
        assert name in _entry(language), (language, name)


def test_the_entry_is_pyprojects_version_and_keeps_the_sink_plugin() -> None:
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "0.1.604"
    assert int(s3_provision.PLUGIN_VERSION[1:]) >= 60


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_names_the_switch_and_its_env_key(language: str) -> None:
    manual = _ROOT / "docs" / "manual" / language
    setup = (manual / "01-setup.md").read_text(encoding="utf-8")
    assert "| **Require TLS** |" in setup and "`DB_REQUIRE_TLS`" in setup
    assert "**Require TLS**" in (manual / "11-customer-faq.md").read_text(encoding="utf-8")
