# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.608 changelog entries (en, ko, ja). What they say is tested in the tests of
each fix."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.608\n", 1)[1].split("## v0.1.607\n", 1)[0]


def _bullets(language: str) -> "list[int]":
    return [section.count("\n- **") for section in _entry(language).split("\n### ")[1:]]


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_entry_follows_0_1_609_and_the_languages_match(language: str) -> None:
    versions = re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)
    assert versions.index("v0.1.608") == versions.index("v0.1.609") + 1
    assert versions.index("v0.1.607") == versions.index("v0.1.608") + 1
    assert _bullets(language) == _bullets("en") == [22, 5]


def test_the_entry_says_that_the_sink_plugin_stays() -> None:
    for language in _CHANGELOG:
        assert "v61" in _entry(language) and "BedrockModelArns" in _entry(language)
