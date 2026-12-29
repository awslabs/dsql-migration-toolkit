# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.611 changelog entries (en, ko, ja). What they say is tested in the tests of
each fix."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import pytest

from dsql_migrator.core import cdc

_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.611\n", 1)[1].split("## v0.1.610\n", 1)[0]


def _bullets(language: str) -> "list[list[str]]":
    return [section.split("\n- **")[1:] for section in _entry(language).split("\n### ")[1:]]


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_entry_is_on_top_and_the_languages_match(language: str) -> None:
    assert _versions(language)[:2] == ["v0.1.611", "v0.1.610"]
    assert [len(section) for section in _bullets(language)] == [15, 3, 2, 5]
    # The same bullets need the new sink plugin in each language.
    needs_v62 = [["v62" in bullet for bullet in section] for section in _bullets(language)]
    assert needs_v62 == [["v62" in bullet for bullet in section] for section in _bullets("en")]


def test_the_entry_on_top_is_pyprojects_version() -> None:
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert _versions("en")[0] == f"v{pyproject['project']['version']}"


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_upgrade_notes_cover_the_float_values_and_the_sink_plugin(language: str) -> None:
    float_note, float_key, real_note, app_note, cdc_note = _bullets(language)[-1]
    assert "CAST(CAST(f AS CHAR) AS FLOAT) <> f" in float_note and "Drop & reload" in float_note
    # An append does not find the rows of an earlier version, whose keys lost digits.
    assert all(text in float_key for text in ("`FLOAT`", "Drop & reload", "Retry unfinished tables"))
    assert "`double precision`" in real_note and "0.10000000149011612" in real_note
    assert "v0.1.608" in app_note
    assert "Delete CDC infrastructure" in cdc_note and ("v62", None) in cdc.SINK_PLUGIN_BUMPS


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_known_issue_of_v0_1_607_stays_in_its_own_entry(language: str) -> None:
    old = _text(language).split("## v0.1.607\n", 1)[1].split("## v0.1.606\n", 1)[0]
    assert "`007`" in old and "`hstore`" in old
    assert "`007`" in _entry(language) and "v0.1.607" in _entry(language)
