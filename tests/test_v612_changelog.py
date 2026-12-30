# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.612 changelog entries (en, ko, ja). What they say is tested in the tests of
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
    return _text(language).split("## v0.1.612\n", 1)[1].split("## v0.1.611\n", 1)[0]


def _bullets(language: str) -> "list[list[str]]":
    return [section.split("\n- **")[1:] for section in _entry(language).split("\n### ")[1:]]


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_entry_is_on_top_and_the_languages_match(language: str) -> None:
    assert _versions(language)[:2] == ["v0.1.612", "v0.1.611"]
    assert [len(section) for section in _bullets(language)] == [7, 3, 2, 4]
    # The same bullets need the new CDC plugins in each language.
    needs_v63 = [["v63" in bullet for bullet in section] for section in _bullets(language)]
    assert needs_v63 == [["v63" in bullet for bullet in section] for section in _bullets("en")]


def test_the_entry_on_top_is_pyprojects_version() -> None:
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert _versions("en")[0] == f"v{pyproject['project']['version']}"


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_upgrade_notes_cover_the_plugins_the_reload_and_an_older_image(language: str) -> None:
    app_note, cdc_note, _, image_note = _bullets(language)[-1]
    assert "`money`" in cdc_note and "Evaluation" in cdc_note
    assert "v0.1.608" in app_note
    assert "Delete CDC infrastructure" in cdc_note and "v63" in cdc_note
    assert ("v63", None) in cdc.SINK_PLUGIN_BUMPS
    assert "v0.1.612" in image_note and "Stop CDC" in image_note


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_known_issue_of_v0_1_611_stays_in_its_own_entry(language: str) -> None:
    old = _text(language).split("## v0.1.611\n", 1)[1].split("## v0.1.610\n", 1)[0]
    assert "`Jan 2, 2024`" in old
    assert "`Jan 2, 2024`" in _entry(language) and "v0.1.611" in _entry(language)
