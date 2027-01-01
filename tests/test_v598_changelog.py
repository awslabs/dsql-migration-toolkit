# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.598 changelog entries (en, ko, ja) say what the lockfile and the code do.

Each pin on the entry's text sits next to a test of the fact it states, so a later change to
the dependencies fails here rather than leaving the entry wrong.

* The entry sits directly below v0.1.599's (it was the top one, and pyproject's version,
  until v0.1.599 was released), it has its three headings in order,
  its summary is one sentence, each bullet is one line with a bold headline, and the English
  entry stays within 260 words.
* Security: docutils is locked at 0.23.2 (the advisories' fixed release is 0.23.1) and no
  first-party code renders reStructuredText; orjson is not in the lockfile at all, because an
  override in pyproject gives it a marker no supported Python meets, and NiceGUI's own json
  module falls back to Python's json when orjson cannot be imported.
* Known issues: one Still line naming v0.1.597.
* Upgrade notes: the app stack takes an image-only update (a single EC2 host runs a release
  only when launched from it); NiceGUI's own metadata still requires orjson, so a pip install
  pulls it in; going back to v0.1.597 brings orjson back.
"""

from __future__ import annotations

import importlib.metadata
import importlib.util
import re
from pathlib import Path

import pytest
import yaml

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}

_HEADINGS = {
    "en": ("Security", "Known issues", "Upgrade notes"),
    "ko": ("보안", "알려진 문제", "업그레이드 참고"),
    "ja": ("セキュリティ", "既知の問題", "アップグレードの注意"),
}
_SECURITY, _KNOWN, _UPGRADE = range(3)

_DOCUTILS_ADVISORIES = ("GHSA-v94f-35v7-v735", "GHSA-c3cf-rq9c-2hg9")
_ORJSON_ADVISORIES = ("GHSA-x24x-6cph-g679", "GHSA-8w9h-qcf8-jg86", "GHSA-xx49-6mph-j9xm")


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.598\n", 1)[1].split("## v0.1.597\n", 1)[0]


def _section(language: str, index: int) -> str:
    heading = _HEADINGS[language][index]
    return _entry(language).split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


def _lock_packages() -> "dict[str, str]":
    lock = tomllib.loads((_ROOT / "uv.lock").read_text(encoding="utf-8"))
    return {package["name"]: package["version"] for package in lock["package"]}


def _pyproject() -> dict:
    return tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))


# -- 0. The entry ---------------------------------------------------------------------------


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_sits_directly_below_v0_1_599_with_its_sections_in_order(
    language: str,
) -> None:
    versions = _versions(language)
    assert versions.index("v0.1.598") == versions.index("v0.1.599") + 1, language
    headings = re.findall(r"^### (.+)$", _entry(language), re.MULTILINE)
    assert headings == list(_HEADINGS[language]), language


def test_the_entry_is_released_and_sits_directly_below_v0_1_599() -> None:
    # pyproject has moved past it, and the entry above it is v0.1.599's.
    assert _pyproject()["project"]["version"] != "0.1.598"
    assert _versions("en").index("v0.1.599") == _versions("en").index("v0.1.598") - 1


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_summary_is_one_sentence_naming_both_packages(language: str) -> None:
    summary = _entry(language).split("\n### ", 1)[0].strip()
    stop = "。" if language == "ja" else ". "
    assert "\n" not in summary and summary.endswith(stop.strip()), language
    assert f"{summary} ".count(stop) == 1, language
    assert "docutils" in summary and "orjson" in summary, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_each_bullet_is_one_line_with_a_bold_headline(language: str) -> None:
    for index in range(3):
        lines = [line for line in _section(language, index).splitlines() if line.strip()]
        assert lines, (language, index)
        for line in lines:
            assert line.startswith("- **") and line.count("**") >= 2, (language, line)


def test_the_english_entry_stays_within_its_word_budget() -> None:
    assert len(_entry("en").split()) <= 260


# -- 1. Security: docutils ------------------------------------------------------------------


def test_docutils_is_locked_at_the_fixed_release() -> None:
    version = tuple(int(part) for part in _lock_packages()["docutils"].split("."))
    assert version >= (0, 23, 1)
    assert version == (0, 23, 2)


def test_no_first_party_code_renders_restructured_text() -> None:
    for path in (_ROOT / "src").rglob("*.py"):
        source = path.read_text(encoding="utf-8")
        assert "restructured_text" not in source and "docutils" not in source, path


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_docutils_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _SECURITY), "docutils")
    assert "0.23.2" in bullet and "reStructuredText" in bullet, language
    for advisory in _DOCUTILS_ADVISORIES:
        assert advisory in bullet, (language, advisory)


# -- 2. Security: orjson --------------------------------------------------------------------


def test_orjson_is_not_in_the_lockfile() -> None:
    assert "orjson" not in _lock_packages()


def test_the_override_gives_orjson_a_marker_no_supported_python_meets() -> None:
    project = _pyproject()
    (override,) = [
        entry
        for entry in project["tool"]["uv"]["override-dependencies"]
        if entry.split(";", 1)[0].strip() == "orjson"
    ]
    assert override.split(";", 1)[1].strip() == "python_version < '3'"
    assert project["project"]["requires-python"] == ">=3.10"


def test_nicegui_falls_back_to_pythons_json_without_orjson() -> None:
    spec = importlib.util.find_spec("nicegui")
    assert spec is not None and spec.origin is not None
    init = (Path(spec.origin).parent / "json" / "__init__.py").read_text(encoding="utf-8")
    assert "from .orjson_wrapper import" in init
    assert "except ImportError:" in init and "from .builtin_wrapper import" in init
    if importlib.util.find_spec("orjson") is None:  # the uv-synced environment
        import nicegui.json

        assert nicegui.json.dumps.__module__ == "nicegui.json.builtin_wrapper"


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_orjson_bullet(language: str) -> None:
    bullet = _bullet(_section(language, _SECURITY), "GHSA-x24x-6cph-g679")
    assert "orjson" in bullet and "NiceGUI" in bullet and "`json`" in bullet, language
    assert "3.13.0" in bullet, language
    for advisory in _ORJSON_ADVISORIES:
        assert advisory in bullet, (language, advisory)


# -- 3. Known issues ------------------------------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_known_issues_are_one_still_line_naming_v0_1_597(language: str) -> None:
    lines = [line for line in _section(language, _KNOWN).splitlines() if line.strip()]
    assert len(lines) == 1 and "v0.1.597" in lines[0], language


# -- 4. Upgrade notes -----------------------------------------------------------------------


_EC2_HOST = {
    "en": "a single EC2 host runs it only when launched from it",
    "ko": "단일 EC2 호스트는 이 릴리스로 시작했을 때만 이 릴리스를 실행합니다",
    "ja": "単一 EC2 ホストでこのリリースが動くのは、このリリースで起動したときだけです",
}


def test_an_ec2_host_clones_its_code_at_first_boot_only() -> None:
    template = yaml.safe_load(
        (_ROOT / "deploy" / "cloudformation-ec2.yaml").read_text(encoding="utf-8")
    )
    host = template["Resources"]["AppHost"]["Properties"]
    assert "git clone --depth 1 --branch ${SourceRepoRef}" in (
        host["UserData"]["Fn::Base64"]["Fn::Sub"]
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_app_stack_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "IAM")
    assert _EC2_HOST[language] in note and "CDC" in note, language


def test_nicegui_itself_still_requires_orjson() -> None:
    requires = importlib.metadata.requires("nicegui") or []
    assert any(re.match(r"orjson\b", requirement) for requirement in requires)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_pip_note(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "`pip uninstall orjson`")
    assert "`uv`" in note and "NiceGUI" in note, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rollback_note_names_v0_1_597(language: str) -> None:
    note = _bullet(_section(language, _UPGRADE), "v0.1.597")
    assert "orjson" in note, language


# -- 5. Tested live -------------------------------------------------------------------------


_TESTED_LIVE = {"en": "**Tested live:**", "ko": "**실환경 테스트:**", "ja": "**実環境でのテスト:**"}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_tested_live_line_ends_the_security_section(language: str) -> None:
    lines = [line for line in _section(language, _SECURITY).splitlines() if line.strip()]
    assert lines[-1].startswith(f"- {_TESTED_LIVE[language]}"), language
    for name in ("MySQL 8.0", "PostgreSQL 16", "Decimal", "UUID", "NaN", "JSON"):
        assert name in lines[-1], (language, name)
