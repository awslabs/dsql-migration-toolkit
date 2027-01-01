# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.613 changelog entries (en, ko, ja) and what the manual and the deployment guide say
of a source password from AWS Secrets Manager. What they say is tested in the tests of the
fix."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core import cdc
from dsql_migrator.ui.data_migration._cdc_source_check import _NOT_IN_A_URL

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}
_DEPLOYMENT = {"en": "DEPLOYMENT.md", "ko": "DEPLOYMENT.ko.md", "ja": "DEPLOYMENT.ja.md"}
_NEEDS = ("`secretsmanager:GetSecretValue`", "`rds:DescribeDBInstances`", "`rds:DescribeDBClusters`")


def _text(language: str) -> str:
    return (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")


def _versions(language: str) -> "list[str]":
    return re.findall(r"^## (v\d+\.\d+\.\d+)$", _text(language), re.MULTILINE)


def _entry(language: str) -> str:
    return _text(language).split("## v0.1.613\n", 1)[1].split("## v0.1.612\n", 1)[0]


def _bullets(language: str) -> "list[list[str]]":
    return [section.split("\n- **")[1:] for section in _entry(language).split("\n### ")[1:]]


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_entry_is_in_its_place_and_the_languages_match(language: str) -> None:
    versions = _versions(language)
    assert versions[versions.index("v0.1.613") + 1] == "v0.1.612"
    assert [len(section) for section in _bullets(language)] == [3, 1, 5]


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_entry_on_top_is_pyprojects_version(language: str) -> None:
    pyproject = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert _versions(language)[0] == f"v{pyproject['project']['version']}"


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_upgrade_notes_say_who_has_something_to_do(language: str) -> None:
    app, other_source, local_run, network, plugins = _bullets(language)[-1]
    assert "v0.1.608" in app
    assert "RDS Proxy" in other_source and "Aurora" in other_source
    assert all(name in local_run for name in _NEEDS[1:])
    assert "`rds`" in network
    assert "v63" in plugins and ("v63", None) in cdc.SINK_PLUGIN_BUMPS
    # Start CDC checks the host of infrastructure that an earlier version deployed.
    assert "Start CDC" in plugins and "**Delete CDC infrastructure**" in plugins


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_texts_name_each_character_that_cdc_refuses_in_a_database_name(language: str) -> None:
    limits = _ROOT / "docs" / "manual" / language / "06-limitations.md"
    row = next(line for line in limits.read_text(encoding="utf-8").splitlines()
               if "*CDC cannot read a PostgreSQL" in line)
    for text in (row, _bullets(language)[0][2]):
        assert set(re.findall(r"`(\W)`", text)) == set(_NOT_IN_A_URL)


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_manual_names_the_permissions_and_what_other_sources_do(language: str) -> None:
    manual = _ROOT / "docs" / "manual" / language
    setup = (manual / "01-setup.md").read_text(encoding="utf-8")
    faq = (manual / "11-customer-faq.md").read_text(encoding="utf-8")
    for page in (setup, faq):
        row = next(line for line in page.splitlines() if line.startswith("|") and _NEEDS[0] in line)
        assert all(name in row for name in _NEEDS), row
    rule = next(part for part in setup.split("\n\n") if "`SourceSecretArn`" in part)
    assert "`localhost`" in rule and "RDS Proxy" in rule
    assert ".rds.amazonaws.com" not in rule  # the name alone is not enough


@pytest.mark.parametrize("language", ("en", "ko", "ja"))
def test_the_deployment_guide_lists_the_rds_endpoint(language: str) -> None:
    guide = (_ROOT / "deploy" / _DEPLOYMENT[language]).read_text(encoding="utf-8")
    row = next(line for line in guide.splitlines() if line.startswith("|") and "ecr.dkr" in line)
    assert re.search(r"\brds\b", row.split("secretsmanager", 1)[1], re.ASCII), row
    reference = (_ROOT / "deploy" / _DEPLOYMENT[language].replace("DEPLOYMENT", "REFERENCE"))
    text = reference.read_text(encoding="utf-8")
    apis = re.findall(r"AWS APIs? ?[:(（][^)）]+[)）]", text)
    assert len(apis) == 2 and all("Secrets Manager" in part and "RDS" in part for part in apis)
    grants = next(part for part in text.split("\n  - **") if part.split(":**")[0] == {
        "en": "The source secret", "ko": "소스 시크릿", "ja": "ソースシークレット"}[language])
    assert all(name in grants for name in _NEEDS)
