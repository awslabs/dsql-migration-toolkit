# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The guides describe CDC as this version deploys it: no Lambda function, and no Kafka access
or setting for it in the app."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SUFFIX = {"en": "", "ko": ".ko", "ja": ".ja"}
_LANGS = list(_SUFFIX)

# The section where the guides may still name what an older deployment has.
_UPDATE = {
    "en": "### Update to a new image version",
    "ko": "### 새 이미지 버전으로 업데이트",
    "ja": "### 新しいイメージバージョンへの更新",
}


def _pages(lang: str) -> dict[str, str]:
    suffix = _SUFFIX[lang]
    paths = [ROOT / f"README{suffix}.md"]
    paths += [ROOT / "deploy" / f"{name}{suffix}.md" for name in ("DEPLOYMENT", "REFERENCE")]
    paths += sorted((ROOT / "docs" / "manual" / lang).glob("*.md"))
    return {p.relative_to(ROOT).as_posix(): p.read_text(encoding="utf-8") for p in paths}


def _update_section(lang: str) -> str:
    text = _pages(lang)[f"deploy/DEPLOYMENT{_SUFFIX[lang]}.md"]
    start = text.index(f"\n{_UPDATE[lang]}\n")
    return text[start : text.index("\n<hr", start)]


@pytest.mark.parametrize("lang", _LANGS)
def test_the_guides_do_not_describe_kafka_work_by_the_app_or_a_lambda(lang: str) -> None:
    gone = re.compile(
        r"SeedMode|HostSubnetCidr|cdc-external|kafka-python|\b9098\b|lambda-free|offset.seeder"
        r"|시더|シーダー",
        re.I,
    )
    for name, text in _pages(lang).items():
        assert not gone.search(text), (name, gone.search(text))
    # A Lambda is only where a user moves a scheduled job, and in what the update section says
    # about older CDC infrastructure.
    allowed = _update_section(lang)
    for name, text in _pages(lang).items():
        lines = [line for line in text.replace(allowed, "").split("\n") if "Lambda" in line]
        assert all("EventBridge" in line for line in lines), (name, lines)


@pytest.mark.parametrize("lang", _LANGS)
def test_the_update_section_says_which_older_cdc_infrastructure_starts_again(lang: str) -> None:
    from dsql_migrator.core.cdc import cdc_teardown_estimate

    section = _update_section(lang)
    assert "v0.1.617" in section and "Lambda" in section
    # Never started, a later start point, a setting it does not have.
    assert len(re.findall(r"^- \*\*", section, re.M)) == 3
    assert "Require TLS" in re.sub(r"\s+", " ", section)
    older = re.findall(r"\d+-\d+", cdc_teardown_estimate(has_seeder_lambda=True))[0]
    assert older in section.replace("–", "-")
    newer = re.findall(r"\d+-\d+", cdc_teardown_estimate(has_seeder_lambda=False))[0]
    faq = _pages(lang)[f"docs/manual/{lang}/11-customer-faq.md"].replace("–", "-")
    (row,) = [line for line in faq.split("\n") if line.startswith("| **Delete CDC infrastructure")]
    assert newer in row


@pytest.mark.parametrize("lang", _LANGS)
def test_the_dropped_parameter_is_named_only_where_an_update_must_leave_it_out(lang: str) -> None:
    for template in ("cloudformation.yaml", "cloudformation-ec2.yaml"):
        assert "MskEgressCidr" not in (ROOT / "deploy" / template).read_text(encoding="utf-8")
    named = {name: text.count("MskEgressCidr") for name, text in _pages(lang).items()}
    assert {n: c for n, c in named.items() if c} == {f"deploy/REFERENCE{_SUFFIX[lang]}.md": 1}
