# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.593 A8: the manual's cut-over and setup advice, in every language.

- Aurora DSQL's point-in-time recovery is off by default and its recovery window opens only
  when it is turned on, so the rollback anchor (chapter 10.3, quoting the Cut over notice)
  and FAQ Q28 say to turn it on, or take an AWS Backup, before the repoint; a restore is a
  new cluster with a new endpoint.
- The PostgreSQL 18 preview (`MVR.2026.1`) runs only on an ephemeral cluster (no backups or
  point-in-time recovery, deleted with its data within 7 days), so chapter 1 says to migrate
  onto the generally available version (`MVR.2025.1`).
- The ~20,000 rows/s of one key range was measured in October 2026, before Aurora DSQL's
  November 2026 storage upgrade: its first mention in each chapter (and in each of 7.1, 7.2
  and 7.5) says so, and so does every README line that gives it (the Settings and config
  texts are pinned in tests/test_p3_in_flight_caps.py).

Fact pins over the flattened text (ja's has no spaces), so a re-wrap does not break them.
"""

from __future__ import annotations

import re

import pytest

from tests.test_g25_docs import LANGS, MANUAL, ROOT, _flat, _has, _page

_README = {"en": "README.md", "ko": "README.ko.md", "ja": "README.ja.md"}

_ROLLBACK = {"en": "### Rollback anchor", "ko": "### 롤백 앵커", "ja": "### ロールバックのアンカー"}
_PITR = {
    "en": ("point-in-time recovery", "off by default", "AWS Backup",
           "a new cluster with a new endpoint"),
    "ko": ("특정 시점 복구(point-in-time recovery)", "기본값은 꺼져", "AWS Backup",
           "새 엔드포인트를 가진 새 클러스터"),
    "ja": ("ポイントインタイムリカバリ (point-in-time recovery)", "既定では無効", "AWS Backup",
           "新しいエンドポイントを持つ新しいクラスター"),
}
_SEVEN_DAYS = {"en": "within 7 days", "ko": "7일 이내", "ja": "7 日以内"}
_NO_PITR = {"en": "no backups or point-in-time recovery", "ko": "백업도 특정 시점 복구도 없고",
            "ja": "バックアップもポイントインタイムリカバリもなく"}
_UPGRADE = {"en": "November 2026 storage upgrade", "ko": "2026년 11월 스토리지 업그레이드",
            "ja": "2026 年 11 月のストレージアップグレード"}


def _rollback_anchor(lang: str) -> str:
    text = _page(lang, "10-conclusion.md")
    return text.split(_flat(lang, _ROLLBACK[lang]), 1)[1].split("---", 1)[0]


def _faq_q28(lang: str) -> str:
    text = _page(lang, "11-customer-faq.md")
    return text.split("**Q28.", 1)[1].split("**Q29.", 1)[0]


def test_the_english_rollback_anchor_quotes_the_cut_over_notice(monkeypatch) -> None:
    # The Cut over screen's rollback notice is what the manual mirrors: its point-in-time
    # recovery sentence appears in 10.3 word for word.
    from dsql_migrator.ui.data_migration import MigrationType

    from tests.test_g127_cutover_identity_review import _standalone_screen

    body, _runner = _standalone_screen(monkeypatch, MigrationType.FULL_LOAD_ONLY)
    lines = body.split("\n")
    notice = lines[lines.index("Keep the source as your rollback anchor") + 1]
    (sentence,) = re.findall(r"Turn on point-in-time recovery[^.]*\.", notice)
    assert _has("en", _rollback_anchor("en"), sentence)


@pytest.mark.parametrize("lang", LANGS)
def test_the_rollback_anchor_and_faq_q28_say_to_turn_on_point_in_time_recovery(lang) -> None:
    # FAILS WITHOUT THE FIX: neither said anything about restoring Aurora DSQL itself.
    for where, text in (("10.3", _rollback_anchor(lang)), ("Q28", _faq_q28(lang))):
        for fact in _PITR[lang]:
            assert _has(lang, text, fact), (lang, where, fact)


@pytest.mark.parametrize("lang", LANGS)
def test_setup_says_the_postgresql_18_preview_is_no_migration_target(lang) -> None:
    # FAILS WITHOUT THE FIX: chapter 1 named no Aurora DSQL version.
    text = _page(lang, "01-setup.md")
    assert "`MVR.2025.1`" in text and "`MVR.2026.1`" in text, lang
    assert _has(lang, text, _SEVEN_DAYS[lang]), lang
    assert _has(lang, text, _NO_PITR[lang]), lang


def _first_mention_is_dated(lang: str, text: str) -> bool:
    """The first "20,000" in ``text`` has the storage-upgrade date close by (before it in
    chapter 7.1's table cell, after it everywhere else)."""
    at = text.index("20,000")
    return _flat(lang, _UPGRADE[lang]).strip() in text[max(0, at - 250) : at + 400]


@pytest.mark.parametrize("lang", LANGS)
def test_the_one_key_range_figure_is_dated(lang) -> None:
    # FAILS WITHOUT THE FIX: "about 20,000 rows/s" read as a standing property of Aurora DSQL,
    # though it was measured before the November 2026 storage upgrade.
    for page in ("03-full-load.md", "11-customer-faq.md", "12-performance-test-results.md"):
        assert _first_mention_is_dated(lang, _page(lang, page)), (lang, page)
    chapter_7 = _page(lang, "07-performance-and-tuning.md")
    for start, end in (("## 7.1", "## 7.2"), ("## 7.2", "## 7.3"), ("## 7.5", None)):
        section = chapter_7.split(_flat(lang, start), 1)[1]
        if end is not None:
            section = section.split(_flat(lang, end), 1)[0]
        assert _first_mention_is_dated(lang, section), (lang, start)


@pytest.mark.parametrize("lang", LANGS)
def test_the_readme_dates_the_one_key_range_figure(lang) -> None:
    # FAILS WITHOUT THE FIX: the environment-variable table's Batches per table row gave the
    # figure undated, contradicting the manual it links to.
    lines = [line for line in (ROOT / _README[lang]).read_text(encoding="utf-8").splitlines()
             if "20,000" in line]
    assert any(line.startswith("| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` |")
               for line in lines), lang
    for line in lines:
        assert _has(lang, _flat(lang, line), _UPGRADE[lang]), (lang, line[:80])
