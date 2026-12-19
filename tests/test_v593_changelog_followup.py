# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.593 changelog entries (en, ko, ja) say what the code does (v0.1.593 release
follow-up).

* The ``ROW_LOCK_REWRITTEN`` bullet gave the ``FOR SHARE`` note's content for
  ``FOR NO KEY UPDATE`` too, including the advice to write ``FOR KEY SHARE``, which the
  ``FOR NO KEY UPDATE`` note deliberately does not give (that would weaken the protection of a
  row the transaction means to update). It now says what each note says.
* The SAVEPOINT bullet said ``SAVEPOINT AS sp1`` was graded Automatic; for a MySQL source with
  the keyword in upper case it was Review needed with a false ``MIXED_CASE_NAME`` note.
* Known issues now lists a PostgreSQL view whose definition holds ``FOR SHARE`` or
  ``FOR NO KEY UPDATE``: it is still converted as written and graded Automatic, and every
  ``SELECT`` from it fails on Aurora DSQL.
* The "Run Evaluation and Schema Conversion again" upgrade note names the MySQL views an
  earlier version applied that need re-applying with Replace existing objects: one with
  ``LOCK IN SHARE MODE`` (applied with ``FOR SHARE``, so every ``SELECT`` from it fails) and
  one with ``SQL SECURITY INVOKER`` (it reads with its owner's privileges).
* The domain upgrade note said the finding gives the definition to copy; the finding gives a
  template and says to take the definition from the source (psql's ``\\dD+``).
* The Korean network-type bullet read "an Apply that chose Drop & reload or Replace existing
  objects"; Drop & reload is a Full Load mode, so the two are now separate subjects.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}


def _entry(language: str) -> str:
    text = (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")
    return text.split("## v0.1.593", 1)[1].split("## v0.1.592", 1)[0]


def _section(language: str, heading: str) -> str:
    entry = _entry(language)
    return entry.split(f"### {heading}\n", 1)[1].split("\n### ", 1)[0]


def _bullet(text: str, marker: str) -> str:
    """The one line (a bullet) of ``text`` that holds ``marker``."""
    (line,) = [line for line in text.splitlines() if marker in line]
    return line


_HEADINGS = {
    "en": ("Changed", "Fixed", "Known issues", "Upgrade notes"),
    "ko": ("변경", "수정", "알려진 문제", "업그레이드 참고"),
    "ja": ("変更", "修正", "既知の問題", "アップグレードの注意"),
}


# -- 1. ROW_LOCK_REWRITTEN: what each rewritten lock's note says ---------------------------


def test_only_the_for_share_note_suggests_for_key_share() -> None:
    """The facts the bullet is pinned to."""
    from dsql_migrator.core import query_converter as qc

    assert "write FOR KEY SHARE instead" in qc._ROW_LOCK_FOR_SHARE
    assert "FOR KEY SHARE instead" not in qc._ROW_LOCK_NO_KEY_UPDATE
    assert "conflicts with another transaction's FOR KEY SHARE" in qc._ROW_LOCK_NO_KEY_UPDATE
    assert "foreign key that references the row" in qc._ROW_LOCK_NO_KEY_UPDATE


# Each language's sentence on FOR NO KEY UPDATE, which must come after the FOR KEY SHARE
# advice (so the advice is read as the FOR SHARE note's only).
_NO_KEY_UPDATE_SENTENCE = {
    "en": "With `FOR NO KEY UPDATE`, the lock now also conflicts with another transaction's "
    "`FOR KEY SHARE` of the row, including the check Aurora DSQL makes at commit when a row "
    "that references it through a foreign key is inserted or updated.",
    "ko": "`FOR NO KEY UPDATE`라면 이제 다른 트랜잭션이 그 행에 건 `FOR KEY SHARE`와도 "
    "충돌하며, 그 행을 외래 키로 참조하는 행을 삽입하거나 갱신할 때 Aurora DSQL이 커밋 시점에 "
    "하는 검사도 여기에 포함됩니다.",
    "ja": "`FOR NO KEY UPDATE` では、別のトランザクションがその行に対して行う `FOR KEY SHARE` "
    "とも競合するようになり、その行を外部キーで参照する行を挿入または更新するときに Aurora DSQL "
    "がコミット時に行う確認もこれに含まれます。",
}
_KEY_SHARE_ADVICE = {
    "en": "write `FOR KEY SHARE` instead",
    "ko": "대신 `FOR KEY SHARE`를 쓰세요",
    "ja": "代わりに `FOR KEY SHARE` と書いてください",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rewritten_lock_bullet_splits_for_share_and_no_key_update(language: str) -> None:
    # FAILS WITHOUT THE FIX: the bullet gave the FOR SHARE content, and the FOR KEY SHARE
    # advice, for all three locks.
    changed = _section(language, _HEADINGS[language][0])
    bullet = _bullet(changed, "(`ROW_LOCK_REWRITTEN`)")
    sentence = _NO_KEY_UPDATE_SENTENCE[language]
    assert sentence in bullet, language
    advice = bullet.index(_KEY_SHARE_ADVICE[language])
    assert advice < bullet.index(sentence), language
    assert bullet.count(_KEY_SHARE_ADVICE[language]) == 1, language


# -- 2. SAVEPOINT: the grade v0.1.592 gave -------------------------------------------------


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_savepoint_bullet_gives_the_false_mixed_case_name_grade(language: str) -> None:
    # FAILS WITHOUT THE FIX: the bullet said only "graded Automatic".
    fixed = _section(language, _HEADINGS[language][1])
    bullet = _bullet(fixed, "`SAVEPOINT AS sp1`")
    assert "`MIXED_CASE_NAME`" in bullet, language
    assert "Review needed" in bullet, language


# -- 3. Known issues: a PostgreSQL view with FOR SHARE / FOR NO KEY UPDATE -----------------


def test_a_postgresql_view_lock_is_still_emitted_as_written() -> None:
    """The fact the known issue states, at this release: the PostgreSQL view DDL is not
    re-written, so the refused lock reaches Aurora DSQL, graded Automatic. A release that
    rewrites the lock changes this test and says so in its own entry; this entry's known
    issue stays as it is."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import SourceType, ViewDef

    converter = SchemaConverter(source_type=SourceType.POSTGRES)
    for lock in ("FOR SHARE", "FOR NO KEY UPDATE"):
        result = converter.convert_view(
            ViewDef(name="v", definition=f" SELECT t.id FROM public.t t WHERE t.id = 1 {lock}")
        )
        assert result.target_ddl.endswith(lock), result.target_ddl
        assert result.auto_converted and not result.warnings


_KNOWN_ISSUE = {
    "en": ("A PostgreSQL view whose definition holds `FOR SHARE` or `FOR NO KEY UPDATE`",
           "every `SELECT` from it fails (0A000)"),
    "ko": ("`FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 PostgreSQL 뷰",
           "그 뷰에서 하는 모든 `SELECT`가 실패하므로(0A000)"),
    "ja": ("`FOR SHARE` や `FOR NO KEY UPDATE` がある PostgreSQL のビュー",
           "そのビューからの `SELECT` はすべて失敗するため (0A000)"),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_known_issues_lists_the_postgresql_view_lock(language: str) -> None:
    # FAILS WITHOUT THE FIX: Known issues had only the inet key.
    known = _section(language, _HEADINGS[language][2])
    subject, failure = _KNOWN_ISSUE[language]
    bullet = _bullet(known, subject)
    assert failure in bullet, language
    assert "`FOR UPDATE`" in bullet and "`FOR KEY SHARE`" in bullet, language


# -- 4. Upgrade notes: the MySQL views to re-apply with Replace existing objects -----------


def test_apply_skips_an_existing_object_by_default() -> None:
    """The fact the upgrade note is pinned to: an applied view stays as it was applied
    unless Replace existing objects is chosen."""
    from dsql_migrator.ui.schema_conversion import SchemaConversionState
    from dsql_migrator.ui.schema_conversion_apply import ApplyMode, _apply_should_replace

    assert SchemaConversionState().apply_mode is ApplyMode.SKIP_IF_EXISTS
    assert not _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=False)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_rerun_note_names_the_mysql_views_to_reapply(language: str) -> None:
    # FAILS WITHOUT THE FIX: the note's examples were a PostgreSQL view and a table only.
    notes = _section(language, _HEADINGS[language][3])
    bullet = _bullet(notes, "(0A000)")
    for needle in (
        "`LOCK IN SHARE MODE`", "`FOR SHARE`", "`SQL SECURITY INVOKER`",
        "**Replace existing objects**",
    ):
        assert needle in bullet, (language, needle)
    # The one bullet is the "run Evaluation and Schema Conversion again" note.
    assert "Evaluation" in bullet and "Schema Conversion" in bullet, language


# -- 5. Upgrade notes: where a domain's definition comes from ------------------------------


def test_the_domain_advice_gives_a_template_and_points_at_the_source() -> None:
    """The fact the upgrade note is pinned to: the finding does not hold the definition."""
    from dsql_migrator.core.assessor_postgres import _domain_advice
    from dsql_migrator.core.models import ColumnDef

    column = ColumnDef(name="c", mysql_type="d_code", nullable=True, base_type="text")
    advice = _domain_advice([column])
    assert "from the source (psql's \\dD+ shows it)" in advice
    assert "CREATE DOMAIN d_code AS text CHECK (...)" in advice


_DOMAIN_NOTE = {
    "en": ("(copy its definition from the source; psql's `\\dD+` shows it)",
           "the finding gives the definition to copy"),
    "ko": ("(정의는 소스에서 복사하세요. psql의 `\\dD+`로 볼 수 있습니다)",
           "항목이 복사할 정의를 알려 줍니다"),
    "ja": ("(定義はソースからコピーしてください。psql の `\\dD+` で確認できます)",
           "検出結果がコピーする定義を示します"),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_domain_note_says_to_copy_the_definition_from_the_source(language: str) -> None:
    # FAILS WITHOUT THE FIX: it said the finding gives the definition to copy.
    entry = _entry(language)
    now, before = _DOMAIN_NOTE[language]
    assert now in _section(language, _HEADINGS[language][3]), language
    assert before not in entry, language


# -- 6. Korean: Drop & reload and an Apply with Replace are two subjects -------------------


def test_the_korean_network_type_bullet_keeps_drop_and_reload_out_of_apply() -> None:
    # FAILS WITHOUT THE FIX: "**Drop & reload**나 **Replace existing objects**를 고른 Apply는".
    fixed = _section("ko", _HEADINGS["ko"][1])
    assert "Full Load의 **Drop & reload**나, **Replace existing objects**를 고른 Apply는" in fixed
    assert not re.search(r"\*\*Drop & reload\*\*나 \*\*Replace existing objects\*\*를 고른", fixed)
