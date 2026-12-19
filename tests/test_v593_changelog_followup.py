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
* The "Run Evaluation and Schema Conversion again" upgrade note names the MySQL view an
  earlier version applied that needs re-applying with Replace existing objects: one with
  ``SQL SECURITY INVOKER`` (it reads with its owner's privileges). It no longer names one with
  ``LOCK IN SHARE MODE``: MySQL drops a view's row lock when it stores the view (live, MySQL
  8.0.46 and 8.4.13: neither ``information_schema.VIEWS`` nor ``SHOW CREATE VIEW`` holds it), so
  no earlier version applied a MySQL view with ``FOR SHARE`` -- and the Changed bullet that said
  a MySQL view's ``LOCK IN SHARE MODE`` is written ``FOR UPDATE`` is gone with it (live
  probe follow-up).
* Known issues lists the Query Converter's one verdict the live probe found wrong: an outer
  join that a ``WHERE`` condition makes inner only through arithmetic (``b.x + 1 = 2``) is
  noted ``ROW_LOCK_REFUSED``, though Aurora DSQL runs it (live probe follow-up).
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


def test_a_postgresql_view_lock_is_now_rewritten() -> None:
    """The fact the known issue stated at this release (the PostgreSQL view DDL kept the
    refused lock, graded Automatic) no longer holds: v0.1.594 writes it FOR UPDATE with a
    Review-needed note (VIEW_ROW_LOCK_REWRITTEN; tests/test_v594_views.py) and says so in
    its own entry. This entry's known issue stays as released (pinned below)."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import Classification, SourceType, ViewDef

    converter = SchemaConverter(source_type=SourceType.POSTGRES)
    for lock in ("FOR SHARE", "FOR NO KEY UPDATE"):
        result = converter.convert_view(
            ViewDef(name="v", definition=f" SELECT t.id FROM public.t t WHERE t.id = 1 {lock}")
        )
        assert result.target_ddl.endswith("WHERE t.id = 1 FOR UPDATE"), result.target_ddl
        (warning,) = result.warnings
        assert result.auto_converted and warning.classification is Classification.MANUAL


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
def test_the_rerun_note_names_the_mysql_view_to_reapply(language: str) -> None:
    # FAILS WITHOUT THE FIX: the note's examples were a PostgreSQL view and a table only.
    notes = _section(language, _HEADINGS[language][3])
    bullet = _bullet(notes, "`SQL SECURITY INVOKER`")
    assert "**Replace existing objects**" in bullet, language
    # The one bullet is the "run Evaluation and Schema Conversion again" note.
    assert "Evaluation" in bullet and "Schema Conversion" in bullet, language
    # Live probe follow-up: MySQL stores a view without its row lock, so no earlier version
    # applied a MySQL view with FOR SHARE, and the note no longer says one did.
    assert "`LOCK IN SHARE MODE`" not in bullet and "`FOR SHARE`" not in bullet, language
    assert "(0A000)" not in bullet, language


# -- 4b. MySQL stores a view without its row lock (live probe follow-up) -------------------

# The claims a real MySQL source cannot reach: the summary's "in a MySQL view too", the
# Changed bullet on a MySQL view's LOCK IN SHARE MODE, and the Documentation bullet's
# section 2.4 row for it.
_GONE = {
    "en": ("in a MySQL view too", "A MySQL view's `LOCK IN SHARE MODE` is written `FOR UPDATE`",
           "a row for a row lock in a MySQL view"),
    "ko": ("MySQL 뷰 안에서도", "MySQL 뷰의 `LOCK IN SHARE MODE`는 Schema Conversion에서",
           "MySQL 뷰의 행 잠금("),
    "ja": ("MySQL のビューの中でも", "MySQL のビューの `LOCK IN SHARE MODE` は Schema Conversion で",
           "MySQL のビューの行ロック ("),
}
# The Documentation bullet's clause on the manual's new sentence.
_STORED_WITHOUT_LOCK = {
    "en": "that MySQL stores a view without its row lock, so none reaches Aurora DSQL",
    "ko": "MySQL은 뷰를 저장할 때 행 잠금을 빼므로 Aurora DSQL에는 행 잠금이 전해지지 않는다는 것",
    "ja": "MySQL はビューを保存するときに行ロックを外すため、Aurora DSQL には行ロックが届かないこと",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_entry_no_longer_claims_a_mysql_view_lock_is_rewritten(language: str) -> None:
    entry = _entry(language)
    for gone in _GONE[language]:
        assert gone not in entry, (language, gone)
    assert _STORED_WITHOUT_LOCK[language] in entry, language


_MANUAL_CH2 = "docs/manual/{}/02-evaluation-and-schema-conversion.md"
_MANUAL_STORED_WITHOUT_LOCK = {
    "en": "MySQL drops a view's row lock (`FOR UPDATE`, `LOCK IN SHARE MODE`) when it stores the "
          "view (tested on MySQL 8.0 and 8.4), so a MySQL view reaches Aurora DSQL without one.",
    "ko": "MySQL은 뷰를 저장할 때 뷰의 행 잠금(`FOR UPDATE`, `LOCK IN SHARE MODE`)을 빼므로(MySQL "
          "8.0과 8.4에서 확인), MySQL 뷰는 행 잠금 없이 Aurora DSQL에 전해집니다.",
    "ja": "MySQL はビューを保存するときにビューの行ロック (`FOR UPDATE`、`LOCK IN SHARE MODE`) を外すため "
          "(MySQL 8.0 と 8.4 で確認)、MySQL のビューは行ロックなしで Aurora DSQL に届きます。",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_manual_says_mysql_stores_a_view_without_its_row_lock(language: str) -> None:
    text = (_ROOT / _MANUAL_CH2.format(language)).read_text(encoding="utf-8")
    flat = " ".join(text.split())
    # The Views bullet's sentence (hard-wrapped in the file).
    assert " ".join(_MANUAL_STORED_WITHOUT_LOCK[language].split()) in flat, language
    # Section 2.4 no longer has a row for a row lock in a MySQL view, nor points at one.
    assert _GONE[language][2] not in text, language
    for pointer in ("(next row)", "(다음 행)", "(次の行)"):
        assert pointer not in text, (language, pointer)


# -- 4c. Known issues: the arithmetic outer-join false alarm (live probe follow-up) --------


def test_an_arithmetic_where_on_the_nullable_side_is_no_longer_noted_refused() -> None:
    """The fact the known issue was pinned to, fixed in v0.1.594: the tool reads arithmetic
    as strict, as Aurora DSQL does (live: the query ran). The v0.1.593 entry stays as
    released (history); its known-issue text is pinned below."""
    from dsql_migrator.core.query_converter import (
        CODE_ROW_LOCK_OCC,
        CODE_ROW_LOCK_REFUSED,
        QueryConverter,
    )

    def codes(where: str) -> "list[str]":
        sql = f"SELECT a.id FROM a LEFT JOIN b ON a.b_id = b.id WHERE {where} FOR UPDATE"
        return [w.code for w in QueryConverter().convert(sql).warnings]

    assert codes("b.x + 1 = 2") == [CODE_ROW_LOCK_OCC]  # inner (live: it ran)
    assert codes("b.x = 1") == [CODE_ROW_LOCK_OCC]  # inner: not refused (live: it ran)
    assert CODE_ROW_LOCK_REFUSED in codes("b.x IS NULL")  # still outer: refused (live: 0A000)


@pytest.mark.parametrize("language", LANGUAGES)
def test_known_issues_lists_the_arithmetic_outer_join_false_alarm(language: str) -> None:
    known = _section(language, _HEADINGS[language][2])
    bullet = _bullet(known, "`WHERE b.x + 1 = 2`")
    for needle in ("`ROW_LOCK_REFUSED`", "`WHERE b.x = 1`"):
        assert needle in bullet, (language, needle)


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
