# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The manual and READMEs (en, ko, ja) say when to re-create a trigger everywhere they say it,
the cut-over runbook reminds the reader to do it, and the FAQ claims no scheduler detection
the tool does not have (v0.1.592 release follow-up).

* Every summary of the trigger timing ("a trigger only after the data load") now carries the
  CDC qualifier the detailed sites already had (at cut over for a CDC migration): the root
  READMEs, chapter 0, chapter 2's most-common-findings bullet, the Korean manual index and
  section 10.2 (whose Korean and Japanese flow dropped the timing altogether).
* Section 10.3's runbooks never mentioned triggers, though chapters 2, 4, 6 and 11 send the
  reader to re-create them at cut over. The Full Load only runbook now says a Drop & reload
  drops a table's triggers, and the Full Load + CDC one says to re-create them after the
  final drain and before repointing (or ENABLE the ones created disabled), linking 4.4.
  (v0.1.596 step 10: the Cut over screen now lists Evaluation's triggers and routines under
  "Before you repoint: re-create triggers and routines", so 10.3 says it does, and no longer
  that the screen does not list them; this file's runbook pins follow.)
* FAQ Q20 said a PostgreSQL scheduler like pg_cron is flagged UNSUPPORTED; the PostgreSQL
  collector returns no events and no rule reads pg_cron, so only a MySQL event is flagged.
  pg_cron itself is listed like any extension installed in the migrated database
  (``PG_EXTENSION_UNSUPPORTED``), so Q20 says the tool does not flag its jobs (not that it
  does not detect pg_cron), and that a PostgreSQL aggregate or window function is
  UNSUPPORTED, not MANUAL like the other routines.
* The Full Load only runbook gave the trigger task only inside its conditional step 2 (the
  reload), so a reader who skipped the reload was never told to create the triggers; step 4
  (repoint) now gives it unconditionally.
* The v0.1.592 changelog entries (en, ko, ja) carry the CDC qualifier wherever they give the
  timing, as the manual does.
* The Korean feature-limits row made "window functions" its own item, so it read as if
  Aurora DSQL had no window functions at all; "user-defined" now covers both, as in en/ja.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

LANGUAGES = ("en", "ko", "ja")
_ROOT = Path(__file__).resolve().parents[1]
_MANUAL = _ROOT / "docs" / "manual"
_README = {"en": "README.md", "ko": "README.ko.md", "ja": "README.ja.md"}


def _flat(language: str, text: str) -> str:
    """``text`` with its line wrapping undone (all whitespace dropped for Japanese, whose
    lines break between characters)."""
    if language == "ja":
        return re.sub(r"\s+", "", text)
    return re.sub(r"\s+", " ", text)


def _read(language: str, path: Path) -> str:
    return _flat(language, path.read_text(encoding="utf-8"))


def _chapter(language: str, name: str) -> str:
    return _read(language, _MANUAL / language / name)


def _has(language: str, text: str, phrase: str) -> bool:
    return _flat(language, phrase).strip() in text


# -- 1. Every summary of the trigger timing names cut over for a CDC migration -------------

# The phrase each language uses for "a trigger only after the data load", and the words for
# "cut over" that must follow it closely.
_TIMING = {
    "en": ("a trigger only after the data load", "cut over", 60),
    "ko": ("트리거는 데이터 적재", "cut over", 60),
    "ja": ("トリガーはデータのロード", "切り替え|カットオーバー", 40),
}

# The summary sites the follow-up fixed (each must exist, so the sweep below cannot pass by
# finding none of them).
_SUMMARY_SITES = {
    "en": {
        _ROOT / "README.md": "a trigger only after the data load (at cut over for a CDC migration).",
        _MANUAL / "en" / "00-before-you-begin.md": (
            "a trigger only after the data load (at cut over for a CDC migration)."
        ),
        _MANUAL / "en" / "02-evaluation-and-schema-conversion.md": (
            "Create each trigger only after the data load, or at cut over after the final drain "
            "for a CDC migration."
        ),
        _MANUAL / "en" / "10-conclusion.md": (
            "Create a trigger only after the data load. For a CDC migration, create it at cut over"
        ),
    },
    "ko": {
        _ROOT / "README.ko.md": "트리거는 데이터 적재 후에(CDC 마이그레이션이라면 cut over 시점에)",
        _MANUAL / "ko" / "00-before-you-begin.md": (
            "트리거는 데이터 적재가 끝난 뒤에만(CDC 마이그레이션이라면 cut over 시점에) 만드세요."
        ),
        _MANUAL / "ko" / "02-evaluation-and-schema-conversion.md": (
            "트리거는 데이터 적재가 끝난 뒤에만 만드세요. CDC 마이그레이션이라면 최종 드레인 후 "
            "cut over 시점에 만듭니다."
        ),
        _MANUAL / "ko" / "10-conclusion.md": (
            "트리거는 데이터 적재가 끝난 뒤에만 만듭니다. CDC 마이그레이션이라면 cut over 시점에, "
            "최종 드레인 후에 만듭니다."
        ),
    },
    "ja": {
        _ROOT / "README.ja.md": (
            "トリガーはデータのロード後に（CDC マイグレーションなら切り替え時に）作成する。"
        ),
        _MANUAL / "ja" / "00-before-you-begin.md": (
            "トリガーはデータのロードが終わった後に作成します (CDC を使う移行では切り替え時)。"
        ),
        _MANUAL / "ja" / "02-evaluation-and-schema-conversion.md": (
            "トリガーはデータのロードが終わった後に作成します。CDC を使う移行では、切り替え時に、"
            "最終ドレインの後で作成します。"
        ),
        _MANUAL / "ja" / "10-conclusion.md": (
            "トリガーはデータのロードが終わった後に作成します。CDC を使う移行では、切り替え時に、"
            "最終ドレインの後で作成します。"
        ),
    },
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_each_fixed_summary_site_carries_the_cdc_qualifier(language: str) -> None:
    # FAILS WITHOUT THE FIX: these sites said only "a trigger only after the data load" (ko
    # and ja 10.2 not even that), while every detailed site says it is cut over for CDC.
    for path, phrase in _SUMMARY_SITES[language].items():
        assert _has(language, _read(language, path), phrase), (language, path.name, phrase)


@pytest.mark.parametrize("language", LANGUAGES)
def test_no_site_gives_the_trigger_timing_without_cut_over(language: str) -> None:
    """A sweep over the README and every manual page: wherever the timing is given, cut over
    follows within a few words, so a new summary cannot drop the CDC case again."""
    base, qualifier, window = _TIMING[language]
    base, qualifier = _flat(language, base), _flat(language, qualifier)
    pages = [_ROOT / _README[language], *sorted((_MANUAL / language).glob("*.md"))]
    seen = 0
    for path in pages:
        text = _read(language, path)
        for match in re.finditer(re.escape(base), text):
            seen += 1
            after = text[match.end() : match.end() + window]
            assert any(q in after for q in qualifier.split("|")), (language, path.name, after)
    assert seen >= len(_SUMMARY_SITES[language]), (language, seen)


# -- 2. The cut-over runbook reminds the reader to re-create triggers -----------------------

_SECTION_10_3 = {"en": "## 10.3", "ko": "## 10.3", "ja": "## 10.3"}
_FULL_LOAD_ONLY = {
    "en": "### Full load only (a short maintenance freeze)",
    "ko": "### Full load only (짧은 점검 시간)",
    "ja": "### Full load only (メンテナンス時間を取る場合)",
}
_WITH_CDC = {
    "en": "### Full load + CDC (near-zero-downtime)",
    "ko": "### Full load + CDC (거의 무중단)",
    "ja": "### Full load + CDC (ほぼ無停止)",
}
_ANCHOR_4_4 = {
    "en": "04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path",
    "ko": "04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식",
    "ja": "04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法",
}
# What 10.3 said while the Cut over screen listed no trigger: gone, since it now does.
_SCREEN_DOES_NOT_LIST = {
    "en": ("does not list", "plus one task"),
    "ko": ("안내하지 않", "화면에는 없는 작업"),
    "ja": ("示しません", "画面には載っていない作業"),
}


# The Cut over block that lists Evaluation's triggers and routines (v0.1.596 step 7).
_OBJECTS_BLOCK = "Before you repoint: re-create triggers and routines"


@pytest.mark.parametrize("cdc_in_use", [False, True])
def test_the_cut_over_screen_lists_the_inventorys_triggers(cdc_in_use: bool) -> None:
    """The fact the manual is pinned to: on both paths the Cut over runbook lists the
    triggers and routines Evaluation found, under its own block (not a numbered step), and
    shows nothing of the kind when Evaluation found none."""
    from dsql_migrator.ui.validation import _render_cutover_section

    from tests.test_cutover_objects_ui import _mysql_groups, _Ui
    from tests.test_ui_validation import _cutover_summary, _no_drift

    ui = _Ui()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use,
        source_objects=_mysql_groups(),
    )
    assert _OBJECTS_BLOCK in ui.texts
    assert "shop.trg_orders_bi" in ui.texts
    plain = _Ui()
    _render_cutover_section(plain, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use)
    assert _OBJECTS_BLOCK not in plain.texts


# Where both runbooks link to one shared part: the link, what the reload dialog lists, the
# shared trigger section's heading, and what that section says.
_SHARED_PART = {
    "en": (
        "(#prepare-aurora-dsql-before-you-repoint)",
        "The dialog lists the triggers with their `CREATE TRIGGER`",
        "#### Create the triggers and routines",
        ("does not migrate triggers, functions or procedures",
         "Create each function and procedure before anything calls it", "after the final drain"),
    ),
    "ko": (
        "(#애플리케이션을-전환하기-전에-aurora-dsql-준비하기)",
        "대화 상자가 삭제될 트리거를 `CREATE TRIGGER` 문과 함께 보여 줍니다",
        "#### 트리거와 루틴 만들기",
        ("트리거, 함수, 프로시저를 마이그레이션하지 않습니다",
         "함수와 프로시저는 그것을 호출하는 것보다 먼저 만듭니다", "최종 드레인 후에 만듭니다"),
    ),
    "ja": (
        "(#接続先を変更する前に-aurora-dsql-を準備する)",
        "ダイアログには、削除されるトリガーが `CREATE TRIGGER` とともに表示されます",
        "#### トリガーとルーチンを作成する",
        ("トリガー、関数、プロシージャを移行しません",
         "関数とプロシージャは、それを呼び出すものより先に作成します", "最終ドレインの後で作成します"),
    ),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_runbooks_say_to_re_create_triggers(language: str) -> None:
    # FAILS WITHOUT THE FIX: 10.3 never mentioned triggers, and said it was "the same
    # guidance" as the screen's runbook; then (v0.1.592..v0.1.595) it said the screen does
    # not list them, which the Cut over block of v0.1.596 made untrue.
    chapter = _chapter(language, "10-conclusion.md")
    section = chapter.split(_flat(language, _SECTION_10_3[language]), 1)[1]
    section = section.split(_flat(language, "## 10.4"), 1)[0]
    for stale in _SCREEN_DOES_NOT_LIST[language]:
        assert _flat(language, stale) not in section, (language, stale)
    # Both runbooks link to one shared part, which holds the trigger steps.
    link, dialog, title, facts = _SHARED_PART[language]
    marker = _flat(language, "### ")
    for heading in (_FULL_LOAD_ONLY[language], _WITH_CDC[language]):
        runbook = section.split(_flat(language, heading + " "), 1)[1].split(marker, 1)[0]
        assert link in runbook, heading
    assert _has(language, section, dialog), language
    shared = section.split(_flat(language, title), 1)[1].split(marker, 1)[0]
    for fact in (*facts, "ENABLE TRIGGER", _ANCHOR_4_4[language]):
        assert _has(language, shared, fact), fact


# -- 3. FAQ Q20 flags only MySQL events, and lists pg_cron only as an extension ------------

_SCHEDULED_JOBS = {
    "en": (
        "does not list the jobs of `pg_cron` on PostgreSQL, only the extension itself "
        "(`PG_EXTENSION_UNSUPPORTED`). List its jobs yourself",
        (
            "or a PostgreSQL scheduler like `pg_cron`) are flagged UNSUPPORTED",
            "it does not detect a PostgreSQL scheduler such as `pg_cron`",
        ),
    ),
    "ko": (
        "Evaluation은 `pg_cron`의 작업을 나열하지 않고, 확장 자체만 "
        "표시합니다(`PG_EXTENSION_UNSUPPORTED`). 작업 목록은 `cron.job` 테이블에서 직접 확인하세요",
        (
            "PostgreSQL의 `pg_cron` 같은 스케줄러)은 UNSUPPORTED로 표시되며",
            "`pg_cron` 같은 PostgreSQL 스케줄러는 감지하지 못하므로",
        ),
    ),
    "ja": (
        "Evaluation は `pg_cron` のジョブを一覧に示さず、拡張機能そのものだけを示します "
        "(`PG_EXTENSION_UNSUPPORTED`)。ジョブは `cron.job` テーブルで自分で確認してください",
        (
            "PostgreSQL の `pg_cron` のようなスケジューラー）は UNSUPPORTED としてフラグが立つ",
            "`pg_cron` のような PostgreSQL のスケジューラーは検出しないため",
        ),
    ),
}
# A PostgreSQL aggregate or window function, and (v0.1.594) a routine in a language other
# than SQL or PL/pgSQL, are the routines Evaluation does not flag MANUAL; a TRUNCATE trigger
# stays MANUAL, re-created as a statement-level DELETE trigger that acts only on the deletes
# that empty the table (a DELETE trigger fires on every DELETE).
_AGGREGATE_UNSUPPORTED = {
    "en": "`DELETE` trigger that acts only on the deletes that empty the table. - A PostgreSQL "
    "aggregate or window function you defined, or a routine in a language other than SQL or "
    "PL/pgSQL, is **Unsupported**",
    "ko": "`TRUNCATE` 트리거는 테이블을 비우는 삭제에서만 동작하는 문장 단위 `DELETE` 트리거로 다시 "
    "만드세요. - 직접 정의한 PostgreSQL 집계 함수나 윈도 함수, 그리고 SQL이나 PL/pgSQL이 아닌 언어로 "
    "작성한 루틴은 **Unsupported**입니다",
    "ja": "`TRUNCATE` トリガーは、テーブルを空にする削除のときだけ動作する、文レベルの `DELETE` トリガー"
    "として作り直してください。 - 自分で定義した PostgreSQL の集約関数やウィンドウ関数、および SQL と "
    "PL/pgSQL 以外の言語で書かれたルーチンは、**Unsupported** です",
}


def test_the_tool_does_not_detect_a_postgresql_scheduler() -> None:
    """The facts the FAQ is pinned to: the PostgreSQL collector returns no events, and no
    assessor rule reads pg_cron."""
    from dsql_migrator.core import assessor, assessor_postgres
    from dsql_migrator.core.source_dialect import postgres

    for module in (assessor, assessor_postgres, postgres):
        source = Path(module.__file__).read_text(encoding="utf-8")
        assert "pg_cron" not in source and "cron.job" not in source, module.__name__
    assert "Events stay empty -- PostgreSQL has no scheduled" in Path(
        postgres.__file__
    ).read_text(encoding="utf-8")


def test_pg_cron_is_listed_as_an_installed_extension() -> None:
    """The fact the FAQ's extension clause is pinned to: the collector lists every extension
    of the migrated database but plpgsql, and each one is a PG_EXTENSION_UNSUPPORTED item."""
    from dsql_migrator.core.assessor import (
        PG_EXTENSION_UNSUPPORTED_RULE_ID,
        check_postgres_extensions,
    )
    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect

    class _Rows:
        def mappings(self):
            return [{"name": "pg_cron", "nsp": "pg_catalog"}]

    class _Connection:
        sql = ""

        def execute(self, statement):
            _Connection.sql = str(statement)
            return _Rows()

    names = PostgresSourceDialect().list_extensions(_Connection())
    assert names == ["pg_cron (pg_catalog)"]
    assert "WHERE e.extname <> 'plpgsql'" in _Connection.sql
    (item,) = check_postgres_extensions(SourceInventory(extensions=names))
    assert item.rule_id == PG_EXTENSION_UNSUPPORTED_RULE_ID
    assert "extension pg_cron (pg_catalog) installed" in item.risk


def test_an_aggregate_is_the_routine_evaluation_grades_unsupported() -> None:
    from dsql_migrator.core.assessor import routine_finding_parts, trigger_finding_parts
    from dsql_migrator.core.models import Classification, ObjectRef, ObjectType

    for kind in ("aggregate", "window function", "LANGUAGE plperl function"):
        routine = ObjectRef(
            name="app.f(integer)", object_type=ObjectType.FUNCTION, unsupported_kind=kind)
        assert routine_finding_parts(routine, is_postgres=True)[0] is Classification.UNSUPPORTED
    plain = ObjectRef(name="app.g()", object_type=ObjectType.FUNCTION)
    assert routine_finding_parts(plain, is_postgres=True)[0] is Classification.MANUAL
    # The FAQ's TRUNCATE trigger clause: still MANUAL, told to become a DELETE trigger that
    # acts only on the deletes that empty the table.
    trunc = ObjectRef(name="app.t.x", object_type=ObjectType.TRIGGER,
                      unsupported_kind="TRUNCATE trigger")
    classification, _risk, recommendation = trigger_finding_parts(trunc, is_postgres=True)
    assert classification is Classification.MANUAL
    assert "statement-level DELETE trigger" in recommendation
    assert "make its logic act only on those" in recommendation


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_faq_flags_only_mysql_events(language: str) -> None:
    # FAILS WITHOUT THE FIX: Q20 said a PostgreSQL scheduler like pg_cron is flagged
    # UNSUPPORTED, which no rule does, then that pg_cron is not detected at all, though an
    # installed pg_cron is listed as an extension.
    faq = _chapter(language, "11-customer-faq.md")
    now, stale = _SCHEDULED_JOBS[language]
    assert _has(language, faq, now), language
    for phrase in stale:
        assert not _has(language, faq, phrase), (language, phrase)
    assert "EventBridge / Lambda" in faq or "EventBridge/Lambda" in faq, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_faq_says_an_aggregate_is_unsupported(language: str) -> None:
    # FAILS WITHOUT THE FIX: Q20 said Evaluation flags every routine MANUAL.
    faq = _chapter(language, "11-customer-faq.md")
    assert _has(language, faq, _AGGREGATE_UNSUPPORTED[language]), language


# -- 4. The Korean feature-limits row: "user-defined" covers window functions too -----------

_USER_DEFINED_ROW = {
    "en": 'No user-defined aggregates or window functions',
    "ko": "사용자 정의 집계 함수와 윈도 함수가 없습니다",
    "ja": "ユーザー定義の集約関数とウィンドウ関数は使えない",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_feature_limits_row_says_user_defined_window_functions(language: str) -> None:
    # FAILS WITHOUT THE FIX (ko): "사용자 정의 집계 함수, 윈도 함수가 없습니다" made window
    # functions their own item, so Aurora DSQL read as having none at all.
    limits = _chapter(language, "06-limitations.md")
    assert _has(language, limits, _USER_DEFINED_ROW[language]), language
    assert not _has(language, limits, "사용자 정의 집계 함수, 윈도 함수"), language


# -- 5. The v0.1.592 changelog entries give the timing with the CDC qualifier too ----------

_CHANGELOG = {"en": "CHANGELOG.md", "ko": "CHANGELOG.ko.md", "ja": "CHANGELOG.ja.md"}
# Where an entry gives "a trigger only after the (data) load", and the words for "cut over"
# that must follow it closely.
_CHANGELOG_TIMING = {
    "en": (r"trigger[^.;]{0,30}only after the (?:data )?load", "cut over", 70),
    "ko": (r"트리거[는를][^.]{0,30}적재가 끝난 뒤에", "cut over", 40),
    "ja": (r"トリガー[はを][^。]{0,30}ロード(?:が終わった後|の後)", "カットオーバー", 40),
}
# The Fixed bullet on the table picker's tooltip, which said only "a trigger only after the
# load" though the tooltip says at cut over for a CDC migration.
_TOOLTIP_BULLET = {
    "en": "a trigger only after the load (at cut over for a CDC migration).",
    "ko": "트리거는 적재가 끝난 뒤에(CDC 마이그레이션이라면 cut over 시점에) 만듭니다.",
    "ja": "トリガーはロードの後に (CDC マイグレーションならカットオーバー時に) 作成します。",
}


def _v0_1_592_entry(language: str) -> str:
    text = (_ROOT / _CHANGELOG[language]).read_text(encoding="utf-8")
    return text.split("## v0.1.592", 1)[1].split("## v0.1.591", 1)[0]


def test_the_table_picker_tooltip_gives_the_cdc_timing() -> None:
    """The fact the Fixed bullet is pinned to."""
    from dsql_migrator.ui.data_migration import DataMigrationState, _render_table_selection

    from tests.test_ui_data_migration import _inventory, _PickerUi

    ui = _PickerUi()
    _render_table_selection(
        ui, _inventory(), DataMigrationState(), ["orders", "customers"],
        target_existing=["orders"],
    )
    (hint,) = [t for t in ui.tooltips if t.startswith("Only tables are listed")]
    assert hint.endswith("a trigger only after the data load (at cut over for a CDC migration).")


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_changelog_gives_the_trigger_timing_with_cut_over(language: str) -> None:
    # FAILS WITHOUT THE FIX: the Fixed bullet on the tooltip said only "a trigger only after
    # the load".
    entry = _v0_1_592_entry(language)
    assert _TOOLTIP_BULLET[language] in entry, language
    pattern, qualifier, window = _CHANGELOG_TIMING[language]
    seen = 0
    for match in re.finditer(pattern, entry):
        seen += 1
        after = entry[match.end() : match.end() + window]
        assert qualifier in after, (language, entry[match.start() : match.end() + window])
    assert seen >= 4, (language, seen)
