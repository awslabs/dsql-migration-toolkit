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
    "ja": ("トリガーはデータのロード", "カットオーバー", 40),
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
            "(rewrite a MySQL one in PL/pgSQL), a trigger only after the data load (at cut over "
            "for a CDC migration). **Events**"
        ),
        _MANUAL / "en" / "10-conclusion.md": (
            "a trigger only after the data load, at cut over for a CDC migration; cascade FKs"
        ),
    },
    "ko": {
        _ROOT / "README.ko.md": "트리거는 데이터 적재 후에(CDC 마이그레이션이라면 cut over 시점에).",
        _MANUAL / "ko" / "00-before-you-begin.md": (
            "트리거는 데이터 적재가 끝난 뒤에(CDC 마이그레이션이라면 cut over 시점에) 만듭니다."
        ),
        _MANUAL / "ko" / "02-evaluation-and-schema-conversion.md": (
            "(MySQL의 것은 PL/pgSQL로 다시 작성), 트리거는 데이터 적재가 끝난 뒤에(CDC "
            "마이그레이션이라면 cut over 시점에) 만드세요. **이벤트**"
        ),
        _MANUAL / "ko" / "README.md": (
            "트리거는 데이터 적재가 끝난 뒤에(CDC 마이그레이션이라면 cut over 시점에) 만듭니다."
        ),
        _MANUAL / "ko" / "10-conclusion.md": (
            "결정하세요. 트리거는 데이터 적재가 끝난 뒤에, CDC 마이그레이션이라면 cut over 시점에 "
            "만듭니다."
        ),
    },
    "ja": {
        _ROOT / "README.ja.md": (
            "トリガーはデータのロード後に（CDC マイグレーションならカットオーバー時に）作成する。"
        ),
        _MANUAL / "ja" / "00-before-you-begin.md": (
            "トリガーはデータのロードが終わってから（CDC マイグレーションならカットオーバー時に）"
            "作成します。"
        ),
        _MANUAL / "ja" / "02-evaluation-and-schema-conversion.md": (
            "(MySQL のものは PL/pgSQL で書き直します)、トリガーはデータのロードが終わってから "
            "(CDC マイグレーションならカットオーバー時に) 作成します。**イベント**"
        ),
        _MANUAL / "ja" / "10-conclusion.md": (
            "について判断します。トリガーはデータのロードが終わってから、CDC マイグレーションなら"
            "カットオーバー時に作成します。"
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
            assert qualifier in after, (language, path.name, after)
    assert seen >= len(_SUMMARY_SITES[language]), (language, seen)


# -- 2. The cut-over runbook reminds the reader to re-create triggers -----------------------

_SECTION_10_3 = {"en": "## 10.3", "ko": "## 10.3", "ja": "## 10.3"}
_FULL_LOAD_ONLY = {
    "en": "### Full Load only (a short maintenance freeze)",
    "ko": "### Full load only (짧은 점검 동결)",
    "ja": "### Full Load のみ（短いメンテナンス凍結）",
}
_WITH_CDC = {
    "en": "### Full Load + CDC (near-zero-downtime)",
    "ko": "### Full load + CDC (거의 무중단)",
    "ja": "### Full Load + CDC（ほぼ無停止）",
}
_ROLLBACK = {"en": "### Rollback anchor", "ko": "### 롤백 앵커", "ja": "### ロールバックのアンカー"}
_ANCHOR_4_4 = {
    "en": "04-cdc-and-dsql-constraints.md#44-how-the-sink-handles-dsqls-constraints-in-the-data-path",
    "ko": "04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식",
    "ja": "04-cdc-and-dsql-constraints.md#44-sink-がデータパスで-dsql-の制約を処理する方法",
}
# What each part of 10.3 must now say (v0.1.596 step 10: the Cut over step lists the
# triggers and routines, so the runbooks point to its block instead of saying it does not).
_RUNBOOK = {
    "en": {
        "intro": "clear); below is the same guidance for each path.",
        "full-load-only": "A reload drops the table's triggers too, and its dialog lists them "
        "with their `CREATE TRIGGER`: re-create them after the reload.",
        "full-load-only-repoint": "**Create the triggers before you repoint.** The tool "
        "migrates no trigger or routine. The Cut over step lists each one Evaluation found under "
        "*Before you repoint: re-create triggers and routines*, functions and procedures first, "
        "with its grade and Evaluation's advice: create the triggers on Aurora DSQL now that the "
        "load is done",
        "cdc": (
            "**Re-create the triggers before you repoint.** The tool migrates no trigger or "
            "routine. Create the triggers the Cut over step lists under *Before you repoint: "
            "re-create triggers and routines*",
            "after the final drain, or `ENABLE TRIGGER` the ones you created disabled (and the "
            "ones you disabled when the Full Load or Start CDC dialog warned)",
        ),
    },
    "ko": {
        "intro": "UI의 **Cut over** 단계에 경로별 런북이 표시되며, 아래는 그와 동일한 경로별 "
        "안내입니다.",
        "full-load-only": "다시 적재하면 테이블의 트리거도 함께 사라지며, 실행을 확인하는 대화 "
        "상자가 사라지는 트리거를 `CREATE TRIGGER`와 함께 보여 줍니다: 다시 적재한 뒤 그 트리거를 "
        "다시 만드세요.",
        "full-load-only-repoint": "**애플리케이션을 전환하기 전에 트리거를 만드세요.** 도구는 "
        "트리거도 루틴도 마이그레이션하지 않습니다. Cut over 단계가 Evaluation이 찾은 것을 하나하나 "
        "*Before you repoint: re-create triggers and routines* 아래에 함수와 프로시저부터 등급과 "
        "Evaluation의 권고와 함께 나열하니, 적재가 끝난 지금 Aurora DSQL에 트리거를 만드세요",
        "cdc": (
            "**애플리케이션을 전환하기 전에 트리거를 다시 만드세요.** 도구는 트리거도 루틴도 "
            "마이그레이션하지 않습니다. Cut over 단계가 *Before you repoint: re-create triggers "
            "and routines* 아래에 나열하는 트리거를",
            "최종 드레인 뒤에 Aurora DSQL에 직접 만들거나, 비활성화한 채 만들어 둔 트리거와 Full "
            "Load나 Start CDC 대화 상자의 경고를 보고 비활성화한 트리거를 활성화하세요(`ENABLE "
            "TRIGGER`",
        ),
    },
    "ja": {
        "intro": "以下は、それと同じ各経路向けのガイダンスです。",
        "full-load-only": "再ロードするとテーブルのトリガーも一緒に消え、実行を確認するダイアログ"
        "が消えるトリガーを `CREATE TRIGGER` とともに示します: 再ロードの後にそれらを作り直して"
        "ください。",
        "full-load-only-repoint": "**再ポイントする前にトリガーを作成する。** ツールはトリガーも"
        "ルーチンも移行しません。Cut over ステップは、Evaluation が見つけたそれぞれを *Before you "
        "repoint: re-create triggers and routines* の下に、関数とプロシージャを先にして、等級と "
        "Evaluation の助言とともに一覧するので、ロードが終わったこの時点で Aurora DSQL にトリガーを"
        "作成します",
        "cdc": (
            "**再ポイントする前にトリガーを作り直す。** ツールはトリガーもルーチンも移行しません。"
            "Cut over ステップが *Before you repoint: re-create triggers and routines* の下に"
            "一覧するトリガーを",
            "最終ドレインの後に Aurora DSQL で自分で作成するか、無効にして作成しておいたトリガーと、"
            "Full Load または Start CDC のダイアログの警告を見て無効にしたトリガーを有効にします "
            "(`ENABLE TRIGGER`",
        ),
    },
}
# What 10.3 said while the Cut over screen listed no trigger: gone, since it now does.
_SCREEN_DOES_NOT_LIST = {
    "en": ("does not list", "plus one task"),
    "ko": ("안내하지 않", "화면에는 없는 작업"),
    "ja": ("示しません", "画面には載っていない作業"),
}


# v0.1.593 A8: both runbooks also name the functions and procedures (the tool migrates no
# routine either), and when each must exist: a trigger's function before its trigger.
_ROUTINES = {
    "en": "Also create the functions and procedures the application calls (a routine any time "
    "before its callers, a trigger's function before its trigger).",
    "ko": "애플리케이션이 호출하는 함수와 프로시저도 만드세요(루틴은 그것을 호출하는 쪽보다 먼저라면 "
    "언제든, 트리거의 함수는 그 트리거보다 먼저).",
    "ja": "アプリケーションが呼び出す関数とプロシージャも作成します (ルーチンは呼び出し側より前なら"
    "いつでも、トリガーの関数はそのトリガーより前に)。",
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
    intro, rest = section.split(_flat(language, _FULL_LOAD_ONLY[language]), 1)
    full_load_only, rest = rest.split(_flat(language, _WITH_CDC[language]), 1)
    with_cdc = rest.split(_flat(language, _ROLLBACK[language]), 1)[0]
    expected = _RUNBOOK[language]
    assert _has(language, intro, expected["intro"]), (language, intro[-300:])
    # Full Load only: in step 2 (the Drop & reload), before step 3.
    step2 = full_load_only.split(" 2. " if language != "ja" else "2.", 1)[1]
    step2 = step2.split(" 3. **" if language != "ja" else "3.**", 1)[0]
    assert _has(language, step2, expected["full-load-only"]), (language, step2[-400:])
    # ...and, whether or not the reader re-ran the load, in step 4 (repoint), before step 5.
    # FAILS WITHOUT THE FIX: step 2 runs only if the source took writes since the snapshot,
    # and no other step of this runbook named the triggers.
    step4 = full_load_only.split(" 4. **" if language != "ja" else "4.**", 1)[1]
    step4 = step4.split(" 5. **" if language != "ja" else "5.**", 1)[0]
    assert _has(language, step4, expected["full-load-only-repoint"]), (language, step4[-400:])
    assert _has(language, step4, _ROUTINES[language]), (language, step4[-400:])
    # Full Load + CDC: in step 5 (after the final drain and validation, before step 6's
    # teardown), linking section 4.4.
    step5 = with_cdc.split(" 5. **" if language != "ja" else "5.**", 1)[1]
    step5 = step5.split(" 6. **" if language != "ja" else "6.**", 1)[0]
    for phrase in expected["cdc"]:
        assert _has(language, step5, phrase), (language, phrase)
    assert _has(language, step5, _ROUTINES[language]), (language, step5[-400:])
    assert f"({_flat(language, _ANCHOR_4_4[language])})" in step5, language


# -- 3. FAQ Q20 flags only MySQL events, and lists pg_cron only as an extension ------------

_SCHEDULED_JOBS = {
    "en": (
        "Evaluation flags each MySQL Event Scheduler event UNSUPPORTED, but not the jobs a "
        "PostgreSQL scheduler such as `pg_cron` runs. It lists `pg_cron` itself only as an "
        "installed extension (`PG_EXTENSION_UNSUPPORTED`), when it is installed in the migrated "
        "database, so list its jobs yourself",
        (
            "or a PostgreSQL scheduler like `pg_cron`) are flagged UNSUPPORTED",
            "it does not detect a PostgreSQL scheduler such as `pg_cron`",
        ),
    ),
    "ko": (
        "Evaluation은 MySQL Event Scheduler의 이벤트를 각각 UNSUPPORTED로 표시하지만, `pg_cron` "
        "같은 PostgreSQL 스케줄러가 실행하는 작업은 표시하지 않습니다. `pg_cron` 자체는 "
        "마이그레이션하는 데이터베이스에 설치되어 있을 때 설치된 확장(`PG_EXTENSION_UNSUPPORTED`)"
        "으로만 나열되므로, 그 작업 목록은 직접 확인하세요",
        (
            "PostgreSQL의 `pg_cron` 같은 스케줄러)은 UNSUPPORTED로 표시되며",
            "`pg_cron` 같은 PostgreSQL 스케줄러는 감지하지 못하므로",
        ),
    ),
    "ja": (
        "Evaluation は MySQL の Event Scheduler のイベントをそれぞれ UNSUPPORTED としてフラグ"
        "しますが、`pg_cron` のような PostgreSQL のスケジューラーが実行するジョブはフラグしません。"
        "`pg_cron` 自体は、移行するデータベースにインストールされている場合に、インストール済みの"
        "拡張機能 (`PG_EXTENSION_UNSUPPORTED`) として示されるだけなので、そのジョブは自分で"
        "洗い出してください",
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
    "en": "Evaluation flags each one **MANUAL** and says how to re-create it (a PostgreSQL "
    "aggregate or window function, or a routine in a language other than SQL or PL/pgSQL, "
    "is **UNSUPPORTED**: it has no Aurora DSQL form; a trigger that fires on `TRUNCATE`, "
    "which Aurora DSQL lacks, is re-created as a statement-level `DELETE` trigger that acts "
    "only on the deletes that empty the table)",
    "ko": "Evaluation이 각각을 **MANUAL**로 표시하고 다시 만드는 방법을 알려 줍니다(PostgreSQL의 "
    "집계 함수나 윈도 함수, 그리고 SQL이나 PL/pgSQL이 아닌 언어로 작성한 루틴은 Aurora DSQL에 "
    "대응하는 형태가 없으므로 **UNSUPPORTED**입니다. `TRUNCATE` 때 실행되는 트리거는 Aurora "
    "DSQL에 `TRUNCATE`가 없으므로 테이블을 비우는 삭제에서만 동작하는 문장 단위 `DELETE` 트리거로 "
    "다시 만듭니다)",
    "ja": "Evaluation がそれぞれを **MANUAL** としてフラグを立て、作り直す方法を示します "
    "(PostgreSQL の集約関数やウィンドウ関数、および SQL・PL/pgSQL 以外の言語で書かれたルーチンは "
    "Aurora DSQL に対応する形がないため **UNSUPPORTED** です。`TRUNCATE` で起動するトリガーは、"
    "Aurora DSQL に `TRUNCATE` がないため、テーブルを空にする削除のときだけ動作する文レベルの "
    "`DELETE` トリガーとして作り直します)",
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
    "en": "No scheduled events, user-defined aggregates or window functions",
    "ko": "스케줄 이벤트와 사용자 정의 집계 함수·윈도 함수가 없습니다",
    "ja": "スケジュールイベント、ユーザー定義の集約関数・ウィンドウ関数がありません",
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
