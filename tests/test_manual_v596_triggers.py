# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 9: the manual (en, ko, ja) says what the target-trigger warnings show.

* Section 3.4 says the Full Load dialog lists the enabled triggers the load would fire on
  the tables it loads without recreating them, with the ``ALTER TABLE … DISABLE TRIGGER …``
  of each and when to enable them again (after the load; for Full load + CDC at cut over,
  after CDC's final drain), and the triggers a recreated table loses, with their
  ``CREATE TRIGGER``; and that the page header's Run, which opens no dialog when no column
  is excluded, writes the warning about the enabled triggers it fires to the activity log
  but names no trigger on a table it drops (its job line reads only the tables it appends
  to), so the manual points to the Full Load step's dialog for those.
* Section 4.4's Triggers row says Start CDC's dialog warns about an enabled trigger on a
  captured table, with its ``DISABLE TRIGGER``, and Retry CDC writes the warning to the
  activity log. It stays the one row of that table that names ``DISABLE TRIGGER``.
* Chapter 2's Replace bullet says the REPLACE confirmation (and Apply to target's Replace)
  names the triggers each dropped table loses, with their definitions to copy, and its
  trigger row says the confirmation names them.
* Section 5.4 has a bullet for a CHECKSUM difference on a table with a trigger, after the
  target-surplus bullet: recover the table as How to recover says (Reload specific tables,
  Drop & reload, CDC stopped), re-run Validation, then re-create the trigger (for CDC at
  cut over), in that order because for CDC Validation comes before Cut over.

Fact pins: the headers the manual quotes are built by ``trigger_notices`` (with "N" for the
count), and the timing and statements it states are what those texts say. Phrases are
matched over the flattened text (ja's has no spaces), so a re-wrap does not break them.
"""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest

from dsql_migrator.core.target_introspector import TargetTrigger
from dsql_migrator.ui.trigger_notices import (
    conflict_triggers_sentence,
    dropped_notice,
    firing_notice,
    replace_triggers_sentence,
    trigger_log_detail,
)
from tests.test_g25_docs import LANGS, MANUAL, _flat, _has, _page

# pg_trigger.tgtype bits: ROW 1, INSERT 4, DELETE 8, UPDATE 16.
_ROW, _INSERT, _DELETE, _UPDATE = 1, 4, 8, 16


def _trigger(name: str, *, table: str = "orders", enabled: str = "O", tgtype: int = 0):
    return TargetTrigger(
        schema="app",
        table=table,
        name=name,
        enabled=enabled,
        definition=f"CREATE TRIGGER {name} AFTER INSERT ON app.{table} FOR EACH ROW "
        "EXECUTE FUNCTION app.audit()",
        tgtype=tgtype or (_ROW | _INSERT | _UPDATE),
    )


_TWO = [_trigger("a_audit"), _trigger("b_audit", table="items")]


def _quoted(header: str) -> str:
    """``header`` as the manual quotes it: its count as N, in italics."""
    assert re.match(r"^2 ", header), header
    return f"*N {header[2:]}*"


def _load_header() -> str:
    return _quoted(firing_notice(_TWO, writer="load", cdc_migration=False)[0])


def _dropped_header() -> str:
    return _quoted(dropped_notice(_TWO, cdc_migration=False)[0])


def _cdc_header() -> str:
    return _quoted(firing_notice(_TWO, writer="cdc", cdc_migration=True)[0])


# -- The facts ------------------------------------------------------------------------------


def test_the_quoted_headers_are_the_notices_headers() -> None:
    assert _load_header() == "*N enabled triggers on tables this load writes*"
    assert _dropped_header() == "*N triggers are dropped with their tables*"
    assert _cdc_header() == "*N enabled triggers on tables CDC writes*"


def test_the_load_warning_lists_the_triggers_the_load_fires_with_their_disable() -> None:
    _header, body, statements = firing_notice(_TWO, writer="load", cdc_migration=False)
    assert statements.splitlines() == [
        "ALTER TABLE app.items DISABLE TRIGGER b_audit;",
        "ALTER TABLE app.orders DISABLE TRIGGER a_audit;",
    ]
    assert "after the load" in body and "cut over" not in body
    _header, body, _statements = firing_notice(_TWO, writer="load", cdc_migration=True)
    assert "at cut over, after CDC's final drain" in body
    # "each enabled trigger the load would fire": a disabled one, or one that fires only on
    # UPDATE (the load only inserts), is not listed.
    assert firing_notice([_trigger("off", enabled="D")], writer="load", cdc_migration=False) is None
    update_only = _trigger("upd", tgtype=_ROW | _UPDATE)
    assert firing_notice([update_only], writer="load", cdc_migration=False) is None


def test_a_dropped_table_lists_its_triggers_with_their_create_trigger() -> None:
    _header, body, definitions = dropped_notice(_TWO, cdc_migration=False)
    assert all(line.startswith("CREATE TRIGGER ") for line in definitions.splitlines())
    assert "after the load" in body
    _header, body, _definitions = dropped_notice(_TWO, cdc_migration=True)
    assert "at cut over, after CDC's final drain" in body


def test_the_header_run_and_retry_cdc_write_the_warning_to_the_activity_log() -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import CDC_TRIGGERS_ACTION, _log_cdc_triggers
    from dsql_migrator.ui.data_migration._full_load_engine import (
        FULL_LOAD_TRIGGERS_ACTION,
        _log_full_load_triggers,
    )

    assert callable(_log_full_load_triggers) and callable(_log_cdc_triggers)
    assert FULL_LOAD_TRIGGERS_ACTION and CDC_TRIGGERS_ACTION
    for writer in ("load", "cdc"):
        detail = trigger_log_detail(_TWO, writer=writer, cdc_migration=False)
        assert detail and "a_audit on app.orders" in detail, writer


def test_the_header_runs_line_names_no_trigger_on_a_table_it_drops(monkeypatch) -> None:
    # Section 3.4: the job line reads only the tables the run appends to, so a table it
    # drops (here app.orders) is not read and its trigger is not named; with every table
    # dropped there is no line at all.
    from dsql_migrator.core.models import TargetConnectionConfig
    from dsql_migrator.ui.data_migration import _full_load_engine as engine

    events: list = []
    reads: list = []
    monkeypatch.setattr(engine, "log_activity", lambda _c, _a, **kw: events.append(kw))

    def _read(asked, *, connection_factory):
        reads.append(list(asked))
        return {t.qualified_table: (t,) for t in _TWO if t.qualified_table in asked}

    monkeypatch.setattr(engine, "target_triggers", _read)

    def _inputs(replaced):
        return SimpleNamespace(
            target_config=TargetConnectionConfig(cluster_endpoint="c.dsql.example",
                                                 region="us-east-1"),
            aws_profile=None,
            is_cdc_migration=False,
            replaces=lambda name: name in replaced,
        )

    tables = ["app.orders", "app.items"]
    engine._log_full_load_triggers(_inputs({"app.orders"}), SimpleNamespace(), tables)
    assert reads == [["app.items"]]
    (kw,) = events
    assert "b_audit on app.items" in kw["detail"] and "a_audit" not in kw["detail"]
    events.clear()
    reads.clear()
    engine._log_full_load_triggers(_inputs(set(tables)), SimpleNamespace(), tables)
    assert reads == [] and events == []


def test_the_replace_confirmations_give_the_timing_the_manual_gives() -> None:
    found = {"app.orders": (_TWO[0],)}
    timing = "after the data load (for a CDC migration, at cut over, after the final drain)"
    assert timing in replace_triggers_sentence(found)
    assert timing in conflict_triggers_sentence(found)


# -- Section 3.4 ----------------------------------------------------------------------------

_SECTION_3_4 = {
    "en": (
        "**Triggers on the target tables.**",
        "Before a run starts, its dialog reads the triggers on the tables you ticked",
        "On a table the run loads without recreating it, each enabled trigger the load would "
        "fire is listed",
        "with its `ALTER TABLE … DISABLE TRIGGER …` statement. Run the statements on Aurora "
        "DSQL one at a time before you start, and enable the triggers again after the load "
        "(for Full load + CDC, at cut over, after CDC's final drain",
        "A table the run drops and recreates (a **Drop & reload**, or any table the dialog "
        "says it recreates) loses its triggers",
        "with the `CREATE TRIGGER` of each, to run after the load (for Full load + CDC, at cut "
        "over, after CDC's final drain).",
        "The page header's **Run**, which opens no dialog when no column is excluded, writes "
        "the warning about the enabled triggers it fires to the activity log. It names no "
        "trigger on a table it drops: to see those, start the run from the Full Load step, "
        "whose dialog lists them.",
    ),
    "ko": (
        "**타깃 테이블의 트리거.**",
        "실행을 확인하는 대화 상자는 시작하기 전에 체크한 테이블의 트리거를 읽습니다",
        "다시 만들지 않고 적재하는 테이블에서는 적재가 실행시킬 활성 트리거를 하나하나 나열하고",
        "각각의 `ALTER TABLE … DISABLE TRIGGER …` 구문을 보여 줍니다. 시작하기 전에 Aurora "
        "DSQL에서 이 구문을 한 번에 하나씩 실행하고, 적재가 끝나면 트리거를 다시 활성화하세요(Full "
        "load + CDC라면 CDC의 최종 드레인 후 cut over 시점에",
        "적재가 삭제하고 다시 만드는 테이블(**Drop & reload**, 또는 대화 상자가 다시 만든다고 알려 "
        "주는 테이블)은 트리거를 잃습니다",
        "각각의 `CREATE TRIGGER`를 보여 주니, 적재가 끝난 뒤에(Full load + CDC라면 CDC의 최종 "
        "드레인 후 cut over 시점에) 실행하세요.",
        "페이지 헤더의 **Run**은 컬럼 제외가 없으면 대화 상자를 열지 않지만, 실행시킬 활성 트리거에 "
        "대한 경고를 활동 로그에 남깁니다. 삭제하는 테이블의 트리거는 알려 주지 않으므로, 그 트리거를 "
        "보려면 트리거를 나열하는 대화 상자가 열리는 Full Load 단계에서 실행을 시작하세요.",
    ),
    "ja": (
        "**ターゲットのテーブルのトリガー。**",
        "実行を確認するダイアログは、開始の前に、チェックしたテーブルのトリガーを読み取ります",
        "作り直さずにロードするテーブルでは、ロードが起動させる有効なトリガーをそれぞれ一覧し",
        "その `ALTER TABLE … DISABLE TRIGGER …` を示します。開始する前に、これらのステートメントを "
        "Aurora DSQL で 1 つずつ実行し、ロードが終わったらトリガーを有効に戻します (Full load + CDC "
        "なら CDC の最終ドレインの後、カットオーバー時に",
        "ロードが削除して作り直すテーブル (**Drop & reload**、またはダイアログが作り直すと示す"
        "テーブル) はトリガーを失います",
        "それぞれの `CREATE TRIGGER` を示すので、ロードが終わってから (Full load + CDC なら CDC の"
        "最終ドレインの後、カットオーバー時に) 実行してください。",
        "ページヘッダーの **Run** は、列の除外がないときはダイアログを開きませんが、起動させる"
        "有効なトリガーについての警告をアクティビティログに書き込みます。削除するテーブルの"
        "トリガーは示さないため、それを確認するには、トリガーを一覧するダイアログが開く "
        "Full Load ステップから実行を開始してください。",
    ),
}


def _section(lang: str, page: str, start: str, end: str) -> str:
    text = _page(lang, page)
    return text.split(_flat(lang, start), 1)[1].split(_flat(lang, end), 1)[0]


@pytest.mark.parametrize("lang", LANGS)
def test_3_4_says_what_the_full_load_dialog_shows_about_triggers(lang: str) -> None:
    section = _section(lang, "03-full-load.md", "## 3.4", "## 3.5")
    for phrase in _SECTION_3_4[lang]:
        assert _has(lang, section, phrase), (lang, phrase)
    assert _has(lang, section, f"({_load_header()})"), lang
    assert _has(lang, section, f"({_dropped_header()})"), lang
    # The paragraph follows the index builds (it does not split them).
    assert section.index(_flat(lang, _SECTION_3_4[lang][0])) > section.index(
        _flat(lang, "*Secondary indexes not created yet (N table(s))*")
    ), lang


# -- Section 4.4 ----------------------------------------------------------------------------

_SECTION_4_4 = {
    "en": (
        "Start CDC's dialog warns about each enabled trigger on a captured table that CDC's "
        "writes would fire",
        "with its `DISABLE TRIGGER` statement; Retry CDC, which opens no dialog, writes the "
        "warning to the activity log.",
    ),
    "ko": (
        "Start CDC의 대화 상자는 캡처하는 테이블에서 CDC의 쓰기가 실행시킬 활성 트리거를 하나하나 경고하고",
        "그 `DISABLE TRIGGER` 구문을 보여 주며, 대화 상자를 열지 않는 Retry CDC는 같은 경고를 활동 "
        "로그에 남깁니다.",
    ),
    "ja": (
        "Start CDC のダイアログは、キャプチャするテーブルで CDC の書き込みが起動させる有効なトリガーを"
        "それぞれ警告し",
        "その `DISABLE TRIGGER` のステートメントを示します。ダイアログを開かない Retry CDC は、同じ警告を"
        "アクティビティログに書き込みます。",
    ),
}


def _triggers_row(lang: str) -> str:
    """Section 4.4's one table row that names ``DISABLE TRIGGER`` (each row is one line)."""
    text = (MANUAL / lang / "04-cdc-and-dsql-constraints.md").read_text(encoding="utf-8")
    section = text.split("## 4.4", 1)[1].split("## 4.5", 1)[0]
    rows = [
        line for line in section.splitlines()
        if line.startswith("| **") and "DISABLE TRIGGER" in line
    ]
    assert len(rows) == 1, (lang, rows)
    return _flat(lang, rows[0])


@pytest.mark.parametrize("lang", LANGS)
def test_4_4_says_start_cdc_warns_and_retry_cdc_logs(lang: str) -> None:
    row = _triggers_row(lang)
    for phrase in _SECTION_4_4[lang]:
        assert _has(lang, row, phrase), (lang, phrase)
    assert _has(lang, row, f"({_cdc_header()})"), lang
    # What the row already said stays.
    for kept in ("`ENABLE TRIGGER`", "**Drop & reload**", "Replace"):
        assert _has(lang, row, kept), (lang, kept)


# -- Chapter 2 ------------------------------------------------------------------------------

_REPLACE_BULLET = {
    "en": "**Confirm REPLACE**. This confirmation, and the **Replace** choice of **Apply to "
    "target**, also name the triggers each dropped table loses, with the `CREATE TRIGGER` of "
    "each to copy: run them after the data load (for a CDC migration, at cut over, after the "
    "final drain).",
    "ko": "**Confirm REPLACE**를 요청합니다. 이 확인 창과 **Apply to target**의 **Replace** 선택은 "
    "삭제되는 각 테이블이 잃는 트리거도 알려 주고, 각각의 `CREATE TRIGGER`를 복사할 수 있게 보여 "
    "줍니다: 데이터 적재가 끝난 뒤에(CDC 마이그레이션이라면 최종 드레인 후 cut over 시점에) "
    "실행하세요.",
    "ja": "**Confirm REPLACE** を求めます。この確認と **Apply to target** の **Replace** の選択は、"
    "削除される各テーブルが失うトリガーも示し、それぞれの `CREATE TRIGGER` をコピーできるように"
    "表示します: データのロードが終わってから (CDC マイグレーションなら最終ドレインの後、"
    "カットオーバー時に) 実行してください。",
}
_TRIGGER_ROW = {
    "en": "A **Drop & reload**, or Replace in Schema Conversion, drops a table's triggers, and "
    "its confirmation names them with their definitions: re-create them afterwards.",
    "ko": "**Drop & reload**나 Schema Conversion의 Replace는 테이블의 트리거도 함께 삭제하고 그 확인 "
    "창이 트리거와 정의를 알려 주니, 그 뒤에 다시 만드세요.",
    "ja": "**Drop & reload**、または Schema Conversion の Replace はテーブルのトリガーも削除し、"
    "その確認がトリガーとその定義を示すので、その後で作り直してください。",
}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_2_says_the_replace_confirmation_names_the_dropped_triggers(lang: str) -> None:
    page = MANUAL / lang / "02-evaluation-and-schema-conversion.md"
    text = page.read_text(encoding="utf-8")
    review = text.split("## 2.2", 1)[1].split("## 2.3", 1)[0]
    assert _has(lang, _flat(lang, review), _REPLACE_BULLET[lang]), lang
    # Section 2.4's row for triggers and routines (each table row is one line).
    reference = text.split("## 2.4", 1)[1].split("## 2.5", 1)[0]
    (row,) = [
        line for line in reference.splitlines()
        if line.startswith("| ") and "`TRIGGER_UNSUPPORTED`" in line and "`PROC_PLPGSQL`" in line
    ]
    assert _has(lang, _flat(lang, row), _TRIGGER_ROW[lang]), (lang, row[-300:])


# -- Section 5.4 ----------------------------------------------------------------------------

_CHECKSUM_BULLET = {
    "en": "A CHECKSUM difference on a table that has a trigger on Aurora DSQL: a trigger enabled "
    "while the load or CDC wrote may have changed the copied rows. Recover the table as **How "
    "to recover** below says (**Reload specific tables**, choosing **Drop & reload**, with CDC "
    "stopped for a CDC migration), then re-run Validation; the reload drops the trigger, so "
    "re-create it after the load (for CDC, at cut over after the final drain).",
    "ko": "Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이: 적재나 CDC가 쓰는 동안 활성화되어 "
    "있던 트리거가 복사된 행을 바꿨을 수 있습니다. 아래 **How to recover**가 알려 주는 대로 "
    "테이블을 복구한 뒤(**Reload specific tables**에서 **Drop & reload** 선택, CDC "
    "마이그레이션이라면 CDC를 멈춘 채) Validation을 다시 실행하세요. 다시 적재하면 트리거가 "
    "삭제되므로, 적재가 끝난 뒤에(CDC라면 최종 드레인 후 cut over 시점에) 트리거를 다시 만드세요.",
    "ja": "Aurora DSQL にトリガーがあるテーブルの CHECKSUM の差異: ロードまたは CDC の書き込み中に"
    "有効だったトリガーが、コピーされた行を変更した可能性があります。下の **How to recover** の"
    "とおりにテーブルを復旧し（**Reload specific tables** で **Drop & reload** を選択。CDC 移行"
    "では CDC を停止して）、Validation を再実行してください。再ロードでトリガーは削除されるため、"
    "ロードが終わってから（CDC ならカットオーバー時、最終ドレインの後に）作り直してください。",
}
# The bullet before it, and the rule of thumb after the bullets.
_SURPLUS = {"en": "A **target surplus**", "ko": "**타깃 잉여**", "ja": "**ターゲット超過**"}
_RULE_OF_THUMB = {"en": "**Rule of thumb:**", "ko": "**경험칙:**", "ja": "**経験則:**"}
# Re-run Validation, then re-create the trigger: for CDC, Validation (Step 4) comes before
# Cut over (Step 5), where the trigger is re-created.
_ORDER = {
    "en": ("then re-run Validation", "re-create it after the load"),
    "ko": ("Validation을 다시 실행하세요", "트리거를 다시 만드세요"),
    "ja": ("Validation を再実行してください", "作り直してください"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_how_to_recover_a_table_a_trigger_changed(lang: str) -> None:
    section = _section(lang, "05-validation.md", "## 5.4", "## 5.5")
    bullet = _flat(lang, _CHECKSUM_BULLET[lang])
    assert bullet in section, lang
    at = section.index(bullet)
    assert section.index(_flat(lang, _SURPLUS[lang])) < at, lang
    assert at < section.index(_flat(lang, _RULE_OF_THUMB[lang])), lang
    recover, recreate = (_flat(lang, phrase) for phrase in _ORDER[lang])
    assert bullet.index(recover) < bullet.index(recreate), lang
    # The path it names is the How to recover card's per-table reload.
    card = section.split(_flat(lang, "**How to recover**"), 2)[2]
    assert _has(lang, card, "**Reload specific tables**"), lang
    assert _has(lang, card, "**Drop & reload**"), lang
