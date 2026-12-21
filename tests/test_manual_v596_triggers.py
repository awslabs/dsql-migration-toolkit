# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 9: the manual (en, ko, ja) says what the target-trigger warnings show.

* Section 3.4 says the Full Load dialog lists the enabled triggers the load would fire on
  the tables it loads without recreating them, with the ``ALTER TABLE … DISABLE TRIGGER …``
  of each and when to enable them again (after the load; for Full load + CDC at cut over,
  after CDC's final drain), and the triggers a recreated table loses, with their
  ``CREATE TRIGGER``; and (final review) the page header's **Start migration** /
  **Re-run migration** -- the button's real labels. No page calls that button **Run**.
  (v0.1.597, deliberate update: on a type with a Full Load step the header opens the same
  dialog on the Full Load step, and a Drop & reload counts only for the run whose dialog
  confirmed it -- a cancelled dialog drops nothing and the next one starts on Append; in CDC
  only the header runs with no dialog, writes the warning to the activity log, and refuses
  while a column exclusion is in play or a table read in parts awaits CDC's replay. It used
  to say the header opened no dialog unless a column exclusion was in play and repeated the
  last Drop & reload.)
* Section 4.4's Triggers row says Start CDC's dialog warns about an enabled trigger on a
  captured table, with its ``DISABLE TRIGGER``, and Retry CDC writes the warning to the
  activity log. It stays the one row of that table that names ``DISABLE TRIGGER``.
* Chapter 2's Replace bullet says the REPLACE confirmation (and Apply to target's Replace)
  names the triggers each dropped table loses, with their definitions to copy, and its
  trigger row says the confirmation names them.
* Section 5.4 has a bullet for a CHECKSUM difference on a table with a trigger, after the
  target-surplus bullet: reload that table (Reload specific tables, Drop & reload; for CDC,
  stop CDC first and start it again after), re-run Validation, then re-create the trigger
  (for CDC at cut over), in that order because for CDC Validation comes before Cut over.
  (Final review) It gives that route itself: How to recover gives a re-run of every table
  for such a mismatch (an append for Full load only), which the bullet says.
* (step 10) Section 10.3's runbooks point to the Cut over blocks: *Before you repoint:
  re-create triggers and routines* (each trigger and routine Evaluation found) and its
  **Check Aurora DSQL**, shown only when Evaluation found a trigger, or a routine other than
  an aggregate or window function, which gives the ``ENABLE TRIGGER`` of each disabled
  trigger, the ones disabled when a dialog warned included (otherwise enable them yourself);
  and *Before you repoint: set the session time zone* with its ``SET TIME ZONE``. Chapter 2's
  time-zone paragraph says the Cut over step repeats the statement, and, for a zone
  Evaluation could not tell, what to run and how a MySQL source changes its clock defaults
  on Aurora DSQL once the rows are loaded. (Step 10 follow-up) 10.3 says so too, without
  naming the engine: where the conversion wrote a clock default as ``(now() AT TIME ZONE
  'UTC')``, the block gives the ``ALTER TABLE … ALTER COLUMN … SET DEFAULT`` that keeps the
  loaded rows.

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


def test_the_header_runs_line_names_the_triggers_on_a_table_it_drops(monkeypatch) -> None:
    # The job line names the enabled triggers it fires on a table it appends to
    # (app.items) and, by name only (no CREATE TRIGGER), the trigger on a table it drops
    # (app.orders), with when to re-create it; with every table dropped, only the second.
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
    assert reads == [tables]
    (kw,) = events
    fires, lost = kw["detail"].split(" 1 trigger on a table this load drops and recreates ")
    assert "b_audit on app.items" in fires and "a_audit" not in fires
    assert "a_audit on app.orders" in lost and "Re-create it after the load." in lost
    assert "CREATE TRIGGER" not in kw["detail"]
    events.clear()
    reads.clear()
    engine._log_full_load_triggers(_inputs(set(tables)), SimpleNamespace(), tables)
    (kw,) = events
    assert reads == [tables]
    assert kw["detail"].startswith("2 triggers on tables this load drops and recreates")


def test_the_header_button_the_manual_names_is_the_one_the_step_shows() -> None:
    # Its labels, and (v0.1.597, deliberate update) the dialog rule section 3.4 states: every
    # click on a type with a Full Load step opens the dialog
    # (tests/test_v597_header_opens_start_dialog.py), and a Drop & reload counts only for the
    # run whose dialog confirmed it.
    from dsql_migrator.ui.data_migration import DataMigrationState
    from dsql_migrator.ui.workflow import StepStatus, WorkflowStep, step_run_label

    assert step_run_label(WorkflowStep.DATA_MIGRATION, StepStatus.NOT_STARTED) == "Start migration"
    assert step_run_label(WorkflowStep.DATA_MIGRATION, StepStatus.DONE) == "Re-run migration"
    state = DataMigrationState()
    state.set_tables_with_data(frozenset({"app.orders"}))
    state.set_reload_mode("drop")
    state.clear_exclusion_forced_replace()  # a cancelled dialog
    assert state.take_run_choice()[0] == frozenset()
    state.set_reload_mode("drop")
    state.confirm_exclusion_forced_replace()
    assert state.take_run_choice()[0] == {"app.orders"}
    assert state.take_run_choice()[0] == frozenset() and state.reload_mode == "append"


# A bold **Run** as the page header's button: the button never reads that.
_HEADER_RUN = {
    "en": ("header's **Run**", "page-header **Run**"),
    "ko": ("헤더의 **Run**",),
    "ja": ("ヘッダーの **Run**",),
}


@pytest.mark.parametrize("lang", LANGS)
def test_no_page_calls_the_header_button_run(lang: str) -> None:
    for page in sorted((MANUAL / lang).glob("*.md")):
        text = _flat(lang, page.read_text(encoding="utf-8"))
        for phrase in _HEADER_RUN[lang]:
            assert _flat(lang, phrase) not in text, (lang, page.name, phrase)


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
        "On a migration type with a Full Load step (Full load only, Full load + CDC), the page "
        "header's **Start migration** (**Re-run migration** after the first run) opens the "
        "same dialog on the Full Load step, with these lists. A **Drop & reload** counts only "
        "for the run whose dialog you confirm it in: a cancelled dialog drops nothing, and the "
        "next dialog starts on **Append** again.",
        "CDC only has no Full Load step, so there the header runs the load with no dialog and "
        "writes the warning to the activity log instead: the enabled triggers it fires and, by "
        "name only, the triggers on any table it drops and recreates. While a column exclusion "
        "is in play, or a table the last Full Load read in parts still awaits CDC's replay",
        "it refuses to run and says to switch the migration type to Full load + CDC and run "
        "the load there.",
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
        "Full Load 단계가 있는 마이그레이션 유형(Full load only, Full load + CDC)에서는 페이지 "
        "헤더의 **Start migration**(첫 실행 뒤에는 **Re-run migration**)이 Full Load 단계에서 "
        "같은 대화 상자를 열고, 이 목록도 똑같이 보여 줍니다. **Drop & reload**는 그것을 골라 "
        "확인한 대화 상자의 실행에만 적용됩니다: 취소한 대화 상자는 아무것도 삭제하지 않으며, "
        "다음 대화 상자는 다시 **Append**로 시작합니다.",
        "CDC only에는 Full Load 단계가 없으므로, 거기서는 헤더가 대화 상자 없이 적재를 실행하고 "
        "대신 활동 로그에 경고를 남깁니다: 실행시킬 활성 트리거와, 삭제하고 다시 만드는 테이블의 "
        "트리거 이름입니다. 컬럼 제외가 관련되어 있거나, 마지막 Full Load가 나누어 읽은 테이블이 "
        "아직 CDC의 재생을 기다리는 동안",
        "실행을 거부하고, 마이그레이션 유형을 Full load + CDC로 바꿔 거기서 적재를 실행하라고 "
        "안내합니다.",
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
        "Full Load ステップのある移行タイプ (Full load only、Full load + CDC) では、ページヘッダーの "
        "**Start migration** (最初の実行の後は **Re-run migration**) は、"
        "Full Load ステップで同じダイアログを開き、これらの一覧も同じように示します。"
        "**Drop & reload** は、それを選んで確認したダイアログの実行にだけ適用されます: "
        "キャンセルしたダイアログは何も削除せず、次のダイアログはまた **Append** で始まります。",
        "CDC only には Full Load ステップがないので、そこではヘッダーはダイアログなしでロードを実行し、"
        "代わりに警告をアクティビティログに書き込みます: 起動させる有効なトリガーと、削除して作り直す"
        "テーブルのトリガーの名前です。列の除外が関わる間、または最後の Full Load が分割して読んだ"
        "テーブルがまだ CDC の再生を待つ間",
        "は、実行を拒否し、移行タイプを Full load + CDC に切り替えてそこでロードを実行するよう示します。",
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
    "while the load or CDC wrote may have changed the copied rows. Reload that table on the "
    "Full Load step (**Reload specific tables**, choosing **Drop & reload**; for a CDC "
    "migration, stop CDC first and start it again after the reload), then re-run Validation; "
    "the reload drops the trigger, so re-create it after the load (for CDC, at cut over after "
    "the final drain). **How to recover** below gives a re-run of every table instead, which "
    "for Full load only appends and keeps the changed rows.",
    "ko": "Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이: 적재나 CDC가 쓰는 동안 활성화되어 "
    "있던 트리거가 복사된 행을 바꿨을 수 있습니다. Full Load 단계에서 그 테이블을 다시 적재한 "
    "뒤(**Reload specific tables**에서 **Drop & reload** 선택. CDC 마이그레이션이라면 먼저 CDC를 "
    "멈추고, 다시 적재한 뒤 CDC를 다시 시작) Validation을 다시 실행하세요. 다시 적재하면 트리거가 "
    "삭제되므로, 적재가 끝난 뒤에(CDC라면 최종 드레인 후 cut over 시점에) 트리거를 다시 만드세요. "
    "아래 **How to recover**는 대신 모든 테이블을 다시 실행하는 경로를 안내하며, Full load "
    "only에서는 그 재실행이 append라서 바뀐 행이 그대로 남습니다.",
    "ja": "Aurora DSQL にトリガーがあるテーブルの CHECKSUM の差異: ロードまたは CDC の書き込み中に"
    "有効だったトリガーが、コピーされた行を変更した可能性があります。Full Load ステップでその"
    "テーブルを再ロードし（**Reload specific tables** で **Drop & reload** を選択。CDC 移行では"
    "先に CDC を停止し、再ロードの後に CDC を再開）、Validation を再実行してください。再ロードで"
    "トリガーは削除されるため、ロードが終わってから（CDC ならカットオーバー時、最終ドレインの後に）"
    "作り直してください。下の **How to recover** は代わりにすべてのテーブルの再実行を示し、Full "
    "load only ではその再実行が append なので、変更された行はそのまま残ります。",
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
    # The bullet names the per-table route itself: How to recover does not give it here.
    assert bullet.index(_flat(lang, "**Reload specific tables**")) < bullet.index(recover), lang
    assert not bullet.startswith(_flat(lang, "**How to recover**")), lang


@pytest.mark.parametrize("mtype", ["full_load_only", "full_load_and_cdc"])
def test_fact_how_to_recover_re_runs_every_table_for_a_row_a_trigger_changed(mtype) -> None:
    # What section 5.4's bullet says of the card: a row a trigger changed matches in count and
    # key (no extra target row), so the card's route is a re-run of every table -- for Full
    # load only the Start/Re-run backfill (an append), for a CDC type whose stack streamed a
    # new start point -- never the per-table Reload specific tables the bullet gives.
    from dsql_migrator.ui.data_migration import MigrationType
    from tests.test_g25_fl_r7 import _runbook, _steps

    mt = MigrationType(mtype)
    ui = _runbook(migration_type=mt, cdc_stack_streamed=mt is not MigrationType.FULL_LOAD_ONLY)
    joined = " ".join(_steps(ui))
    assert "Reload specific tables" not in " ".join(ui.texts)
    if mt is MigrationType.FULL_LOAD_ONLY:
        assert "click Start/Re-run to backfill the missing rows" in joined
        assert "Drop & reload" not in joined
    else:
        assert "Delete CDC infrastructure" in joined
        assert "every selected table is reloaded from a new start point" in joined


# -- Section 10.3 (step 10) ------------------------------------------------------------------

_OBJECTS_LABEL = "Before you repoint: re-create triggers and routines"
_TIME_ZONE_LABEL = "Before you repoint: set the session time zone"
_CHECK_BUTTON = "Check Aurora DSQL"
_NOT_FOUND = "not found under this name"

# Full Load only, step 4 (repoint): the triggers-and-routines block and its check.
_10_3_CHECK = {
    "en": (
        "The Cut over step lists each one Evaluation found under *Before you repoint: re-create "
        "triggers and routines*, functions and procedures first, with its grade and "
        "Evaluation's advice",
        "**Check Aurora DSQL**, shown when Evaluation found a trigger, or a routine other than "
        "an aggregate or window function, on the source, reads Aurora DSQL's catalog and "
        "changes nothing.",
        "It says which of them exist there under the same name (one re-created under another "
        "name reads *not found under this name*) and which triggers are disabled, with the "
        "`ALTER TABLE … ENABLE TRIGGER …` of each, including the ones you disabled when the "
        "Full Load dialog warned.",
        "Run that statement for each one you disabled for the load, and leave one the source "
        "has disabled as it is. When the Cut over step shows no check, enable the triggers you "
        "disabled yourself.",
    ),
    "ko": (
        "Cut over 단계가 Evaluation이 찾은 것을 하나하나 *Before you repoint: re-create triggers "
        "and routines* 아래에 함수와 프로시저부터 등급과 Evaluation의 권고와 함께 나열하니",
        "**Check Aurora DSQL**은 Evaluation이 소스에서 트리거나, 집계 함수·윈도 함수가 아닌 루틴을 "
        "찾았을 때 표시되며, Aurora DSQL의 카탈로그를 읽기만 하고 아무것도 바꾸지 않습니다.",
        "그중 어떤 것이 같은 이름으로 있는지(다른 이름으로 다시 만든 것은 *not found under this "
        "name*으로 표시), 어떤 트리거가 비활성화되어 있는지를 각각의 `ALTER TABLE … ENABLE TRIGGER "
        "…`와 함께 알려 주며, Full Load 대화 상자의 경고를 보고 비활성화한 트리거도 포함합니다.",
        "적재를 위해 비활성화한 트리거마다 그 구문을 실행하고, 소스에서 비활성화된 트리거는 그대로 "
        "두세요. Cut over 단계에 이 확인이 없으면 비활성화한 트리거를 직접 활성화하세요.",
    ),
    "ja": (
        "Cut over ステップは、Evaluation が見つけたそれぞれを *Before you repoint: re-create "
        "triggers and routines* の下に、関数とプロシージャを先にして、等級と Evaluation の助言"
        "とともに一覧する",
        "**Check Aurora DSQL** は、Evaluation がソースでトリガー、または集約関数・ウィンドウ関数"
        "以外のルーチンを見つけたときに表示され、Aurora DSQL のカタログを読むだけで何も変更しません。",
        "そのうちどれが同じ名前で存在するか (別の名前で作り直したものは *not found under this "
        "name* と表示)、どのトリガーが無効になっているかを、それぞれの `ALTER TABLE … ENABLE "
        "TRIGGER …` とともに示し、Full Load のダイアログの警告を見て無効にしたトリガーも含みます。",
        "ロードのために無効にしたトリガーごとにそのステートメントを実行し、ソースで無効になっている"
        "トリガーはそのままにします。Cut over ステップにこのチェックがない場合は、無効にしたトリガー"
        "を自分で有効にします。",
    ),
}
# Full Load + CDC, step 5: the same block, and the check as in Full Load only.
_10_3_CDC_CHECK = {
    "en": "**Check Aurora DSQL** works as in step 4 of Full Load only above.",
    "ko": "**Check Aurora DSQL**은 위 Full Load only의 4단계와 같이 동작합니다.",
    "ja": "**Check Aurora DSQL** は上の Full Load only のステップ 4 と同じように動作します。",
}
# Both runbooks: the session time zone.
_10_3_TIME_ZONE = {
    "en": "**Set the session time zone.** When Evaluation reported `SOURCE_TIME_ZONE`, *Before "
    "you repoint: set the session time zone* gives the statement (`SET TIME ZONE "
    "'Asia/Seoul'`) the application runs on every new Aurora DSQL connection; when Evaluation "
    "could not tell the zone, it says to run `SET TIME ZONE` with the zone the application's "
    "sessions use and, where the conversion wrote a clock default as `(now() AT TIME ZONE "
    "'UTC')`, how to change it to that zone on Aurora DSQL (`ALTER TABLE … ALTER COLUMN … SET "
    "DEFAULT`, which keeps the loaded rows).",
    "ko": "**세션 시간대를 설정하세요.** Evaluation이 `SOURCE_TIME_ZONE`을 보고했다면 *Before you "
    "repoint: set the session time zone*이 애플리케이션이 새 Aurora DSQL 연결마다 실행할 "
    "구문(`SET TIME ZONE 'Asia/Seoul'`)을 보여 주고, Evaluation이 시간대를 판별하지 못했다면 "
    "애플리케이션 세션이 쓰는 시간대로 `SET TIME ZONE`을 실행하라고 하고, 변환이 기본값을 "
    "`(now() AT TIME ZONE 'UTC')`로 썼다면 Aurora DSQL에서 그 기본값을 그 시간대로 바꾸는 "
    "방법(적재된 행을 그대로 두는 `ALTER TABLE … ALTER COLUMN … SET DEFAULT`)도 알려 줍니다.",
    "ja": "**セッションのタイムゾーンを設定する。** Evaluation が `SOURCE_TIME_ZONE` を報告した"
    "場合、*Before you repoint: set the session time zone* が、アプリケーションが Aurora DSQL "
    "への新しい接続ごとに実行するステートメント (`SET TIME ZONE 'Asia/Seoul'`) を示します。"
    "Evaluation がタイムゾーンを判別できなかった場合は、アプリケーションのセッションが使う"
    "タイムゾーンで `SET TIME ZONE` を実行するよう示し、変換がデフォルトを "
    "`(now() AT TIME ZONE 'UTC')` として書き込んだ場合は、Aurora DSQL でそのデフォルトをその"
    "タイムゾーンに変更する方法 (ロード済みの行をそのまま保つ `ALTER TABLE … ALTER COLUMN … "
    "SET DEFAULT`) も示します。",
}
_10_3_HEADINGS = {
    "en": ("### Full Load only (a short maintenance freeze)",
           "### Full Load + CDC (near-zero-downtime)", "### Rollback anchor"),
    "ko": ("### Full load only (짧은 점검 동결)", "### Full load + CDC (거의 무중단)", "### 롤백 앵커"),
    "ja": ("### Full Load のみ（短いメンテナンス凍結）", "### Full Load + CDC（ほぼ無停止）",
           "### ロールバックのアンカー"),
}


def _step(lang: str, runbook: str, number: int) -> str:
    """Step ``number`` of a flattened runbook, up to the next one."""
    body = runbook.split(_flat(lang, f" {number}. **"), 1)[1]
    return body.split(_flat(lang, f" {number + 1}. **"), 1)[0]


def _10_3_runbooks(lang: str) -> "tuple[str, str]":
    """Full Load only's step 4 and Full Load + CDC's step 5 (where each repoints)."""
    section = _section(lang, "10-conclusion.md", "## 10.3", "## 10.4")
    full_load_only, with_cdc, rollback = (_flat(lang, h) for h in _10_3_HEADINGS[lang])
    rest = section.split(full_load_only, 1)[1]
    full_load_only_runbook, rest = rest.split(with_cdc, 1)
    cdc_runbook = rest.split(rollback, 1)[0]
    return _step(lang, full_load_only_runbook, 4), _step(lang, cdc_runbook, 5)


def test_the_cut_over_blocks_are_the_ones_the_manual_names() -> None:
    """The labels, the button and the status 10.3 quotes are what the Cut over screen shows,
    and its time-zone statement is the block's."""
    from dsql_migrator.ui.validation import _render_cutover_section

    from tests.test_cutover_objects_ui import _check, _mysql_groups, _Ui
    from tests.test_cutover_time_zone import _resolved
    from tests.test_ui_validation import _cutover_summary, _no_drift

    groups = _mysql_groups()
    for cdc_in_use in (False, True):
        ui = _Ui()
        _render_cutover_section(
            ui, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use, source_objects=groups,
            on_check_objects=lambda: None,
            session_time_zone=_resolved({"time_zone": "Asia/Seoul"}),
        )
        assert _OBJECTS_LABEL in ui.texts and _TIME_ZONE_LABEL in ui.texts, cdc_in_use
        assert ui.buttons(_CHECK_BUTTON), cdc_in_use
        assert "SET TIME ZONE 'Asia/Seoul';" in ui.texts, cdc_in_use
    # A name the check does not find reads "not found under this name".
    ui = _Ui()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=False, source_objects=groups,
        objects_check=_check(groups), on_check_objects=lambda: None,
    )
    assert f"shop.trg_orders_bi — {_NOT_FOUND}" in ui.texts


def test_the_check_lists_a_trigger_disabled_for_the_load_with_its_enable() -> None:
    """10.3's "including the ones you disabled when the ... dialog warned": a disabled
    trigger on a migrated table gets its ENABLE TRIGGER whether or not Evaluation listed it,
    and the screen says to run it only for one disabled for the load or CDC."""
    from tests.test_cutover_objects import _t
    from tests.test_cutover_objects_ui import _check, _mysql_groups

    groups = _mysql_groups()
    check = _check(groups, [
        _t("shop", "orders", "trg_orders_bi", "D"), _t("shop", "orders", "legacy_audit", "D"),
    ])
    assert check.enable_statements == ("ALTER TABLE shop.orders ENABLE TRIGGER trg_orders_bi;",)
    assert check.also_disabled == ("ALTER TABLE shop.orders ENABLE TRIGGER legacy_audit;",)
    from dsql_migrator.ui.cutover import _ENABLE_INTRO

    assert "for each one you disabled for the load or CDC" in _ENABLE_INTRO
    assert "leave one that is disabled or replica-only on the source as it is" in _ENABLE_INTRO


def test_the_check_is_offered_for_a_trigger_or_a_routine_other_than_an_aggregate() -> None:
    """10.3's "shown when Evaluation found a trigger, or a routine other than an aggregate or
    window function": the screen offers the check only when a group is checked."""
    from dsql_migrator.core.models import ObjectType
    from dsql_migrator.ui.cutover_objects import cutover_source_objects

    from tests.test_cutover_objects import _report, _routine, _trigger

    def _checked(**found) -> bool:
        report = _report(is_postgres=True, tables=["app.orders"], **found)
        return any(group.checked for group in cutover_source_objects(report, is_postgres=True))

    assert _checked(triggers=[_trigger("app.orders.set_upd")])
    assert _checked(routines=[_routine("app.f()", unsupported_kind="LANGUAGE plpython3u function")])
    assert _checked(routines=[_routine("app.p()", ObjectType.PROCEDURE)])
    assert not _checked(routines=[
        _routine("app.agg(integer)", unsupported_kind="aggregate"),
        _routine("app.win(integer)", unsupported_kind="window function"),
    ])


@pytest.mark.parametrize("lang", LANGS)
def test_10_3_points_to_the_cut_over_blocks(lang: str) -> None:
    # FAILS WITHOUT THE FIX: 10.3 said the Cut over step does not list the triggers and gave
    # no session time zone at all.
    full_load_only, with_cdc = _10_3_runbooks(lang)
    for phrase in _10_3_CHECK[lang]:
        assert _has(lang, full_load_only, phrase), (lang, phrase)
    assert _has(lang, with_cdc, f"*{_OBJECTS_LABEL}*"), lang
    assert _has(lang, with_cdc, _10_3_CDC_CHECK[lang]), lang
    for step in (full_load_only, with_cdc):
        assert _has(lang, step, _10_3_TIME_ZONE[lang]), lang
        assert _has(lang, step, f"*{_TIME_ZONE_LABEL}*"), lang
    assert _has(lang, full_load_only, f"*{_NOT_FOUND}*"), lang


# -- Chapter 2's time-zone paragraph (step 10) -------------------------------------------------

_TIME_ZONE_HEADING = {
    "en": "### Source time zone and server settings",
    "ko": "### 소스 시간대와 서버 설정",
    "ja": "### ソースのタイムゾーンとサーバー設定",
}
_CHAPTER_2_CUT_OVER = {
    "en": "The Cut over step repeats the statement under *Before you repoint: set the session "
    "time zone*; for an advisory item it says what to run, and on a MySQL source how to change "
    "those defaults on Aurora DSQL once the rows are loaded (`ALTER TABLE … ALTER COLUMN … SET "
    "DEFAULT`, which keeps them).",
    "ko": "Cut over 단계는 *Before you repoint: set the session time zone* 아래에 이 구문을 다시 "
    "보여 주며, 권고 항목이라면 무엇을 실행할지를, MySQL 소스라면 행을 적재한 뒤 Aurora DSQL에서 "
    "그 기본값들을 바꾸는 방법(행을 그대로 두는 `ALTER TABLE … ALTER COLUMN … SET DEFAULT`)도 "
    "알려 줍니다.",
    "ja": "Cut over ステップは *Before you repoint: set the session time zone* の下にこの"
    "ステートメントをもう一度示し、アドバイザリー項目なら何を実行するかを、MySQL ソースなら行を"
    "ロードした後に Aurora DSQL でそれらのデフォルトを変更する方法 (行をそのまま保つ "
    "`ALTER TABLE … ALTER COLUMN … SET DEFAULT`) も示します。",
}


def test_the_advisory_block_says_what_to_run_and_how_mysql_changes_its_defaults() -> None:
    """The facts chapter 2's sentence rests on: when Evaluation could not tell the zone, the
    block says to run SET TIME ZONE with the sessions' zone, and, for a MySQL source only,
    how to change the clock defaults with ALTER COLUMN ... SET DEFAULT."""
    from tests.test_cutover_time_zone import (
        _ADVISORY,
        _MYSQL_DEFAULTS,
        _MYSQL_SYSTEM,
        _PG,
        _PG_POSIX_RULE,
        _block,
        _resolved,
    )
    from tests.test_cutover_time_zone import _section as _time_zone_section

    mysql = _block(_time_zone_section(_resolved(_MYSQL_SYSTEM)))
    assert _ADVISORY in mysql and _MYSQL_DEFAULTS in mysql
    assert "ALTER TABLE ... ALTER COLUMN ... SET DEFAULT" in _MYSQL_DEFAULTS
    assert "keeps the loaded rows" in _MYSQL_DEFAULTS
    postgres = _block(
        _time_zone_section(_resolved(_PG_POSIX_RULE, _PG), source_engine="PostgreSQL")
    )
    assert _ADVISORY in postgres and _MYSQL_DEFAULTS not in postgres


def test_the_advisory_block_gives_the_set_default_where_a_default_was_written_in_utc() -> None:
    """10.3's engine-neutral "where the conversion wrote a clock default as (now() AT TIME
    ZONE 'UTC')": of the advisory blocks, exactly the ones whose finding says the conversion
    wrote that default (a MySQL source's) give the ALTER COLUMN ... SET DEFAULT, and one that
    says "in UTC" without it (a PostgreSQL source's, carried as written) does not."""
    from tests.test_cutover_time_zone import (
        _ADVISORY,
        _ADVISORY_CASES,
        _MYSQL_DEFAULTS,
        _PG,
        _block,
        _resolved,
    )
    from tests.test_cutover_time_zone import _section as _time_zone_section

    utc_default = "(now() AT TIME ZONE 'UTC')"
    seen = set()
    for source_type, settings in _ADVISORY_CASES:
        engine = "PostgreSQL" if source_type is _PG else "MySQL"
        block = _block(
            _time_zone_section(_resolved(settings, source_type), source_engine=engine)
        )
        assert _ADVISORY in block, settings
        says_utc_default = any(utc_default in text for text in block if text != _MYSQL_DEFAULTS)
        assert (_MYSQL_DEFAULTS in block) == says_utc_default, settings
        seen.add(says_utc_default)
    assert seen == {True, False}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_2_says_the_cut_over_step_repeats_the_time_zone_statement(lang: str) -> None:
    # FAILS WITHOUT THE FIX: chapter 2 gave the statement, and the Cut over step did not.
    paragraph = _section(
        lang, "02-evaluation-and-schema-conversion.md", _TIME_ZONE_HEADING[lang], "## 2.5"
    )
    assert _has(lang, paragraph, _CHAPTER_2_CUT_OVER[lang]), lang
