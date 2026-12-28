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
* Section 5.4 has a bullet for a CHECKSUM difference on a table with a trigger. (v0.1.597:
  Validation names such triggers, and the bullet says so; its text pin moved to
  tests/test_manual_v597.py.) The fact pin below stays: How to recover gives Full load only
  the bullet's per-table Drop & reload for such a mismatch (v0.1.597: it gave an append),
  and a CDC type a Drop & reload of every table, which the bullet says.
* (step 10) Chapter 10's runbooks point (section 10.4) to the Cut over blocks: *Before you repoint:
  re-create triggers and routines* (each trigger and routine Evaluation found) and its
  **Check Aurora DSQL**, shown only when Evaluation found a trigger, or a routine other than
  an aggregate or window function, which gives the ``ENABLE TRIGGER`` of each disabled
  trigger, the ones disabled when a dialog warned included (otherwise enable them yourself);
  and *Before you repoint: set the session time zone* with its ``SET TIME ZONE``. Chapter 2's
  time-zone paragraph says the Cut over step repeats the statement, and, for a zone
  Evaluation could not tell, what to run and how a MySQL source changes its clock defaults
  on Aurora DSQL once the rows are loaded. (Step 10 follow-up) 10.4 says so too, without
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
        "### Triggers on the target tables",
        "The start dialog lists the triggers of the tables you ticked",
        "Before you start, run each listed `ALTER TABLE … DISABLE TRIGGER …` statement, one at a "
        "time. Enable the triggers again afterward.",
        "The run drops and recreates these tables, so their triggers are lost.",
        "Save the listed `CREATE TRIGGER` statements. Run them afterward.",
        "For **Full load + CDC**, it means at cut over, after CDC's final drain",
        "**Start migration** in the page header (**Re-run migration** after the first run) opens "
        "the same dialog",
        "The next dialog starts on **Append** again.",
        "there the header button runs a load with no dialog",
        "The activity log gets the trigger warning",
        "The button refuses to run while you exclude columns, or while a table read in parts "
        "still waits for CDC",
        "Switch the migration type to Full load + CDC and run the load there.",
    ),
    "ko": (
        "### 타깃 테이블의 트리거",
        "시작 대화 상자에는 체크한 테이블의 트리거가 나옵니다",
        "시작하기 전에, 목록에 있는 `ALTER TABLE … DISABLE TRIGGER …` 문을 한 번에 하나씩 "
        "실행합니다. 나중에 트리거를 다시 활성화합니다.",
        "테이블을 삭제하고 다시 만들기 때문에 트리거가 없어집니다",
        "목록에 있는 `CREATE TRIGGER` 문을 저장해 두었다가 나중에 실행합니다.",
        "**Full load + CDC**라면 cut over에서 CDC의 최종 드레인이 끝난 뒤입니다",
        "페이지 헤더의 **Start migration**(첫 실행 뒤에는 **Re-run migration**)이 같은 대화 "
        "상자를 엽니다",
        "다음 대화 상자는 다시 **Append**로 시작합니다.",
        "헤더 버튼이 대화 상자 없이 바로 적재를 실행합니다",
        "트리거 경고는 활동 로그에 남습니다",
        "제외한 컬럼이 있거나, 나누어 읽은 테이블이 아직 CDC를 기다리는 동안에는",
        "버튼이 실행을 거부합니다. 마이그레이션 유형을 Full load + CDC로 바꾸고 거기서 적재를 "
        "실행하세요.",
    ),
    "ja": (
        "### ターゲットのテーブルのトリガー",
        "開始ダイアログには、チェックを入れたテーブルのトリガーが表示されます",
        "開始する前に、表示された `ALTER TABLE … DISABLE TRIGGER …` 文を 1 つずつ実行します。後で"
        "トリガーを有効に戻します。",
        "この実行はテーブルを削除して作り直すため、トリガーが失われます。",
        "表示された `CREATE TRIGGER` 文を保存しておき、後で実行します。",
        "**Full load + CDC** では切り替え時、CDC の最終ドレインの後です",
        "ページヘッダーの **Start migration** (最初の実行の後は **Re-run migration**) は、Full Load を"
        "含む移行タイプでは同じダイアログを開きます",
        "次に開くダイアログは、再び **Append** が選ばれた状態で始まります。",
        "ヘッダーのボタンはダイアログを表示せずにロードを実行します",
        "トリガーの警告は、アクティビティログに記録されます",
        "列を除外している間と、分割して読み取ったテーブルが CDC を待っている間は、ボタンは実行を拒否します",
        "移行タイプを Full load + CDC に切り替えて、そこでロードを実行してください。",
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
    assert _has(lang, section, _load_header()), lang
    assert _has(lang, section, _dropped_header()), lang
    # The paragraph follows the index builds (it does not split them).
    assert section.index(_flat(lang, _SECTION_3_4[lang][0])) > section.index(
        _flat(lang, "*Secondary indexes not created yet (N table(s))*")
    ), lang


# -- Section 4.4 ----------------------------------------------------------------------------

_SECTION_4_4 = {
    "en": (
        "Start CDC's dialog warns about each enabled trigger that CDC's writes would fire",
        "gives the statement that disables it",
        "writes the warning to the activity log",
    ),
    "ko": (
        "Start CDC의 대화 상자는 CDC의 쓰기로 실행될 활성 트리거를 하나씩 경고합니다",
        "트리거를 비활성화하는 SQL 문도 함께 보여 줍니다",
        "이 경고를 활동 로그에 남깁니다",
    ),
    "ja": (
        "CDC の書き込みで起動する有効なトリガーがあると、Start CDC のダイアログがそれぞれについて警告します",
        "トリガーを無効にする文も表示されます",
        "警告はアクティビティログに書き込まれます",
    ),
}


def _triggers_row(lang: str) -> str:
    """Section 4.4's "Triggers and routines" sub-section."""
    text = (MANUAL / lang / "04-cdc-and-dsql-constraints.md").read_text(encoding="utf-8")
    section = text.split("## 4.4", 1)[1].split("## 4.5", 1)[0]
    head = {"en": "Triggers and routines", "ko": "트리거와 루틴", "ja": "トリガーとルーチン"}[lang]
    return _flat(lang, section.split(f"### {head}\n", 1)[1].split("\n### ", 1)[0])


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
    "en": "lists those triggers, with the `CREATE TRIGGER` of each to copy. Run them after the "
    "data load, or at cut over after the final drain for a CDC migration.",
    "ko": "확인 창에는 삭제될 트리거와 각각의 `CREATE TRIGGER`가 나오므로 복사해 둘 수 있습니다. 이 "
    "SQL 문은 데이터 적재가 끝난 뒤에 실행하세요. CDC 마이그레이션이라면 최종 드레인 후 cut over "
    "시점에 실행합니다.",
    "ja": "確認画面には、削除されるトリガーが一覧表示されます。それぞれの `CREATE TRIGGER` もコピー"
    "できます。これらは、データのロードが終わった後に実行してください。CDC を使う移行では、"
    "切り替え時に、最終ドレインの後で実行します。",
}
_TRIGGER_ROW = {
    "en": "A **Drop & reload**, or **Replace** in Schema Conversion, drops a table's triggers.",
    "ko": "**Drop & reload**, 그리고 Schema Conversion의 **Replace**는 테이블의 트리거를 삭제합니다. "
    "확인 창에 트리거 이름과 정의가 나오므로 나중에 다시 만들 수 있습니다.",
    "ja": "**Drop & reload** と、Schema Conversion の **Replace** は、テーブルのトリガーを削除します。",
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
    heading = {"en": "#### Triggers and routines\n", "ko": "#### 트리거와 루틴\n",
               "ja": "#### トリガーとルーチン\n"}.get(lang)
    if heading:  # its own section, which the row links to
        row = reference.split(heading, 1)[1].split("\n#", 1)[0]
    assert _has(lang, _flat(lang, row), _TRIGGER_ROW[lang]), (lang, row[-300:])


# -- Section 5.4 ----------------------------------------------------------------------------

@pytest.mark.parametrize("mtype", ["full_load_only", "full_load_and_cdc"])
def test_fact_how_to_recover_reloads_a_row_a_trigger_changed_with_drop_and_reload(mtype) -> None:
    # What section 5.4's bullet says of the card: a row a trigger changed matches in count and
    # key (no extra target row), so for Full load only the card gives the bullet's own
    # Reload specific tables with Drop & reload (v0.1.597: it gave the Start/Re-run backfill,
    # an append that kept the changed rows), and for a CDC type whose stack streamed the same
    # for a few tables, or a re-run of every table from a new start point, choosing Drop & reload.
    from dsql_migrator.ui.data_migration import MigrationType
    from tests.test_v597_recovery_checksum_only import _CHECKSUM_ONLY, _card, _steps

    mt = MigrationType(mtype)
    ui = _card(_CHECKSUM_ONLY, migration_type=mt,
               cdc_stack_streamed=mt is not MigrationType.FULL_LOAD_ONLY)
    joined = " ".join(_steps(ui))
    assert "click Start/Re-run to backfill the missing rows" not in joined
    if mt is MigrationType.FULL_LOAD_ONLY:
        assert "click 'Reload specific tables…'" in joined
        assert "choose 'Drop & reload'" in joined
    else:
        # The re-run of every table is the steps; the reload of a few tables is named before
        # them, as section 5.4 does.
        assert "Reload specific tables" not in joined
        assert "If only a few tables differ, reload only those" in ui.texts
        assert "Delete CDC infrastructure" in joined and "choose 'Drop & reload'" in joined
        assert "every selected table is reloaded from a new start point" in joined


# -- Section 10.4 (step 10) ------------------------------------------------------------------

_OBJECTS_LABEL = "Before you repoint: re-create triggers and routines"
_TIME_ZONE_LABEL = "Before you repoint: set the session time zone"
_CHECK_BUTTON = "Check Aurora DSQL"
_NOT_FOUND = "not found under this name"

def test_the_cut_over_blocks_are_the_ones_the_manual_names() -> None:
    """The labels, the button and the status 10.4 quotes are what the Cut over screen shows,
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
    """10.4's "including the ones you disabled when the ... dialog warned": a disabled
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


def test_the_check_is_offered_whether_or_not_evaluation_found_a_trigger() -> None:
    """10.4's "It is there whether or not Evaluation found a trigger": a migrated table is
    enough. An aggregate or a window function is never looked up by name."""
    from dsql_migrator.core.models import ObjectType
    from dsql_migrator.ui.cutover_objects import cutover_source_objects, has_objects_to_check

    from tests.test_cutover_objects import _report, _routine, _trigger

    assert has_objects_to_check((), inventory_tables=["app.orders"])
    assert not has_objects_to_check(())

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


# What the shared part says of the check and of the loaded rows.
_10_4_SHARED = {
    "en": (
        f"**{_CHECK_BUTTON}**. It only reads the catalog", "which triggers are disabled",
        "disabled or replica-only on the source", "The loaded rows do not change",
    ),
    "ko": (
        f"**{_CHECK_BUTTON}**을 선택합니다. 카탈로그를 읽기만 합니다",
        "어떤 트리거가 비활성화되어 있는지", "소스에서 비활성화되었거나 replica 전용인",
        "이미 적재된 행은 바뀌지 않습니다",
    ),
    "ja": (
        f"**{_CHECK_BUTTON}** を選択します。カタログを読み取るだけで、何も変更しません",
        "無効になっているトリガーが表示されます", "ソースで無効またはレプリカ専用になっている",
        "ロード済みの行は変わりません",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_10_4_points_to_the_cut_over_blocks(lang: str) -> None:
    # FAILS WITHOUT THE FIX: chapter 10 said the Cut over step does not list the triggers and gave
    # no session time zone at all.
    # Both runbooks link to one shared part, which holds each Cut over block once.
    facts = _10_4_SHARED[lang]
    shared = _section(lang, "10-cut-over.md", "## 10.4 ", "## 10.5 ")
    for fact in (*facts, f"*{_NOT_FOUND}*", "SET TIME ZONE 'Asia/Seoul'",
                 "(now() AT TIME ZONE 'UTC')", "ALTER COLUMN <column> SET DEFAULT"):
        assert _has(lang, shared, fact), fact


# -- Chapter 2's time-zone paragraph (step 10) -------------------------------------------------

_TIME_ZONE_HEADING = {
    "en": "### Source time zone and server settings",
    "ko": "### 소스 시간대와 서버 설정",
    "ja": "### ソースのタイムゾーンとサーバー設定",
}
_CHAPTER_2_CUT_OVER = {
    "en": "The Cut over step repeats the statement under *Before you repoint: set the session "
    "time zone*.",
    "ko": "Cut over 단계는 *Before you repoint: set the session time zone* 아래에 이 구문을 다시 "
    "보여 줍니다.",
    "ja": "Cut over ステップでも、*Before you repoint: set the session time zone* の下にこの文が"
    "表示されます。",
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
    """10.4's engine-neutral "where the conversion wrote a clock default as (now() AT TIME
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
