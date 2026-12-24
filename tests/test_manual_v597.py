# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597: the manual (en, ko, ja) follows the release's fixes.

* Chapter 2's array row: an array of a domain arrives NULL under CDC, whatever the domain is
  built on; Evaluation does not report it, the Data Migration step's CDC check does.
* Section 5.4's CHECKSUM-and-trigger bullet: when the table's row counts match, Validation
  names the triggers Aurora DSQL has on it, with what to do; with CDC only, switch the
  migration type to Full load + CDC before the reload, and with CDC only and no Full Load
  record follow How to recover (it used to say only "reload that table on the Full Load
  step", which CDC only does not have); otherwise How to recover gives the same reload for
  Full load only (it used to say an append that keeps the changed rows).
* Section 5.4's How to recover table: for Full load only, a table whose row counts match but
  whose CHECKSUM differs gets Reload specific tables, choosing Drop & reload, after Retry
  unfinished tables if the Full Load step shows it (it offers Reload specific tables only once
  no table is left unfinished).
* Chapter 6: Deploy CDC infrastructure, Start CDC and Retry CDC refuse, before anything is
  created, a MySQL table whose database, table or a column CDC sends has a name over 63
  bytes, and Evaluation and Schema Conversion say so first.
* Section 9.1, MySQL: a SET of several settings becomes one SET per setting; the bit
  operators keep MySQL's reading in parentheses (and MySQL computes them in unsigned 64
  bits), a chain of comparisons or a ``!`` in parentheses or cast to an integer; a bit-value
  or hexadecimal literal is flagged; ``!qty`` is a number tested as a condition.
* Section 9.1, PostgreSQL: a SET or BEGIN Aurora DSQL refuses, or a set_config() of such a
  parameter, is flagged; a continued N'', B'' or X'' string becomes one string, and an E'' /
  U&'' one is copied with a ``--`` comment between the parts; a bit string is flagged.
* FAQ Q29 no longer says the KMS key setting is untested on a live deployment.

Each sentence's pin sits next to a check of the fact it states, against the real code (no
database, no AWS). Phrases are matched over the flattened text (ja's has no spaces), so a
re-wrap does not break them.
"""

from __future__ import annotations

import inspect

import pytest

from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.mysql_view_sql import table_type_index
from dsql_migrator.core.query_converter import QueryConverter
from tests.test_g25_docs import LANGS, MANUAL, _flat, _has, _page

AUTO, MANUAL_GRADE = Classification.AUTO, Classification.MANUAL
MYSQL, POSTGRES = SourceType.MYSQL, SourceType.POSTGRES


def _between(lang: str, page: str, start: str, end: str) -> str:
    text = _page(lang, page)
    return text.split(_flat(lang, start), 1)[1].split(_flat(lang, end), 1)[0]


# -- Chapter 2: an array of a domain --------------------------------------------------------

_ARRAY_OF_A_DOMAIN = {
    "en": "and so does an array of a domain, whatever the domain is built on: Evaluation does "
    "not report it, but the Data Migration step's CDC check (*Every column's type can be "
    "carried by CDC*) does.",
    "ko": "도메인의 배열도 그 도메인이 어떤 타입 위에 만들어졌든 NULL로 도착합니다: Evaluation은 "
    "이를 보고하지 않지만, Data Migration 단계의 CDC 검사(*Every column's type can be carried "
    "by CDC*)는 보고합니다.",
    "ja": "ドメインの配列も、そのドメインがどの型の上に作られていても NULL で届きます: Evaluation "
    "はこれを報告しませんが、Data Migration ステップの CDC チェック (*Every column's type can "
    "be carried by CDC*) は報告します。",
}


def _array_row(lang: str) -> str:
    text = (MANUAL / lang / "02-evaluation-and-schema-conversion.md").read_text(encoding="utf-8")
    (row,) = [
        line for line in text.splitlines()
        if line.startswith("| `interval[]`, `money[]`, `xml[]`, `point[]`,")
    ]
    return _flat(lang, row)


@pytest.mark.parametrize("lang", LANGS)
def test_2_3_says_an_array_of_a_domain_arrives_null(lang: str) -> None:
    assert _has(lang, _array_row(lang), _ARRAY_OF_A_DOMAIN[lang]), lang


@pytest.mark.parametrize("base", ["text", "int4", "numeric", "timetz"])
def test_fact_an_array_of_a_domain_arrives_null_and_only_the_cdc_check_names_it(base) -> None:
    from dsql_migrator.core.prerequisites_postgres import (
        _COLUMN_REPLICABLE_TITLE,
        UNCARRYABLE_COLUMN_ARRIVES_NULL,
        classify_uncarryable_cdc_column,
        uncarryable_columns_of,
    )

    # The Data Migration step's check grades it as arriving NULL, whatever its base.
    assert _COLUMN_REPLICABLE_TITLE == "Every column's type can be carried by CDC"
    assert classify_uncarryable_cdc_column(
        is_array=True, base_type_name=base, element_typmod=-1, element_domain=True
    ) == UNCARRYABLE_COLUMN_ARRIVES_NULL
    # Evaluation's reading of the inventory (CDC_UNCARRYABLE_COLUMN) does not see it.
    table = TableDef(
        name="app.items",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="a", mysql_type="app.tdom[]"),
        ],
        primary_key=["id"],
    )
    assert uncarryable_columns_of(table) == []


# -- Section 5.4: Validation names the triggers ---------------------------------------------

_CHECKSUM_BULLET = {
    "en": "A CHECKSUM difference on a table that has a trigger on Aurora DSQL: a trigger enabled "
    "while the load or CDC wrote may have changed the copied rows. When the table's row counts "
    "match, Validation names the triggers Aurora DSQL has on it, with what to do. Reload that "
    "table on the Full Load step (**Reload specific tables**, choosing **Drop & reload**; for a "
    "CDC migration, stop CDC first and start it again after the reload; with CDC only, which "
    "has no Full Load step, switch the migration type to Full load + CDC first), then re-run "
    "Validation; the reload drops the trigger, so re-create it after the load (for CDC, at cut "
    "over after the final drain). With CDC only and no Full Load record in this session there "
    "is no table to reload: follow **How to recover** below, whose **Drop & reload** drops the "
    "trigger too. Otherwise **How to recover** gives the same reload for Full load only, and a "
    "re-run of every table choosing **Drop & reload** for a CDC migration.",
    "ko": "Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이: 적재나 CDC가 쓰는 동안 활성화되어 "
    "있던 트리거가 복사된 행을 바꿨을 수 있습니다. 그 테이블의 행 수가 일치하면 Validation이 "
    "Aurora DSQL에 있는 그 테이블의 트리거를 할 일과 함께 알려 줍니다. Full Load 단계에서 그 "
    "테이블을 다시 적재한 뒤(**Reload specific tables**에서 **Drop & reload** 선택. CDC "
    "마이그레이션이라면 먼저 CDC를 멈추고, 다시 적재한 뒤 CDC를 다시 시작. Full Load 단계가 없는 "
    "CDC only에서는 먼저 마이그레이션 유형을 Full load + CDC로 바꿈) Validation을 다시 "
    "실행하세요. 다시 적재하면 트리거가 삭제되므로, 적재가 끝난 뒤에(CDC라면 최종 드레인 후 cut "
    "over 시점에) 트리거를 다시 만드세요. CDC only이고 이 세션에 Full Load 기록이 없으면 다시 "
    "적재할 테이블이 없으므로, 아래 **How to recover**를 따르세요. 그 **Drop & reload**도 "
    "트리거를 삭제합니다. 그 밖의 경우 **How to recover**는 Full load only에서는 같은 다시 적재를, "
    "CDC 마이그레이션에서는 모든 테이블을 **Drop & reload**로 다시 실행하는 경로를 안내합니다.",
    "ja": "Aurora DSQL にトリガーがあるテーブルの CHECKSUM の差異: ロードまたは CDC の書き込み中に"
    "有効だったトリガーが、コピーされた行を変更した可能性があります。そのテーブルの行数が一致"
    "していれば、Validation は Aurora DSQL にあるそのテーブルのトリガーを、すべきことと合わせて"
    "示します。Full Load ステップでそのテーブルを再ロードし（**Reload specific tables** で "
    "**Drop & reload** を選択。CDC 移行では先に CDC を停止し、再ロードの後に CDC を再開。Full "
    "Load ステップのない CDC only では、先に移行タイプを Full load + CDC に切り替える）、"
    "Validation を再実行してください。再ロードでトリガーは削除されるため、ロードが終わってから"
    "（CDC ならカットオーバー時、最終ドレインの後に）作り直してください。CDC only でこのセッション"
    "に Full Load の記録がない場合は再ロードするテーブルがないため、下の **How to recover** に"
    "従ってください。その **Drop & reload** もトリガーを削除します。それ以外の場合、**How to "
    "recover** は、Full load only では同じ再ロードを、CDC 移行ではすべてのテーブルを **Drop & "
    "reload** で再実行する手順を示します。",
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
# The sentence up to v0.1.596, which named no trigger and gave CDC only a step it lacks.
_STALE_5_4 = {
    "en": "after the reload), then re-run Validation;",
    "ko": "다시 적재한 뒤 CDC를 다시 시작) Validation을",
    "ja": "再ロードの後に CDC を再開）、Validation",
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_validation_names_the_triggers_and_what_to_do(lang: str) -> None:
    section = _between(lang, "05-validation.md", "## 5.4", "## 5.5")
    bullet = _flat(lang, _CHECKSUM_BULLET[lang])
    assert bullet in section, lang
    at = section.index(bullet)
    assert section.index(_flat(lang, _SURPLUS[lang])) < at, lang
    assert at < section.index(_flat(lang, _RULE_OF_THUMB[lang])), lang
    recover, recreate = (_flat(lang, phrase) for phrase in _ORDER[lang])
    assert bullet.index(recover) < bullet.index(recreate), lang
    assert bullet.index(_flat(lang, "**Reload specific tables**")) < bullet.index(recover), lang
    assert not _has(lang, section, _STALE_5_4[lang]), lang


def test_fact_validation_names_the_triggers_with_what_to_do_for_the_migration_type() -> None:
    from dsql_migrator.core.target_introspector import TargetTrigger
    from dsql_migrator.ui import validation
    from dsql_migrator.ui.trigger_notices import checksum_trigger_reason

    trigger = TargetTrigger(
        schema="app", table="orders", name="audit", enabled="O",
        definition="CREATE TRIGGER audit AFTER INSERT ON app.orders FOR EACH ROW "
        "EXECUTE FUNCTION app.audit()",
        tgtype=1 | 4 | 16,
    )
    full_load = checksum_trigger_reason([trigger], cdc_migration=False)
    assert full_load.startswith("Trigger on Aurora DSQL: audit on app.orders.")
    assert "Reload specific tables, choosing Drop & reload" in full_load
    assert full_load.index("re-run Validation") < full_load.index("re-create the trigger")
    assert "after the load" in full_load and "stop CDC" not in full_load
    cdc = checksum_trigger_reason([trigger], cdc_migration=True)
    assert "stop CDC first" in cdc and "at cut over, after CDC's final drain" in cdc
    cdc_only = checksum_trigger_reason([trigger], cdc_migration=True, cdc_only=True)
    assert "switch the migration type to Full load + CDC" in cdc_only
    no_record = checksum_trigger_reason(
        [trigger], cdc_migration=True, cdc_only=True, full_load_record=False
    )
    assert "follow How to recover above (its Drop & reload drops it)" in no_record
    assert "Reload specific tables" not in no_record
    # Only a table whose row counts match and whose CHECKSUM differs gets the line.
    source = inspect.getsource(validation)
    assert source.count("item.checksum_match is False and item.row_count_match") >= 2


# -- Section 5.4: How to recover, a Full load only table whose CHECKSUM alone differs --------

_FULL_LOAD_ONLY_ROW = {
    "en": "When a table's row counts match but its CHECKSUM differs, an append cannot repair its "
    "changed rows, so the card is *Reload with Drop & reload — a backfill cannot repair a changed "
    "row*: **Retry unfinished tables** first if the Full Load step shows it (**Reload specific "
    "tables** appears once no table is left unfinished), then **Reload specific tables** for that "
    "table (and any table with missing rows), choosing **Drop & reload**, then **Re-run "
    "validation**.",
    "ko": "테이블의 행 수가 일치하는데 CHECKSUM이 다르면 append로는 바뀐 행을 고칠 수 없으므로, 카드는 "
    "*Reload with Drop & reload — a backfill cannot repair a changed row*를 보여 줍니다: Full Load "
    "단계에 **Retry unfinished tables**가 보이면 먼저 누르고(**Reload specific tables**는 끝나지 "
    "않은 테이블이 없을 때 나타남), 그 테이블(과 행이 빠진 테이블)을 **Reload specific tables**에서 **Drop & reload**로 다시 적재한 뒤 "
    "**Re-run validation**.",
    "ja": "テーブルの行数が一致していても CHECKSUM が異なる場合、append では変更された行を直せない"
    "ため、カードは *Reload with Drop & reload — a backfill cannot repair a changed row* を示します: "
    "Full Load ステップに **Retry unfinished tables** が表示されていれば先にそれをクリックし"
    "（**Reload specific tables** は未完了のテーブルがなくなると表示されます）、"
    "そのテーブル（と行が欠けたテーブル）を **Reload specific tables** で **Drop & reload** を選んで"
    "再ロードし、次に **Re-run validation**。",
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_how_to_recover_reloads_a_full_load_only_table_whose_checksum_alone_differs(
    lang: str,
) -> None:
    text = (MANUAL / lang / "05-validation.md").read_text(encoding="utf-8")
    section = text.split("## 5.4", 1)[1].split("## 5.5", 1)[0]
    (row,) = [line for line in section.splitlines() if line.startswith("| **Full load only** |")]
    assert _has(lang, _flat(lang, row), _FULL_LOAD_ONLY_ROW[lang]), (lang, row[-300:])
    # The missing-rows backfill stays the row's first route.
    flat = _flat(lang, row)
    backfill, reload = (
        _flat(lang, phrase)
        for phrase in ("*Re-run Full Load to backfill the gap*", "**Reload specific tables**")
    )
    assert flat.index(backfill) < flat.index(reload), lang


def test_fact_how_to_recover_reloads_a_full_load_only_table_whose_checksum_alone_differs():
    from dsql_migrator.ui.data_migration import MigrationType
    from tests.test_v597_recovery_checksum_only import (
        _BACKFILL_HEADER,
        _CHECKSUM_ONLY,
        _HEADER,
        _MISSING_ONLY,
        _card,
        _steps,
    )

    # The row's card header, Retry unfinished tables first if the step shows it, its
    # per-table reload with Drop & reload (the changed table and any table with missing
    # rows), then Re-run validation; missing rows alone keep the backfill.
    flo = MigrationType.FULL_LOAD_ONLY
    assert _HEADER == "Reload with Drop & reload — a backfill cannot repair a changed row"
    ui = _card(_CHECKSUM_ONLY, migration_type=flo)
    assert _HEADER in ui.body()
    steps = _steps(ui)
    assert "'Reload specific tables…'" in steps[1] and "any table with missing rows" in steps[1]
    assert "choose 'Drop & reload'" in steps[1]
    assert steps[1].index("if it shows Retry unfinished tables, click that first") < (
        steps[1].index("Then click 'Reload specific tables…'")
    )
    assert "appears once no table is left unfinished" in steps[1]
    assert steps[-1].startswith("Come back here and click Re-run validation")
    assert _BACKFILL_HEADER in _card(_MISSING_ONLY, migration_type=flo).body()


# -- Chapter 6: names over 63 bytes and CDC --------------------------------------------------

_LONG_NAMES = {
    "en": "**CDC does not stream a MySQL table with a name over 63 bytes.** Aurora DSQL stores a "
    "name over 63 bytes cut to 63 bytes, and the CDC sink cannot check the values it writes to "
    "such a table: a value its column cannot hold exactly would be stored changed instead of "
    "dead-lettered. So Deploy CDC infrastructure, Start CDC and Retry CDC refuse, before "
    "anything is created, a captured table whose database, table or a column CDC sends has such "
    "a name (*Names over 63 bytes CDC cannot stream*); a column excluded from the capture, or "
    "a STORED generated column, does not count. Evaluation and "
    "Schema Conversion say so before the load (`IDENTIFIER_LENGTH`). For CDC, shorten the names "
    "on the source to 63 bytes or fewer, or leave the table out of CDC (as for a name that makes "
    "no usable topic name, above) and migrate it with Full load only, which needs no rename.",
    "ko": "**CDC는 이름이 63바이트를 넘는 MySQL 테이블을 스트리밍하지 않음.** Aurora DSQL은 "
    "63바이트를 넘는 이름을 63바이트로 잘라 저장하므로, CDC 싱크는 그런 테이블에 쓰는 값을 검사할 "
    "수 없습니다: 컬럼이 정확히 담을 수 없는 값이 데드레터되지 않고 바뀐 채 저장됩니다. 그래서 "
    "Deploy CDC infrastructure, Start CDC, Retry CDC는 데이터베이스, 테이블 또는 CDC가 보내는 "
    "컬럼의 이름이 그런 캡처 대상 테이블을 무엇이든 만들기 전에 거부합니다(*Names over 63 bytes "
    "CDC cannot stream*). 캡처에서 제외한 컬럼이나 "
    "STORED 생성 컬럼은 세지 않습니다. Evaluation과 Schema Conversion은 적재 전에 이를 알려 "
    "줍니다(`IDENTIFIER_LENGTH`). CDC를 쓰려면 소스에서 이름을 63바이트 이하로 줄이거나, 그 "
    "테이블을 CDC에서 빼고(위의 쓸 수 있는 토픽 이름이 되지 않는 이름과 같이) 이름을 바꿀 필요가 "
    "없는 Full load only로 마이그레이션하세요.",
    "ja": "**CDC は名前が 63 バイトを超える MySQL のテーブルをストリーミングしません。** Aurora "
    "DSQL は 63 バイトを超える名前を 63 バイトに切り詰めて保存するため、CDC シンクはそのような"
    "テーブルに書き込む値を検査できません: 列が正確に保持できない値が、デッドレターにならずに"
    "変わったまま保存されます。そのため Deploy CDC infrastructure、Start CDC、Retry CDC は、"
    "データベース、テーブル、または CDC が送る列の名前がそのようなキャプチャ対象のテーブルを、"
    "何かを作成する前に拒否します (*Names over 63 bytes "
    "CDC cannot stream*)。キャプチャから除外した列や STORED の生成列は数えません。Evaluation と "
    "Schema Conversion はロードの前にそのことを示します (`IDENTIFIER_LENGTH`)。CDC を使うには、"
    "ソースで名前を 63 バイト以下に短くするか、そのテーブルを CDC から外して (上の、使えるトピック"
    "名にならない名前と同じように) 名前を変える必要のない Full load only で移行してください。",
}
# The bullet it follows: a name that makes no usable Kafka topic name.
_TOPIC_NAME_BULLET = {
    "en": "**CDC streams only tables whose names make a usable Kafka topic name.**",
    "ko": "**CDC는 이름이 쓸 수 있는 Kafka 토픽 이름이 되는 테이블만 스트리밍함.**",
    "ja": "**CDC がストリーミングできるのは、名前から使える Kafka のトピック名を作れるテーブルだけです。**",
}


@pytest.mark.parametrize("lang", LANGS)
def test_6_2_says_deploy_and_start_cdc_refuse_a_name_over_63_bytes(lang: str) -> None:
    section = _between(lang, "06-limitations.md", "## 6.2", "## 6.3")
    bullet = _flat(lang, _LONG_NAMES[lang])
    assert bullet in section, lang
    assert section.index(_flat(lang, _TOPIC_NAME_BULLET[lang])) < section.index(bullet), lang


def test_fact_deploy_and_start_cdc_refuse_a_name_over_63_bytes_and_evaluation_says_so(
    monkeypatch,
) -> None:
    from dsql_migrator.core.assessor import IdentifierLengthRule
    from dsql_migrator.ui.data_migration._models import (
        CDC_LONG_NAME_HEADER,
        cdc_long_name_refusal,
        cdc_long_names,
    )
    from tests.test_v597_cdc_long_names import LC, LS, LT, S63, _table

    assert CDC_LONG_NAME_HEADER == "Names over 63 bytes CDC cannot stream"
    tables = [_table(f"{LS}.orders"), _table(f"app.{LT}"), _table("app.orders", LC)]
    assert cdc_long_names(tables) == [(f"{LS}.orders", []), (f"app.{LT}", []), ("app.orders", [LC])]
    # A column CDC does not send does not count; a 63-byte name is stored whole.
    assert cdc_long_names([_table("app.orders", LC)], {"app.orders": frozenset({LC})}) == []
    assert cdc_long_names([_table(f"app.{S63}", S63)]) == []
    refusal = cdc_long_name_refusal([("app.orders", [LC])])
    assert "would be stored changed instead of dead-lettered" in refusal
    assert refusal.endswith(
        "Shorten the name on the source to 63 bytes or fewer, or leave the table out of this "
        "CDC pipeline and migrate it with Full load only."
    )
    # Deploy CDC infrastructure refuses it before any AWS call, as Start CDC and Retry CDC do
    # before anything is built (each also in tests/test_v597_cdc_long_names.py).
    from tests import test_v597_cdc_long_names as _cdc_long
    from tests.test_g12_table_set_after_load import _Jobs

    table = _table(f"app.{LT}")
    (state, _early) = _cdc_long._deploy_states([table.name])
    inventory = SourceInventory(tables=[table])
    toasts, aws, jobs = _cdc_long._deploy_click(monkeypatch, state, inventory)
    assert [tone for _text, tone in toasts] == ["negative"] and aws == [] and not jobs.submitted
    assert toasts[0][0].startswith(f"app.{LT}: a database, table or column name over 63 bytes.")
    names = [table.name]
    loaded = _Jobs({"job-1": _cdc_long._loaded(names, _cdc_long._counts(names))})
    hits, submitted = _cdc_long._start_click(
        monkeypatch, _cdc_long._loaded_state(names), loaded, inventory
    )
    assert [hit["header"] for hit in hits] == [CDC_LONG_NAME_HEADER] and submitted == []
    # Evaluation's IDENTIFIER_LENGTH finding says so before the load (Schema Conversion shows
    # the same note), and keeps Full Load free of a rename.
    (finding,) = IdentifierLengthRule().evaluate(SourceInventory(tables=[_table("app.orders", LC)]))
    assert finding.rule_id == "IDENTIFIER_LENGTH"
    assert "No rename is needed for Full Load" in finding.risk
    assert "Start CDC refuses it" in finding.risk


# -- Section 9.1 ------------------------------------------------------------------------------

_TABLES = [
    TableDef(
        name="shop.t",
        columns=[
            ColumnDef(name=name, mysql_type=mysql_type)
            for name, mysql_type in (
                ("id", "int"), ("qty", "int"), ("x", "int"), ("y", "int"), ("z", "int"),
            )
        ],
        primary_key=["id"],
    )
]


def _convert(source: SourceType, sql: str, *, typed: bool = True):
    column_types = tuple(table_type_index(_TABLES).values()) if typed else ()
    return QueryConverter(source_type=source, column_types=column_types).convert(sql)


def _section_91(lang: str) -> str:
    return _between(lang, "09-query-validation.md", "## 9.1", "## 9.2")


# One entry per new or changed sentence of 9.1.
_SENTENCES_9_1 = {
    "set_split": {
        "en": "A `SET` of several settings (`SET NAMES utf8mb4, time_zone = '+00:00'`) becomes "
        "one `SET` per setting, each converted or flagged on its own.",
        "ko": "여러 설정을 한 번에 지정하는 `SET`(`SET NAMES utf8mb4, time_zone = '+00:00'`)은 "
        "설정마다 하나씩의 `SET`으로 나뉘며, 각각 따로 변환되거나 표시됩니다.",
        "ja": "複数の設定をまとめて指定する `SET`（`SET NAMES utf8mb4, time_zone = '+00:00'`）は"
        "設定ごとに 1 つの `SET` に分けられ、それぞれ個別に書き換えられるかフラグが付きます。",
    },
    "operators": {
        "en": "MySQL's bit operators (`^`, `|`, `&`, `<<`, `>>`, `~`) are put in parentheses where "
        "Aurora DSQL would read them otherwise, so they keep MySQL's reading (`2 * 3 ^ 1` becomes "
        "`2 * (3 # 1)`).",
        "ko": "MySQL의 비트 연산자(`^`, `|`, `&`, `<<`, `>>`, `~`)는 Aurora DSQL이 다르게 읽을 곳에서 "
        "괄호로 묶어, MySQL이 읽는 방식을 유지합니다(`2 * 3 ^ 1`은 `2 * (3 # 1)`이 됩니다).",
        "ja": "MySQL のビット演算子（`^`、`|`、`&`、`<<`、`>>`、`~`）は、Aurora DSQL が別の読み方を"
        "する箇所で括弧で囲まれ、MySQL の読み方が保たれます（`2 * 3 ^ 1` は `2 * (3 # 1)` に"
        "なります）。",
    },
    "chains": {
        "en": "A chain of comparisons (`x = y < z`) or a `!` inside a larger expression "
        "(`!x = y`), which Aurora DSQL refuses, keeps MySQL's reading too: the inner comparison "
        "or `!` is put in parentheses, or cast to an integer where the other operand is a number "
        "(`x = y < z` becomes `CAST(x = y AS INT) < z` once Evaluation has read the columns' "
        "types).",
        "ko": "Aurora DSQL이 거부하는 이어진 비교(`x = y < z`)나 더 큰 식 안의 `!`(`!x = y`)도 "
        "MySQL이 읽는 방식을 유지합니다: 안쪽의 비교나 `!`를 괄호로 묶거나, 다른 피연산자가 숫자이면 "
        "정수로 캐스트합니다(Evaluation이 열의 타입을 읽은 뒤에는 `x = y < z`가 "
        "`CAST(x = y AS INT) < z`가 됩니다).",
        "ja": "Aurora DSQL が拒否する連続した比較（`x = y < z`）や、より大きな式の中の `!`"
        "（`!x = y`）も MySQL の読み方が保たれます: 内側の比較または `!` は括弧で囲まれるか、"
        "もう一方のオペランドが数値なら整数にキャストされます（Evaluation が列の型を読み取った後"
        "は、`x = y < z` は `CAST(x = y AS INT) < z` になります）。",
    },
    "sixty_four_bits": {
        "en": "Bit operators are computed over 64 bits, as on MySQL: `1 << 40` becomes `CAST(1 AS "
        "BIGINT) << 40`, a `BIGINT UNSIGNED` or `DECIMAL` operand is cast to `BIGINT`, and a `FLOAT` "
        "or `DOUBLE` one is flagged.",
        "ko": "비트 연산은 MySQL처럼 64비트로 계산되도록 씁니다: `1 << 40`은 `CAST(1 AS BIGINT) << 40`이 "
        "되고, `BIGINT UNSIGNED`나 `DECIMAL` 피연산자는 `BIGINT`로 캐스트하며, `FLOAT`이나 `DOUBLE` "
        "피연산자는 표시합니다.",
        "ja": "ビット演算は MySQL と同じく 64 ビットで計算するように書きます: `1 << 40` は "
        "`CAST(1 AS BIGINT) << 40` になり、`BIGINT UNSIGNED` や `DECIMAL` のオペランドは "
        "`BIGINT` にキャストされ、`FLOAT` や `DOUBLE` のオペランドにはフラグが付きます。",
    },
    "unsigned": {
        "en": "Aurora DSQL's `BIGINT` is signed, so a result with its top bit set is negative "
        "there (`~0` is 18446744073709551615 on MySQL, -1 on Aurora DSQL): `~`, a negative "
        "operand and a negated shift count (`1 << -n`) are flagged with the expression that gives "
        "MySQL's number.",
        "ko": "Aurora DSQL의 `BIGINT`는 부호가 있으므로 최상위 비트가 켜진 결과는 음수가 됩니다(`~0`은 "
        "MySQL에서 18446744073709551615, Aurora DSQL에서 -1). 그래서 `~`, 음수 피연산자, 부호를 "
        "뒤집은 시프트 횟수(`1 << -n`)는 MySQL의 수를 내는 식과 함께 표시합니다.",
        "ja": "Aurora DSQL の `BIGINT` は符号付きなので、最上位ビットが立った結果は負の数になります"
        "（`~0` は MySQL では 18446744073709551615、Aurora DSQL では -1）。そのため `~`、負の"
        "オペランド、符号を反転したシフト量（`1 << -n`）には、MySQL の数になる式を添えてフラグを付けます。",
    },
    "shift_count": {
        "en": "a shift count that can be negative or 64 or more,",
        "ko": "음수이거나 64 이상이 될 수 있는 시프트 횟수,",
        "ja": "負または 64 以上になりうるシフト量、",
    },
    "mysql_bit_literal": {
        "en": "A MySQL bit-value or hexadecimal literal (`b'101'`, `x'1F'`, `0x1F`) becomes a "
        "bit string, which Aurora DSQL refuses, so it is flagged with the number or the `bytea` "
        "string to write instead.",
        "ko": "MySQL의 비트 값 리터럴이나 16진 리터럴(`b'101'`, `x'1F'`, `0x1F`)은 Aurora DSQL이 "
        "거부하는 비트 문자열이 되므로, 대신 쓸 숫자나 `bytea` 문자열과 함께 표시합니다.",
        "ja": "MySQL のビット値リテラルや 16 進リテラル（`b'101'`、`x'1F'`、`0x1F`）は Aurora DSQL "
        "が拒否するビット文字列になるため、代わりに書く数値または `bytea` 文字列を添えてフラグを"
        "付けます。",
    },
    "bang_condition": {
        "en": "A number MySQL tests as a condition (`WHERE qty`, `NOT qty` or `!qty`, "
        "`qty AND …`, `qty IS TRUE`, `IF(qty, …)`) is written `qty <> 0` once Evaluation has "
        "read the column's type;",
        "ko": "MySQL이 조건으로 검사하는 숫자(`WHERE qty`, `NOT qty` 또는 `!qty`, `qty AND …`, "
        "`qty IS TRUE`, `IF(qty, …)`)는 Evaluation이 컬럼 타입을 읽은 뒤에는 `qty <> 0`으로 "
        "씁니다.",
        "ja": "MySQL が条件として評価する数値（`WHERE qty`、`NOT qty` または `!qty`、`qty AND …`、"
        "`qty IS TRUE`、`IF(qty, …)`）は、Evaluation が列の型を読み取った後は `qty <> 0` と"
        "書かれます。",
    },
    "pg_session_settings": {
        "en": "A `SET` or `BEGIN` Aurora DSQL refuses (a parameter it does not let a session "
        "set, such as `session_replication_role` or `work_mem`, any `SET TRANSACTION`, an "
        "isolation level other than `REPEATABLE READ`), or a `set_config()` of such a "
        "parameter, is kept as written and flagged with what to do instead.",
        "ko": "Aurora DSQL이 거부하는 `SET`이나 `BEGIN`(세션이 설정할 수 없는 파라미터, 예를 들어 "
        "`session_replication_role`이나 `work_mem`, 모든 `SET TRANSACTION`, `REPEATABLE READ`가 "
        "아닌 격리 수준), 그리고 그런 파라미터의 `set_config()`는 작성된 그대로 두고 대신 할 "
        "일과 함께 표시합니다.",
        "ja": "Aurora DSQL が拒否する `SET` や `BEGIN`（セッションが設定できないパラメータ、たとえば "
        "`session_replication_role` や `work_mem`、すべての `SET TRANSACTION`、`REPEATABLE READ` "
        "以外の分離レベル）と、そのようなパラメータの `set_config()` は、書かれたまま残し、代わりに"
        "すべきことを添えてフラグを付けます。",
    },
    "pg_continued_strings": {
        "en": "and when it is continued in a `'...'` on the next line, a `--` comment between "
        "the parts included (the line break is kept: PostgreSQL reads the continued part as "
        "part of the same escape string); a plain, `N'...'`, `B'...'` or `X'...'` string "
        "continued on the next line becomes the one string PostgreSQL reads (`'2024-01-'` then "
        "`'01'` is `'2024-01-01'`)",
        "ko": "다음 줄의 `'...'`로 이어질 때(두 부분 사이에 `--` 주석이 있어도)에도 바뀌지 않고 "
        "복사되며(줄바꿈도 그대로 둡니다: PostgreSQL은 이어진 부분도 같은 이스케이프 문자열로 "
        "읽습니다), 다음 줄로 이어진 일반 문자열과 `N'...'`·`B'...'`·`X'...'` 문자열은 "
        "PostgreSQL이 읽는 하나의 문자열(`'2024-01-'`와 `'01'`은 `'2024-01-01'`)이 됩니다.",
        "ja": "次の行の `'...'` に続けて書かれた場合も（2 つの部分の間に `--` コメントがあっても。"
        "改行も残ります: PostgreSQL は続きの部分も同じエスケープ文字列として読みます）そのまま"
        "コピーされ、次の行に続く通常の文字列と `N'...'`・`B'...'`・`X'...'` 文字列は PostgreSQL "
        "が読む 1 つの文字列（`'2024-01-'` と `'01'` は `'2024-01-01'`）になります。",
    },
    "pg_bit_string": {
        "en": "A bit string (`B'...'`, `X'...'`) is flagged, because Aurora DSQL has no bit "
        "type: write the bits as text (`'10101'`) or as the number.",
        "ko": "비트 문자열(`B'...'`, `X'...'`)은 Aurora DSQL에 비트 타입이 없으므로 표시됩니다: "
        "비트를 텍스트(`'10101'`)나 숫자로 쓰세요.",
        "ja": "ビット文字列（`B'...'`、`X'...'`）は、Aurora DSQL にビット型がないためフラグが付き"
        "ます: ビットをテキスト（`'10101'`）または数値で書いてください。",
    },
}
# The PostgreSQL sentences sit in the PostgreSQL-source note.
_PG_NOTE = {"en": "**PostgreSQL source.**", "ko": "**PostgreSQL 소스.**", "ja": "**PostgreSQL ソース。**"}


@pytest.mark.parametrize("key", sorted(_SENTENCES_9_1))
@pytest.mark.parametrize("lang", LANGS)
def test_9_1_has_each_new_or_changed_sentence(lang: str, key: str) -> None:
    section = _section_91(lang)
    assert _has(lang, section, _SENTENCES_9_1[key][lang]), (lang, key)
    note = section.index(_flat(lang, _PG_NOTE[lang]))
    at = section.index(_flat(lang, _SENTENCES_9_1[key][lang]).strip())
    assert (at > note) is key.startswith("pg_"), (lang, key)


# (source, statement, what it becomes, grade, the warning codes) for each fact 9.1 states.
_FACTS_9_1 = [
    # A SET of several settings: one SET per setting, each converted or flagged on its own.
    (MYSQL, "SET NAMES utf8mb4, time_zone = '+00:00'",
     "SET client_encoding = 'UTF8'; SET TIME ZONE 'UTC'", AUTO, []),
    (MYSQL, "SET NAMES utf8mb4, sql_mode = ''", "SET client_encoding = 'UTF8'; SET sql_mode = ''",
     MANUAL_GRADE, ["SESSION_SETTING"]),
    # The bit operators keep MySQL's reading in parentheses.
    (MYSQL, "SELECT 2 * 3 ^ 1", "SELECT 2 * (3 # 1)", AUTO, []),
    (MYSQL, "SELECT 4 | 1 & 2", "SELECT 4 | (1 & 2)", AUTO, []),
    # A chain of comparisons or a ! inside a larger expression: cast to an integer where the
    # other operand is a number, else in parentheses.
    (MYSQL, "SELECT id FROM t WHERE x = y < z", "SELECT id FROM t WHERE CAST(x = y AS INT) < z",
     AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE !x = y",
     "SELECT id FROM t WHERE CAST(NOT (x <> 0) AS INT) = y", AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE x < y = TRUE", "SELECT id FROM t WHERE (x < y) = TRUE",
     AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE !x IS NULL", "SELECT id FROM t WHERE (NOT (x <> 0)) IS NULL",
     AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE !qty", "SELECT id FROM t WHERE NOT (qty <> 0)", AUTO, []),
    # A bit operator is computed over 64 bits; a result whose top bit is set is flagged.
    (MYSQL, "SELECT 1 << 40", "SELECT CAST(1 AS BIGINT) << 40", AUTO, []),
    (MYSQL, "SELECT ~0", "SELECT ~0", MANUAL_GRADE, ["MYSQL_SEMANTICS"]),
    (MYSQL, "SELECT 1 << -x FROM t", "SELECT CAST(1 AS BIGINT) << -x FROM t", MANUAL_GRADE, ["MYSQL_SEMANTICS"]),
    # Not flagged: what depends on the data.
    (MYSQL, "SELECT x | 1 FROM t", "SELECT x | 1 FROM t", AUTO, []),
    (MYSQL, "SELECT 1 << x FROM t", "SELECT CAST(1 AS BIGINT) << x FROM t", AUTO, []),
    # ~* ignores case for A to Z only: a pattern of those letters is Automatic.
    (MYSQL, "SELECT id FROM t WHERE REGEXP_LIKE(name, 'ss', 'i')",
     "SELECT id FROM t WHERE CAST(name AS TEXT) ~* 'ss'", AUTO, []),
    (MYSQL, "SELECT id FROM t WHERE REGEXP_LIKE(name, 'ß', 'i')",
     "SELECT id FROM t WHERE CAST(name AS TEXT) ~* 'ß'", MANUAL_GRADE, ["MYSQL_SEMANTICS"]),
    # A MySQL bit-value or hexadecimal literal becomes a bit string, flagged.
    (MYSQL, "SELECT b'101', x'1F', 0x1F", "SELECT b'101', x'1F', x'1F'", MANUAL_GRADE,
     ["BIT_STRING"]),
    # From PostgreSQL: a SET or BEGIN Aurora DSQL refuses is kept as written and flagged.
    (POSTGRES, "SET session_replication_role = replica", "SET session_replication_role = replica",
     MANUAL_GRADE, ["SESSION_SETTING"]),
    (POSTGRES, "SET work_mem = '64MB'", "SET work_mem = '64MB'", MANUAL_GRADE,
     ["SESSION_SETTING"]),
    (POSTGRES, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
     "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", MANUAL_GRADE, ["SESSION_SETTING"]),
    (POSTGRES, "BEGIN ISOLATION LEVEL READ COMMITTED", "BEGIN ISOLATION LEVEL READ COMMITTED",
     MANUAL_GRADE, ["SESSION_SETTING"]),
    (POSTGRES, "SELECT set_config('work_mem', '64MB', false)",
     "SELECT SET_CONFIG('work_mem', '64MB', FALSE)", MANUAL_GRADE, ["SESSION_SETTING"]),
    (POSTGRES, "BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN ISOLATION LEVEL REPEATABLE READ",
     AUTO, []),
    (POSTGRES, "SET search_path = app", "SET search_path = app", AUTO, []),
    # Continued strings: N'', B'', X'' join; E'' / U&'' are copied, -- comment included.
    (POSTGRES, "SELECT N'ab'\n'cd'", "SELECT N'abcd'", AUTO, []),
    (POSTGRES, "SELECT B'101'\n'01'", "SELECT b'10101'", MANUAL_GRADE, ["BIT_STRING"]),
    (POSTGRES, "SELECT X'1F'\n'2A'", "SELECT x'1F2A'", MANUAL_GRADE, ["BIT_STRING"]),
    (POSTGRES, "SELECT E'a\\tb' -- c\n'c\\td'", "SELECT E'a\\tb' -- c\n'c\\td'", AUTO, []),
    (POSTGRES, "SELECT U&'d\\0061t' -- c\n'\\0061'", "SELECT U&'d\\0061t' -- c\n'\\0061'", AUTO,
     []),
]


@pytest.mark.parametrize(("source", "sql", "written", "grade", "codes"), _FACTS_9_1,
                         ids=[f"{s.value}:{q}" for s, q, *_ in _FACTS_9_1])
def test_fact_each_9_1_statement_converts_as_it_says(source, sql, written, grade, codes) -> None:
    result = _convert(source, sql)
    assert (result.converted_sql, result.classification) == (written, grade)
    assert [w.code for w in result.warnings] == codes


def test_fact_the_flags_give_what_9_1_says_to_write() -> None:
    # Before Evaluation has read the column's type, !qty is flagged with the test to write.
    untyped = _convert(MYSQL, "SELECT id FROM t WHERE !qty", typed=False)
    assert untyped.classification is MANUAL_GRADE
    assert "(qty <> 0)" in untyped.warnings[0].message
    # A MySQL bit literal: the number, or the bytea string.
    (mysql_bits,) = _convert(MYSQL, "SELECT b'101'").warnings
    assert "(5)" in mysql_bits.message and "bytea" in mysql_bits.message
    # A PostgreSQL bit string: its bits as text, or the number.
    (pg_bits,) = _convert(POSTGRES, "SELECT X'1F'").warnings
    assert "'00011111'" in pg_bits.message and "(31)" in pg_bits.message
    # A refused SET or BEGIN says what to do instead.
    (begin,) = _convert(POSTGRES, "BEGIN ISOLATION LEVEL READ COMMITTED").warnings
    assert "write BEGIN without ISOLATION LEVEL READ COMMITTED" in begin.message


# -- FAQ Q29: the KMS key setting ----------------------------------------------------------------

_UNTESTED = {
    "en": "Not tested on a live deployment",
    "ko": "실제 배포 환경에서는 테스트하지 않았습니다",
    "ja": "実際のデプロイ環境ではテストしていません",
}


@pytest.mark.parametrize("lang", LANGS)
def test_faq_q29_no_longer_says_the_kms_key_setting_is_untested(lang: str) -> None:
    # The setting was checked live on AWS for this release (a key policy with and without the
    # statement Q29 gives, the CDC connectors' read, a restored secret), which bore out Q29.
    q29 = _page(lang, "11-customer-faq.md").split("**Q29.", 1)[1].split("**Q30.", 1)[0]
    assert _has(lang, q29, "`DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`"), lang
    assert _has(lang, q29, "`sudo systemctl restart dsql-migrator`"), lang
    assert not _has(lang, q29, _UNTESTED[lang]), lang
