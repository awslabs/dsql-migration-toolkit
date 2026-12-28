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
    "en": "arrays of any domain. Evaluation does not report an array of a domain, "
    "but Data Migration's CDC check does.",
    "ko": "모든 도메인의 배열입니다. Evaluation은 도메인의 배열을 보고하지 않지만, Data Migration의 "
    "CDC 검사는 보고합니다.",
    "ja": "ドメインの配列が該当します。Evaluation はドメインの配列を報告しませんが、Data Migration の "
    "CDC チェックは報告します。",
}


@pytest.mark.parametrize("lang", LANGS)
def test_2_3_says_an_array_of_a_domain_arrives_null(lang: str) -> None:
    text = _page(lang, "02-evaluation-and-schema-conversion.md")
    assert _has(lang, text, _ARRAY_OF_A_DOMAIN[lang]), lang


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
    # (English: a paragraph and numbered steps, up to the re-create step)
    "en": "A CHECKSUM difference on a table that has a trigger on Aurora DSQL can come from the "
    "trigger, which may have changed the copied rows. When the table's row counts match, "
    "Validation names the triggers Aurora DSQL has on it.",
    "ko": "Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이는 트리거 때문일 수 있습니다. "
    "트리거가 복사된 행을 바꿨을 수 있기 때문입니다. 그 테이블의 행 수가 일치하면 Validation이 "
    "Aurora DSQL에 있는 그 테이블의 트리거를 알려 줍니다.",
    "ja": "Aurora DSQL にトリガーがあるテーブルでは、CHECKSUM の差異の原因がトリガーのことがあります。"
    "コピーした行を、トリガーが変更した可能性があります。テーブルの行数が一致していれば、Validation は "
    "Aurora DSQL にあるそのテーブルのトリガーを表示します。",
}
# The sentence up to v0.1.596, which named no trigger and gave CDC only a step it lacks.
_STALE_5_4 = {
    "en": "after the reload), then re-run Validation;",
    "ko": "다시 적재한 뒤 CDC를 다시 시작) Validation을",
    "ja": "再ロードの後に CDC を再開）、Validation",
}


# The numbered steps after the paragraph, in order, then the heading that follows them. Re-run
# Validation, then re-create the trigger: for CDC, Validation (Step 4) comes before Cut over
# (Step 5), where the trigger is re-created.
_TRIGGER_STEPS = {
    "en": ("**Drop & reload**", "Run Validation again", "Create the trigger again after the load",
           "at cut over, after the final drain", "### Reload one table"),
    "ko": ("**Drop & reload**", "Validation을 다시 실행합니다", "적재가 끝난 뒤에 트리거를 다시 만듭니다",
           "최종 드레인 후 cut over 시점에", "### 테이블 하나 다시 적재하기"),
    "ja": ("**Drop & reload**", "Validation をもう一度実行します", "ロードの後で、トリガーを作り直します",
           "切り替えのとき、最後のドレインの後に", "### テーブルを 1 つロードし直す"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_validation_names_the_triggers_and_what_to_do(lang: str) -> None:
    section = _between(lang, "05-validation.md", "## 5.4", "## 5.5")
    bullet = _flat(lang, _CHECKSUM_BULLET[lang])
    assert bullet in section, lang
    *phrases, following = (_flat(lang, phrase) for phrase in _TRIGGER_STEPS[lang])
    steps = section[section.index(bullet) :].split(following, 1)[0]
    at = [steps.index(p) for p in phrases]
    assert at == sorted(at), at
    assert _has(lang, section, "**Reload specific tables**"), lang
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
    "en": "*Reload with Drop & reload — a backfill cannot repair a changed row*. [Reload the "
    "table](#reload-one-table), together with any table that has missing rows",
    "ko": "*Reload with Drop & reload — a backfill cannot repair a changed row*입니다. 그 테이블과 행이 "
    "누락된 테이블을 함께 [다시 적재](#테이블-하나-다시-적재하기)합니다",
    "ja": "*Reload with Drop & reload — a backfill cannot repair a changed row* です。[そのテーブルを"
    "ロードし直します](#テーブルを-1-つロードし直す)。行が欠けているテーブルがあれば、一緒にロードし直して"
    "ください",
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_how_to_recover_reloads_a_full_load_only_table_whose_checksum_alone_differs(
    lang: str,
) -> None:
    text = (MANUAL / lang / "05-validation.md").read_text(encoding="utf-8")
    section = text.split("## 5.4", 1)[1].split("## 5.5", 1)[0]
    if lang == "en":  # a list under its own label since 2026-12
        row = section.split("**Full load only**\n", 1)[1].split("**Full load + CDC, or", 1)[0]
        assert "choose **Retry unfinished tables** first if it is shown" in _flat(lang, section)
    elif lang == "ko":
        row = section.split("**Full load only**\n", 1)[1].split("**Full load + CDC 또는", 1)[0]
        assert "**Retry unfinished tables**가 보이면 먼저 선택합니다" in _flat(lang, section)
    else:
        row = section.split("**Full load only**\n", 1)[1].split("**Full load + CDC または", 1)[0]
        first = "**Retry unfinished tables** が表示されていれば、先に選択します"
        assert _has(lang, _flat(lang, section), first)
    assert _has(lang, _flat(lang, row), _FULL_LOAD_ONLY_ROW[lang]), (lang, row[-300:])
    # The missing-rows backfill stays the row's first route.
    flat = _flat(lang, row)
    backfill, reload = (
        _flat(lang, phrase)
        for phrase in (
            "*Re-run Full Load to backfill the gap*",
            {"en": "(#reload-one-table)", "ko": "(#테이블-하나-다시-적재하기)",
             "ja": "(#テーブルを-1-つロードし直す)"}[lang],
        )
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
    "en": 'A MySQL table with a database, table or captured column name over 63 bytes',
    "ko": "데이터베이스, 테이블, 캡처하는 컬럼 중 하나의 이름이 63바이트를 넘는 MySQL 테이블",
    "ja": "データベース、テーブル、またはキャプチャする列の名前が 63 バイトを超える MySQL テーブル",
}
# The bullet it follows: a name that makes no usable Kafka topic name.
_TOPIC_NAME_BULLET = {
    "en": 'into a Kafka topic name.',
    "ko": "Kafka 토픽 이름을 만듭니다.",
    "ja": "Kafka のトピック名を作ります。",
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
        "en": "`SET NAMES utf8mb4, time_zone = '+00:00'`, becomes one `SET` per setting. Each is converted or flagged on its own.",
        "ko": "`SET NAMES utf8mb4, time_zone = '+00:00'`처럼 여러 설정을 한 번에 지정하는 `SET`은 설정마다 하나의 `SET`으로 나눕니다. 나뉜 `SET`은 각각 따로 변환되거나 검토 대상이 됩니다.",
        "ja": "`SET NAMES utf8mb4, time_zone = '+00:00'` のように複数の設定を指定する `SET` は、設定ごとに 1 つの `SET` に分かれます。それぞれが個別に変換されるか、要確認になります。",
    },
    "operators": {
        "en": "`2 * 3 ^ 1` becomes `2 * (3 # 1)`",
        "ko": "`2 * 3 ^ 1`은 `2 * (3 # 1)`이 됩니다",
        "ja": "`2 * 3 ^ 1` は `2 * (3 # 1)` になります",
    },
    "chains": {
        "en": "`x = y < z` becomes `CAST(x = y AS INT) < z`",
        "ko": "`x = y < z`는 `CAST(x = y AS INT) < z`가 됩니다",
        "ja": "`x = y < z` は `CAST(x = y AS INT) < z` になります",
    },
    "sixty_four_bits": {
        "en": "`1 << 40` becomes `CAST(1 AS BIGINT) << 40`. A `BIGINT UNSIGNED` or `DECIMAL` operand is cast to `BIGINT`. A `FLOAT` or `DOUBLE` operand is flagged.",
        "ko": "`1 << 40`은 `CAST(1 AS BIGINT) << 40`이 됩니다. `BIGINT UNSIGNED`나 `DECIMAL` 피연산자는 `BIGINT`로 캐스트합니다. `FLOAT`이나 `DOUBLE` 피연산자는 검토 대상입니다.",
        "ja": "`1 << 40` は `CAST(1 AS BIGINT) << 40` になります。`BIGINT UNSIGNED` と `DECIMAL` のオペランドは `BIGINT` にキャストします。`FLOAT` と `DOUBLE` のオペランドは要確認になります。",
    },
    "unsigned": {
        "en": "`~0` is 18446744073709551615 on MySQL and -1 on Aurora DSQL. `~`, a negative operand and a negated shift count (`1 << -n`) are flagged",
        "ko": "`~0`은 MySQL에서 18446744073709551615이고 Aurora DSQL에서 -1입니다. `~`, 음수 피연산자, 부호를 뒤집은 시프트 횟수(`1 << -n`)는 검토 대상입니다.",
        "ja": "`~0` は MySQL では 18446744073709551615 ですが、Aurora DSQL では -1 です。`~`、負のオペランド、符号を反転したシフト量 (`1 << -n`) は要確認になります。",
    },
    "shift_count": {
        "en": "A shift count that can be negative or 64 or more.",
        "ko": "음수이거나 64 이상이 될 수 있는 시프트 횟수.",
        "ja": "シフト量が負の数、または 64 以上になる可能性がある場合。",
    },
    "mysql_bit_literal": {
        "en": "for a `BIT(1)` column, `active = b'1'` becomes `active = 1`. Beside a `BINARY`, `VARBINARY` or `BLOB` column it becomes a `bytea` string. Any other one is flagged",
        "ko": "`BIT(1)` 컬럼의 `active = b'1'`은 `active = 1`이 됩니다. `BINARY`, `VARBINARY`, `BLOB` 컬럼과 함께 쓰면 `bytea` 문자열이 됩니다. 그 밖의 리터럴은 검토 대상이며",
        "ja": "`BIT(1)` 列の `active = b'1'` は `active = 1` になります。`BINARY`、`VARBINARY`、`BLOB` の列と一緒に使われている場合は、`bytea` 文字列になります。それ以外は要確認になり",
    },
    "bang_condition": {
        "en": "`WHERE qty` becomes `WHERE qty <> 0`. The same applies to `NOT qty`, `!qty`, `qty AND …`, `qty IS TRUE` and `IF(qty, …)`.",
        "ko": "`WHERE qty`는 `WHERE qty <> 0`이 됩니다. `NOT qty`, `!qty`, `qty AND …`, `qty IS TRUE`, `IF(qty, …)`도 마찬가지입니다.",
        "ja": "`WHERE qty` は `WHERE qty <> 0` になります。`NOT qty`、`!qty`、`qty AND …`、`qty IS TRUE`、`IF(qty, …)` も同様です。",
    },
    "pg_session_settings": {
        "en": "`SET` or `set_config()` of a parameter that a session cannot set, such as "
        "`session_replication_role` or `work_mem` | Flagged",
        "ko": "`session_replication_role`, `work_mem`처럼 세션에서 설정할 수 없는 파라미터의 `SET`이나 `set_config()` | 검토 대상입니다.",
        "ja": "セッションで設定できないパラメータ (`session_replication_role`、`work_mem` など) を指定した `SET` または `set_config()` | 要確認。",
    },
    "pg_continued_strings": {
        "en": "`'2024-01-'` then `'01'` becomes `'2024-01-01'`",
        "ko": "`'2024-01-'` 다음 줄에 `'01'`이 있으면 `'2024-01-01'`이 됩니다",
        "ja": "`'2024-01-'` の次の行に `'01'` がある場合は、`'2024-01-01'` になります",
    },
    "pg_bit_string": {
        "en": "A bit string (`B'...'`, `X'...'`) | Flagged: Aurora DSQL has no bit type | Write the bits as text (`'10101'`) or as the number.",
        "ko": "비트 문자열(`B'...'`, `X'...'`) | 검토 대상입니다. Aurora DSQL에는 비트 타입이 없습니다. | 비트를 텍스트(`'10101'`)나 숫자로 쓰세요.",
        "ja": "ビット文字列 (`B'...'`、`X'...'`) | 要確認。Aurora DSQL にはビット型がありません。 | ビットをテキスト (`'10101'`) または数値で書きます。",
    },
}
# The PostgreSQL sentences sit in the PostgreSQL-source note.
_PG_NOTE = {"en": "### PostgreSQL source", "ko": "### PostgreSQL 소스", "ja": "### PostgreSQL ソース"}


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
     "SELECT set_config('work_mem', '64MB', false)", MANUAL_GRADE, ["SESSION_SETTING"]),
    (POSTGRES, "BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN ISOLATION LEVEL REPEATABLE READ",
     AUTO, []),
    (POSTGRES, "SET search_path = app", "SET search_path = app", AUTO, []),
    # Continued strings in a statement written again (an ABORT is): N'', B'', X'' join; E'' /
    # U&'' are copied, -- comment included.
    (POSTGRES, "ABORT; SELECT N'ab'\n'cd'", "ROLLBACK; SELECT N'abcd'", AUTO, []),
    (POSTGRES, "ABORT; SELECT B'101'\n'01'", "ROLLBACK; SELECT b'10101'", MANUAL_GRADE,
     ["BIT_STRING"]),
    (POSTGRES, "ABORT; SELECT X'1F'\n'2A'", "ROLLBACK; SELECT x'1F2A'", MANUAL_GRADE,
     ["BIT_STRING"]),
    (POSTGRES, "ABORT; SELECT E'a\\tb' -- c\n'c\\td'",
     "ROLLBACK; SELECT E'a\\tb' -- c\n'c\\td'", AUTO, []),
    (POSTGRES, "ABORT; SELECT U&'d\\0061t' -- c\n'\\0061'",
     "ROLLBACK; SELECT U&'d\\0061t' -- c\n'\\0061'", AUTO, []),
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
