# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The manual (en, ko, ja) describes the CDC network-type gate as it behaves after its
v0.1.592 release follow-up, and chapter 13 lists it among the capture-table refusals.

* A table is judged by its column types on Aurora DSQL, which Start CDC (and Retry CDC's
  job) reads before it starts; on a PostgreSQL source a table the last catalog read does not
  hold is not refused on its applied DDL alone, and the Start CDC section warns instead
  (*Start CDC will check network-address columns*).
* Only the columns CDC sends count: one excluded from the capture, or a STORED generated
  column, does not.
* Chapter 6 gives the remedy (Delete CDC infrastructure and deploy it again, or leave the
  table out) right after the refusal, for a refused table, and not after the Start CDC
  section's warning, which needs no redeploy unless Start CDC then refuses the table; it
  says what Start CDC does when its read fails (it stops, changing nothing, until the read
  succeeds).
* Chapter 13's table of what the table set can do in Full load + CDC lists the names CDC
  cannot stream and the pipeline's table cap, but not this refusal on CDC infrastructure
  older than sink plugin v58: it now has a row in the same shape (what the user sees, why,
  and the two ways on -- Delete CDC infrastructure and deploy it again, or untick the
  table -- and that a table created as text by 0.1.591 or earlier is not refused). Its
  untick route carries no "not one the Full Load read in parts": that lock is MySQL's only.

Fact pins: the headers and the plugin version come from the gate, and the judgement from
``cdc_network_type_tables`` itself.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

LANGUAGES = ("en", "ko", "ja")
_MANUAL = Path(__file__).resolve().parents[1] / "docs" / "manual"


def _flat(language: str, text: str) -> str:
    if language == "ja":
        return re.sub(r"\s+", "", text)
    return re.sub(r"\s+", " ", text)


def _chapter(language: str, name: str) -> str:
    return _flat(language, (_MANUAL / language / name).read_text(encoding="utf-8"))


def _has(language: str, text: str, phrase: str) -> bool:
    return _flat(language, phrase).strip() in text


def _ddl(column_type: str) -> SimpleNamespace:
    return SimpleNamespace(
        target_ddl=f'CREATE TABLE "app"."hosts" ("id" bigint PRIMARY KEY, "ip" {column_type})'
    )


def test_the_gate_judges_by_the_catalog_and_counts_only_the_columns_cdc_sends() -> None:
    """The facts the manual is pinned to below."""
    from dsql_migrator.core.cdc import NETWORK_TYPE_MIN_PLUGIN_VERSION
    from dsql_migrator.ui.data_migration._models import (
        CDC_NETWORK_TYPE_HEADER,
        CDC_NETWORK_TYPE_UNCONFIRMED_HEADER,
        CDC_NETWORK_TYPE_UNREAD_HEADER,
        cdc_network_type_tables,
    )

    assert NETWORK_TYPE_MIN_PLUGIN_VERSION == "v58"
    assert CDC_NETWORK_TYPE_HEADER == "This CDC infrastructure cannot stream network-address columns"
    assert CDC_NETWORK_TYPE_UNCONFIRMED_HEADER == "Start CDC will check network-address columns"
    assert CDC_NETWORK_TYPE_UNREAD_HEADER == "Could not check network-address columns on Aurora DSQL"
    names = ["app.hosts"]
    applied = {"app.hosts": _ddl("inet")}
    native = {"app.hosts": {"id": "bigint", "ip": "inet"}}
    # The catalog decides over the applied DDL: a column created as text is not counted.
    assert cdc_network_type_tables(names, applied=applied) == names
    assert cdc_network_type_tables(
        names, applied=applied, live_column_types={"app.hosts": {"id": "bigint", "ip": "text"}}
    ) == []
    # Only the columns CDC sends count.
    assert cdc_network_type_tables(names, live_column_types=native) == names
    assert cdc_network_type_tables(
        names, live_column_types=native, uncaptured={"app.hosts": ["ip"]}
    ) == []
    # A table the catalog does not hold is left to the live read (catalog_only).
    assert cdc_network_type_tables(names, applied=applied, catalog_only=True) == []


# What chapters 4 and 6 must now say about how a table is judged.
_JUDGED = {
    "en": {
        "04-cdc-and-dsql-constraints.md": (
            "A column that is `inet`, `cidr`, `macaddr` or `macaddr8` on Aurora DSQL",
            "a column that your exclusions keep out",
            "a STORED generated column",
        ),
        "06-limitations.md": (
            'Only a column CDC sends counts: an excluded or STORED generated column does not.',
            'Start CDC and Retry CDC judge a table by its column types on Aurora DSQL',
            '*Start CDC will check network-address columns* is only a warning',
        ),
    },
    "ko": {
        "04-cdc-and-dsql-constraints.md": (
            "Aurora DSQL에서 타입이 `inet`, `cidr`, `macaddr`, `macaddr8`인 컬럼",
            "제외 설정으로 뺀 컬럼",
            "STORED 생성 컬럼",
        ),
        "06-limitations.md": (
            "CDC가 보내는 컬럼만 해당합니다. 제외한 컬럼이나 STORED 생성 컬럼은 해당하지 않습니다.",
            "Start CDC와 Retry CDC는 Aurora DSQL에 있는 컬럼의 타입으로 판단합니다",
            "*Start CDC will check network-address columns*는 경고일 뿐입니다",
        ),
    },
    "ja": {
        "04-cdc-and-dsql-constraints.md": (
            "Aurora DSQL で `inet`、`cidr`、`macaddr`、`macaddr8` のいずれかになる列",
            "除外設定の対象になっている列",
            "STORED の生成列",
        ),
        "06-limitations.md": (
            "対象は CDC が送る列だけです。除外した列と STORED 生成列は対象になりません。",
            "Start CDC と Retry CDC は、Aurora DSQL での列の型でテーブルを判定します",
            "*Start CDC will check network-address columns* は警告にすぎません",
        ),
    },
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_chapters_4_and_6_say_how_the_gate_judges_a_table(language: str) -> None:
    # FAILS WITHOUT THE FIX: neither chapter said that excluded and generated columns do not
    # count, nor that a table the tool has not read on Aurora DSQL is checked when CDC
    # starts (chapter 6 never named the Start CDC section's warning).
    for name, phrases in _JUDGED[language].items():
        text = _chapter(language, name)
        for phrase in phrases:
            assert _has(language, text, phrase), (language, name, phrase)


# Chapter 13: the bold start of the dotted-name row (pinned by test_cdc_topic_names) and of
# the new network-type row, which follows it in the same table.
_DOTTED_ROW = {
    "en": "| **A table whose name CDC cannot stream**",
    "ko": "| **CDC가 스트리밍할 수 없는 이름의 테이블**",
    "ja": "| **CDC がストリーミングできない名前のテーブル**",
}
_NETWORK_ROW = {
    "en": "| **A PostgreSQL table with an `inet`, `cidr`, `macaddr` or `macaddr8` column, on CDC "
    "infrastructure deployed by a version before 0.1.592**",
    "ko": "| **0.1.592 이전 버전이 배포한 CDC 인프라에서, `inet`, `cidr`, `macaddr`, `macaddr8` "
    "컬럼이 있는 PostgreSQL 테이블**",
    "ja": "| **`inet`、`cidr`、`macaddr`、`macaddr8` の列を持つ PostgreSQL テーブル (0.1.592 より前の"
    "バージョンがデプロイした CDC インフラを使う場合)**",
}
_NETWORK_ROW_SAYS = {
    "en": (
        "Start CDC and Retry CDC refuse the capture",
        "**Delete CDC infrastructure** and deploy it again",
        "(#starting-cdc-again-after-a-delete)",
        "Or untick the table, or exclude the column",
        "(06-limitations.md#postgresql-specifics)",  # how the gate judges a table
    ),
    "ko": (
        "Start CDC와 Retry CDC가 캡처를 거부합니다",
        "**Delete CDC infrastructure**를 실행하고 다시 배포합니다",
        "(#삭제-후-다시-cdc-시작)",
        "또는 테이블의 체크를 해제하거나 그 컬럼을 제외합니다",
        "(06-limitations.md#postgresql-관련-사항)",  # how the gate judges a table
    ),
    "ja": (
        "Start CDC と Retry CDC がキャプチャを拒否します",
        "**Delete CDC infrastructure** を実行し、もう一度デプロイします",
        "(#削除した後に-cdc-をもう一度開始する)",
        "または、テーブルのチェックを外すか、列を除外します",
        "(06-limitations.md#postgresql-固有の事項)",  # how the gate judges a table
    ),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_chapter_13_lists_the_network_type_refusal_beside_the_dotted_name_one(
    language: str,
) -> None:
    # FAILS WITHOUT THE FIX: chapter 13 had no row for this refusal.
    from dsql_migrator.ui.data_migration._models import CDC_NETWORK_TYPE_HEADER

    lines = (_MANUAL / language / "13-excluding-tables-and-columns.md").read_text(
        encoding="utf-8"
    ).splitlines()
    (dotted,) = [i for i, line in enumerate(lines) if line.startswith(_DOTTED_ROW[language])]
    # The next row of the same table, one physical line (a table row cannot wrap).
    row = lines[dotted + 1]
    assert row.startswith(_NETWORK_ROW[language]), (language, row[:160])
    assert row.endswith(" |") and row.count(" | ") in (1, 2), language
    flat = _flat(language, row)
    for phrase in _NETWORK_ROW_SAYS[language]:
        assert _has(language, flat, phrase), (language, phrase)
    assert f"*{CDC_NETWORK_TYPE_HEADER}*" in flat or _has(
        language, flat, f"*{CDC_NETWORK_TYPE_HEADER}*"
    ), language
    # (*CDC_NETWORK_TYPE_UNCONFIRMED_HEADER* is only in chapter 6: test_chapter_6_gives_the_remedy...)
    # Deploy CDC infrastructure registers the bundled plugin, which streams such a table, so
    # the row does not say it refuses (unlike the dotted-name row).
    assert "Deploy CDC infrastructure" not in flat, language
    # FAILS WITHOUT THE FIX: the row (PostgreSQL tables only) carried the MySQL-only
    # exception of a table the Full Load read in parts, which never locks a PostgreSQL one.
    assert not _has(language, flat, _READ_IN_PARTS[language]), language


# How each language words the read-in-parts exception the dotted-name and table-cap rows
# keep (both apply to MySQL).
_READ_IN_PARTS = {
    "en": "not one the Full Load read in parts",
    "ko": "Full Load가 나누어 읽은 테이블은 해제할 수 없습니다",
    "ja": "Full Load が分割して読んだテーブルは外せません",
}


def test_a_postgresql_full_load_locks_no_table_as_read_in_parts() -> None:
    """The fact the network-type row is pinned to: a PostgreSQL job's watermark has no
    binlog start point, so split_read_tables names none of its tables, sharded or not."""
    from dsql_migrator.ui.data_migration._models import split_read_tables

    job = SimpleNamespace(
        watermark=SimpleNamespace(slot_name="slot", wal_lsn="0/1", binlog_file=None),
        chunks=[SimpleNamespace(chunk_id="app.hosts", reader_shards=4)],
    )
    assert split_read_tables(job) == []


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_other_capture_rows_keep_the_read_in_parts_exception(language: str) -> None:
    text = (_MANUAL / language / "13-excluding-tables-and-columns.md").read_text(encoding="utf-8")
    assert _has(language, _flat(language, text), _READ_IN_PARTS[language]), language


# Chapter 6: the remedy follows the refusal, for a refused table; the warning case says
# nothing needs redeploying unless Start CDC refuses; and the read failure stops Start.
_CH6_ORDER = {
    "en": (
            'To fix a refused table, **Delete CDC infrastructure** and deploy it again',
            '*Start CDC will check network-address columns* is only a warning',
            'means that the read failed and nothing changed',
            'Run Start CDC again once Aurora DSQL can be read.',
        ),
    "ko": (
        "거부된 테이블은 **Delete CDC infrastructure**를 실행하고 다시 배포하거나",
        "*Start CDC will check network-address columns*는 경고일 뿐입니다",
        "읽기가 실패했고 아무것도 바뀌지 않았다는 뜻입니다",
        "Aurora DSQL을 읽을 수 있게 되면 Start CDC를 다시 실행하세요.",
    ),
    "ja": (
        "拒否されたテーブルを移行するには、**Delete CDC infrastructure** を実行してもう一度デプロイするか",
        "*Start CDC will check network-address columns* は警告にすぎません",
        "読み取りに失敗し、何も変更されなかったことを示します",
        "Aurora DSQL を読み取れるようになったら、Start CDC を再実行してください。",
    ),
}
_CH6_STALE = {
    "en": "if that read fails, by its DDL and the last catalog read",
    "ko": "그 읽기가 실패하면 DDL과 마지막으로 읽은 카탈로그로 판단하고",
    "ja": "その読み取りに失敗すると DDL と最後に読み取ったカタログで判定し",
}
_PG_SPECIFICS = {
    "en": '#### Network-address columns',
    "ko": "#### 네트워크 주소 컬럼",
    "ja": "#### ネットワークアドレスの列",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_chapter_6_gives_the_remedy_for_a_refused_table_not_the_warning(language: str) -> None:
    # FAILS WITHOUT THE FIX: the remedy came right after the warning case ("only warns ...
    # instead of refusing it. Delete CDC infrastructure ..."), so it read as the action for
    # the warning, and the read-failure clause described the fallback this version replaced.
    from dsql_migrator.ui.data_migration._models import CDC_NETWORK_TYPE_UNREAD_HEADER

    text = _chapter(language, "06-limitations.md")
    bullet = text.split(_flat(language, _PG_SPECIFICS[language]), 1)[1]
    bullet = bullet.split(_flat(language, "- **"), 1)[0]
    remedy, warns, fails, again = (_flat(language, p).strip() for p in _CH6_ORDER[language])
    for phrase in (remedy, warns, fails, again):
        assert phrase in bullet, (language, phrase)
    assert bullet.index(remedy) < bullet.index(warns) < bullet.index(fails), language
    assert f"*{_flat(language, CDC_NETWORK_TYPE_UNREAD_HEADER)}*" in bullet, language
    assert not _has(language, bullet, _CH6_STALE[language]), language
    # The redeploy is named once, before the warning case: never as its action.
    delete = _flat(language, "Delete CDC infrastructure")
    assert bullet.count(delete) == 1 and bullet.index(delete) < bullet.index(warns), language
