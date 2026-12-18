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
* Chapter 13's table of what the table set can do in Full load + CDC lists the names CDC
  cannot stream and the pipeline's table cap, but not this refusal on CDC infrastructure
  older than sink plugin v58: it now has a row in the same shape (what the user sees, why,
  and the two ways on -- Delete CDC infrastructure and deploy it again, or untick the
  table -- and that a table created as text by 0.1.591 or earlier is not refused).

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
        cdc_network_type_tables,
    )

    assert NETWORK_TYPE_MIN_PLUGIN_VERSION == "v58"
    assert CDC_NETWORK_TYPE_HEADER == "This CDC infrastructure cannot stream network-address columns"
    assert CDC_NETWORK_TYPE_UNCONFIRMED_HEADER == "Start CDC will check network-address columns"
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
            "A table is judged by its column types on Aurora DSQL, which Start CDC reads before "
            "it starts, and only by the columns CDC sends",
            "nor is one whose such column is excluded from the capture or is a STORED generated "
            "column",
        ),
        "06-limitations.md": (
            "Only a column CDC sends counts: one excluded from the capture, or a STORED "
            "generated column, does not.",
            "A table is judged by its column types on Aurora DSQL, which Start CDC and Retry "
            "CDC read before they start",
            "the Start CDC section only warns (*Start CDC will check network-address columns*) "
            "instead of refusing it.",
        ),
    },
    "ko": {
        "04-cdc-and-dsql-constraints.md": (
            "테이블은 Start CDC가 시작하기 전에 읽는 Aurora DSQL의 컬럼 타입으로, 그리고 CDC가 "
            "보내는 컬럼만으로 판단합니다",
            "그런 컬럼이 캡처에서 제외되었거나 STORED 생성 컬럼인 테이블도 거부되지 않습니다",
        ),
        "06-limitations.md": (
            "CDC가 보내는 컬럼만 셉니다: 캡처에서 제외한 컬럼이나 STORED 생성 컬럼은 세지 않습니다.",
            "테이블은 Start CDC와 Retry CDC가 시작하기 전에 읽는 Aurora DSQL의 컬럼 타입으로 "
            "판단하며",
            "Start CDC 섹션은 거부하지 않고 경고만 합니다(*Start CDC will check network-address "
            "columns*)",
        ),
    },
    "ja": {
        "04-cdc-and-dsql-constraints.md": (
            "テーブルは、Start CDC が開始の前に読み取る Aurora DSQL の列の型で、CDC が送る列だけを"
            "見て判定します",
            "そうした列がキャプチャから除外されているテーブルや、それが STORED の生成列である"
            "テーブルも拒否されません",
        ),
        "06-limitations.md": (
            "数えるのは CDC が送る列だけです: キャプチャから除外した列や STORED の生成列は"
            "数えません。",
            "テーブルは、Start CDC と Retry CDC が開始の前に読み取る Aurora DSQL の列の型で"
            "判定します",
            "Start CDC のセクションは拒否せず、警告だけを表示します (*Start CDC will check "
            "network-address columns*)",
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
    "ja": "| **0.1.592 より前のバージョンがデプロイした CDC インフラ上の、`inet`、`cidr`、"
    "`macaddr`、`macaddr8` の列を持つ PostgreSQL テーブル**",
}
_NETWORK_ROW_SAYS = {
    "en": (
        "Start CDC and Retry CDC refuse the capture",
        "such a sink writes the value as `varchar`, which Aurora DSQL rejects for these types",
        "**Delete CDC infrastructure** and deploy it again, which registers sink plugin v58",
        "[Why the set locks](#why-the-set-locks)",
        "or untick the table here (not one the Full Load read in parts, above) and copy it in a "
        "Full load only migration once its writes stop",
        "Only a column CDC sends counts (not one excluded from the capture, nor a STORED "
        "generated column)",
        "so one that version 0.1.591 or earlier created with such a column as `text` is not "
        "refused",
    ),
    "ko": (
        "Start CDC와 Retry CDC는 그 캡처를 거부합니다",
        "그런 싱크는 값을 `varchar`로 쓰는데 Aurora DSQL은 이 타입들에 대해 이를 거부하므로",
        "**Delete CDC infrastructure** 후 다시 배포해 싱크 플러그인 v58을 등록하거나",
        "[집합이 잠기는 이유](#집합이-잠기는-이유)",
        "여기서 그 테이블의 선택을 해제하고(Full Load가 나누어 읽은 테이블은 제외, 위 참고)",
        "CDC가 보내는 컬럼만 세며(캡처에서 제외한 컬럼과 STORED 생성 컬럼은 세지 않음)",
        "0.1.591 이하 버전이 그런 컬럼을 `text`로 만든 테이블은 거부되지 않습니다",
    ),
    "ja": (
        "Start CDC と Retry CDC はそのキャプチャを拒否します",
        "そうした sink は値を `varchar` として書き込み、Aurora DSQL はこれらの型に対してそれを"
        "拒否するため",
        "**Delete CDC infrastructure** して再デプロイし、シンクプラグイン v58 を登録するか",
        "[集合がロックされる理由](#集合がロックされる理由)",
        "ここでそのテーブルの選択を外し (Full Load が分割して読んだテーブルは除く、上記参照)",
        "数えるのは CDC が送る列だけで (キャプチャから除外した列と STORED の生成列は数えません)",
        "バージョン 0.1.591 以前がそうした列を `text` として作成したテーブルは拒否されません",
    ),
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_chapter_13_lists_the_network_type_refusal_beside_the_dotted_name_one(
    language: str,
) -> None:
    # FAILS WITHOUT THE FIX: chapter 13 had no row for this refusal.
    from dsql_migrator.ui.data_migration._models import (
        CDC_NETWORK_TYPE_HEADER,
        CDC_NETWORK_TYPE_UNCONFIRMED_HEADER,
    )

    lines = (_MANUAL / language / "13-excluding-tables-and-columns.md").read_text(
        encoding="utf-8"
    ).splitlines()
    (dotted,) = [i for i, line in enumerate(lines) if line.startswith(_DOTTED_ROW[language])]
    # The next row of the same table, one physical line (a table row cannot wrap).
    row = lines[dotted + 1]
    assert row.startswith(_NETWORK_ROW[language]), (language, row[:160])
    assert row.endswith(" |") and row.count(" | ") == 1, language
    flat = _flat(language, row)
    for phrase in _NETWORK_ROW_SAYS[language]:
        assert _has(language, flat, phrase), (language, phrase)
    assert f"*{CDC_NETWORK_TYPE_HEADER}*" in flat or _has(
        language, flat, f"*{CDC_NETWORK_TYPE_HEADER}*"
    ), language
    assert _has(language, flat, f"*{CDC_NETWORK_TYPE_UNCONFIRMED_HEADER}*"), language
    # Deploy CDC infrastructure registers the bundled plugin, which streams such a table, so
    # the row does not say it refuses (unlike the dotted-name row).
    assert "Deploy CDC infrastructure" not in flat, language
