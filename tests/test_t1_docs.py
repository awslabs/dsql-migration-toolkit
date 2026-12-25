# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""T1: the manual says what the CDC sink does with a value over Aurora DSQL's 1 MiB per-value
limit since plugin v56 -- it refuses only a bytea value before writing; a text or JSON value
goes to Aurora DSQL, which limits it by its size after compression (measured for text), and a
value Aurora DSQL refuses is dead-lettered as an oversized value, with the column named when it
can be determined. Chapter 6's row says text is limited like json / jsonb, bytea by its raw
size. In English, Korean and Japanese."""

from __future__ import annotations

import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1] / "docs" / "manual"

# (chapter 4 §4.5, chapter 6's 1 MiB row): what each must say, and the old claims it must not.
_SAYS = {
    "en": (
        [
            "**`bytea`:** the raw size",
            "the size after Aurora DSQL's compression",
            "The sink refuses it **before writing**",
            "It goes to Aurora DSQL, as in Full Load",
            "dead-lettered as an oversized value",
        ],
        [
            '`text` | The compressed size',
        ],
        ["The sink measures each value **before writing**", "The sink measures values **before**",
         "(a `TEXT`/`bytea` value)", "can't be stored, whatever the type"],
    ),
    "ko": (
        (
            "**`bytea`:** 원래 크기",
            "Aurora DSQL이 압축한 뒤의 크기",
            "싱크가 **쓰기 전에** 거부하고",
            "Full Load와 마찬가지로 Aurora DSQL로 보냅니다",
            "초대형 값으로 dead letter가 되고",
        ),
        ["`text` | 압축한 뒤의 크기", "`bytea` | 원래 크기"],
        ["싱크가 쓰기 **전에** 각 값을 측정해", "싱크가 쓰기 **전에** 값을 측정하므로",
         "(`TEXT`/`bytea`)", "타입과 무관하게 저장할 수 없습니다"],
    ),
    "ja": (
        [
            "**`bytea`:** 元のサイズで測ります",
            "Aurora DSQL が圧縮した後のサイズで測ります",
            "sink が **書き込む前に** 拒否し",
            "Full Load と同じように、Aurora DSQL に送られます",
            "特大の値として dead letter になります",
        ],
        ["`text` | 圧縮後のサイズ", "`bytea` | 圧縮前のサイズ"],
        ["sink は **書き込み前に** 各値を測定し", "sink は書き込みの **前** に値を測定するため",
         "(`TEXT`/`bytea` 値)", "型に関係なく保存できません"],
    ),
}


@pytest.mark.parametrize("lang", sorted(_SAYS))
def test_the_manual_says_only_bytea_is_refused_before_writing(lang) -> None:
    chapter4 = (ROOT / lang / "04-cdc-and-dsql-constraints.md").read_text(encoding="utf-8")
    chapter6 = (ROOT / lang / "06-limitations.md").read_text(encoding="utf-8")
    in4, in6, gone = _SAYS[lang]
    for phrase in in4:
        assert phrase in chapter4, (lang, phrase)
    for phrase in in6:
        assert phrase in chapter6, (lang, phrase)
    for phrase in gone:
        assert phrase not in chapter4 and phrase not in chapter6, (lang, phrase)
    # The documented json / jsonb rule and its source stay in chapter 6's row.
    assert "supported-data-types.html" in chapter6
