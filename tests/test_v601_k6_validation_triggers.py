# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.601 review follow-ups to Validation's "Tables needing attention" block.

* A table whose row counts differ no longer also says "Checksum differs (row counts equal,
  but data is not)." A CHECKSUM comparison checksums a table whose counts differ too (the
  per-row checksum runs whatever the counts, unless the fast sweep skips it), so such a
  table's checksum differs as well, and the block said, right under "Row count differs",
  that its row counts were equal. The checksum line is kept for the table it describes: row
  counts equal, data not.
* Section 5.4 says a report restored after an app restart names a table's Aurora DSQL
  triggers only once that table is re-checked (the trigger read is kept in memory only, so
  a restored report has none until a re-check reads again).

Everything runs the real code on doubles (no database, no AWS).
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import TableValidationResult
from dsql_migrator.ui.validation import _failure_reasons

from tests.test_manual_v597 import LANGS, _between, _flat, _has
from tests.test_v597_validation_checksum_triggers import (
    ITEMS,
    ORDERS,
    USERS,
    _CHECKSUM_REASON,
    _checksum_differs,
    _count_differs,
    _match,
    _screen,
    _trigger,
)


def _counts_differ(source: int, target: int, *, checksum_match=False) -> TableValidationResult:
    return TableValidationResult(
        table="app.orders", source_row_count=source, target_row_count=target,
        row_count_match=False, source_checksum="a", target_checksum="b",
        checksum_match=checksum_match, matched=False,
    )


# ---------------------------------------------------------------------------
# K6-2: a count mismatch does not say its row counts are equal
# ---------------------------------------------------------------------------


def test_a_count_mismatch_whose_checksum_differs_too_gives_only_the_count_reason() -> None:
    assert _failure_reasons(_counts_differ(10, 9)) == [
        "Row count differs — source 10, target 9."]


def test_no_reason_of_a_count_mismatch_says_the_counts_are_equal() -> None:
    for item in (_counts_differ(10, 9), _counts_differ(9, 10), _counts_differ(10, 9,
                                                                             checksum_match=None)):
        assert not any("row counts equal" in reason for reason in _failure_reasons(item))


def test_a_checksum_mismatch_with_equal_counts_still_says_so() -> None:
    assert _failure_reasons(_checksum_differs(ORDERS)) == [_CHECKSUM_REASON]


def test_the_failing_table_block_of_a_count_mismatch_after_a_checksum_run(monkeypatch):
    # The real screen and job: a CHECKSUM run checksums the count-mismatched table too.
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _count_differs(ITEMS),
                                    _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    s.run()
    assert s.block(ITEMS) == ["Row count differs — source 3, target 2."]
    assert s.block(ORDERS)[0] == _CHECKSUM_REASON  # the trigger line follows it


def test_a_quarantine_explained_deficit_keeps_its_attribution_and_no_checksum_line(monkeypatch):
    s = _screen(monkeypatch, items=[_count_differs(ORDERS, quarantined=2), _match(ITEMS),
                                    _match(USERS)])
    s.run()
    block = s.block(ORDERS)
    assert block[0] == "Row count differs — source 3, target 1."
    assert block[1].startswith("Fully explained: 2 rows")
    assert _CHECKSUM_REASON not in block


# ---------------------------------------------------------------------------
# K6-3: the manual says a restored report names the triggers after a Re-check
# ---------------------------------------------------------------------------

_RESTORED = {
    "en": "(After an app restart, a restored report names the triggers only once you "
    "**Re-check** that table.)",
    "ko": "(앱을 재시작한 뒤 복원된 보고서는 그 테이블을 **Re-check**해야 트리거를 알려 줍니다.)",
    "ja": "（アプリを再起動した後に復元されたレポートは、そのテーブルを **Re-check** して初めて"
    "トリガーを示します。）",
}
_SURPLUS = {"en": "A **target surplus**", "ko": "**타깃 잉여**", "ja": "**ターゲット超過**"}
_RULE_OF_THUMB = {"en": "**Rule of thumb:**", "ko": "**경험칙:**", "ja": "**経験則:**"}
_TRIGGER_BULLET = {
    "en": "A CHECKSUM difference on a table that has a trigger on Aurora DSQL",
    "ko": "Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이",
    "ja": "Aurora DSQL にトリガーがあるテーブルの CHECKSUM の差異",
}


@pytest.mark.parametrize("lang", LANGS)
def test_5_4_says_a_restored_report_names_the_triggers_after_a_re_check(lang: str) -> None:
    section = _between(lang, "05-validation.md", "## 5.4", "## 5.5")
    sentence = _flat(lang, _RESTORED[lang])
    assert _has(lang, section, _RESTORED[lang]), lang
    at = section.index(sentence)
    # In the trigger bullet: after its start, before the rule of thumb.
    assert section.index(_flat(lang, _TRIGGER_BULLET[lang])) < at, lang
    assert section.index(_flat(lang, _SURPLUS[lang])) < at, lang
    assert at < section.index(_flat(lang, _RULE_OF_THUMB[lang])), lang


def test_fact_a_restored_report_names_none_and_a_re_check_reads_them(monkeypatch):
    s = _screen(monkeypatch, items=[_checksum_differs(ORDERS), _match(ITEMS), _match(USERS)],
                triggers={ORDERS: [_trigger("audit")]})
    s.run()
    s.state.restore(s.state.result, None)  # the saved report after an app restart
    assert s.state.checksum_triggers == {}
    assert s.block(ORDERS) == [_CHECKSUM_REASON]
    s.recheck([ORDERS])  # the table's Re-check
    assert [names for names, _c in s.reads][-1] == [ORDERS]
    assert any(t.startswith("Trigger on Aurora DSQL: audit") for t in s.block(ORDERS))
