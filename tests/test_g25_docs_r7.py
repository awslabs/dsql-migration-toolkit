# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""G25 round 7 (docs): the manual, in English, Korean and Japanese alike, states what round 7
shipped, and what it said before is pinned as stale so it cannot come back.

* (A2) Start CDC's own backstop to the Full Load step's new-start-point gate. On a MySQL source
  it refuses to move a CDC stack that has streamed forward to a start point newer than the one
  that stack last started from -- whatever the migration type, so a detour through Full load
  only (or CDC only) is no way around the gate -- and names the redeploy route. A start point
  at or before that one continues the stream; after a first Start CloudFormation rolled back, a
  later one is refused while the app still holds the start point that Start offered, and every
  one after an app restart (G25 round 8; the pins of what round 8 changed are in
  test_g25_docs_r8.py) -- since G26 only when the stack's CloudFormation events do not give that
  point either (test_g26_docs.py). On PostgreSQL nothing is refused: Start CDC
  continues from the stack's own slot, which a Full load only run leaves alone. Chapter 3 said
  a Full load only or CDC only migration was "not gated at all", chapters 4 and 10 promised a
  later MySQL CDC start "from the watermark" on any stack, chapter 6 listed a Start after a
  newer Full Load or Manual point as an ordinary recovery-mode start, and its lead said a
  Manual point "keeps the original start point".
* (B) chapter 6's remedies that give a stack that has streamed a new start point put Delete CDC
  infrastructure and a new deploy first, with no same-stack Manual route.
* (D) no restart after Stop CDC is called gapless without the retained-topics condition: the
  heartbeat, the restart of a pipeline an earlier version started, the purged-GTID resume, a
  sink-capacity change (chapter 7 and the Settings help text) and the Not gated entry.
* Validation's recovery card, as round 7 renders it: an unread CDC state takes the streamed
  order, CDC only switches the type, a stack that never streamed has no Stop CDC step, and Full
  load only has no CDC step.
* Accuracy outside A-D: Full load only's cut-over re-run chooses Drop & reload (the default
  Append applies no update or delete), the plugin list names v53, and Start over keeps a CDC
  stack whose new Full Load start point needs a redeploy.

Each check reads the CODE first (its own constants and the real derivations) and only then the
manual text, with the hard wrap undone (in ja, with no whitespace at all).
"""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest

from tests.test_g25_docs import _CDC_UI, LANGS, ROOT, _fact, _function, _has, _page, _section_43
from tests.test_g25_docs_r4 import _stale

_P03 = "03-full-load.md"
_P04 = "04-cdc-and-dsql-constraints.md"
_P05 = "05-validation.md"
_P06 = "06-limitations.md"
_P07 = "07-performance-and-tuning.md"
_P00 = "00-before-you-begin.md"
_P10 = "10-cut-over.md"
_P11 = "11-customer-faq.md"
_P13 = "13-excluding-tables-and-columns.md"
_SRC = ROOT / "src" / "dsql_migrator"


def _joined(path) -> str:
    """A Python source with adjacent string literals joined, so a message split across lines
    reads as the one string it is."""
    return re.sub(r'"\s*\n\s*"', "", path.read_text(encoding="utf-8"))


def _seed(file: str, pos: int) -> SimpleNamespace:
    return SimpleNamespace(binlog_file=file, binlog_position=pos)


def _all(lang: str, page: str, phrases: dict) -> None:
    text = _page(lang, page)
    for key, by_lang in phrases.items():
        assert _has(lang, text, by_lang[lang]), (lang, page, key)


# -- (A2) chapter 3: Start CDC refuses a newer MySQL start point --------------------------

_CH03_A2 = {
    "no-last-point": {
        "en": "A stopped stack whose last Start had no start point refuses every point",
        "ko": "멈춘 스택의 마지막 Start에 시작 지점이 없었다면 모든 지점을 거부합니다",
        "ja": "停止したスタックの最後の Start に開始位置がなかった場合は、すべての位置が拒否されます",
    },
    "what": {
        "en": "Start CDC refuses a start point that is newer than the one the stack last started "
        "from. Examples are the watermark of a later Full load only run, or a later **Manual** "
        "point.",
        "ko": "MySQL에서 Start CDC는 스택이 마지막으로 시작한 지점보다 더 새로운 시작 지점을 거부합니다. "
        "나중에 실행한 Full load only의 워터마크나 더 뒤의 **Manual** 지점이 그 예입니다.",
        "ja": "MySQL では、スタックが最後に開始した位置より新しい開始位置を、Start CDC が拒否します。後から"
        "実行した Full load only のウォーターマークや、より後の **Manual** の位置がその例です。",
    },
    # (2026-10-28, chapter 3 answer-first) The dialog, the click and the job that refuse the same
    # points, and the Manual point's way back to Automatic, are what the screen says at the moment:
    # the page keeps the rule, the header on both cards and the route (the code assertions above
    # still pin the words themselves).
    # G25 round 8 moved the rolled-back Start's half of this pin to test_g25_docs_r8.py: after
    # an app restart every start point is refused there, not only a later one until it.
    "not-refused": {
        "en": "A start point at or before the last one is accepted",
        "ko": "마지막 시작 지점과 같거나 그보다 이전인 지점은 받아들이며",
        "ja": "最後の位置と同じか、それより前の開始位置は受け付けられ",
    },
}
_CH03_STALE = {
    "en": ("Nor is a **Full load only** or **CDC only** migration gated at all.",),
    "ko": ("**Full load only**와 **CDC only** 마이그레이션은 아예 막히지 않습니다.",),
    "ja": ("**Full load only** と **CDC only** のマイグレーションはまったく制限されません。",),
}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_3_states_start_cdcs_newer_start_point_refusal_as_the_code_applies_it(
    lang: str,
) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.cdc_start_point_gate import (
        NEWER_POINT_HEADER,
        new_topics_route,
        newer_point_line,
        newer_point_notice,
    )
    from dsql_migrator.ui.data_migration._cdc_status import newer_start_point
    from dsql_migrator.ui.data_migration._models import MigrationType

    mysql = SourceType.MYSQL
    last = ("mysql-bin.000002", 500)
    newer, same, older = (
        _seed("mysql-bin.000003", 4),
        _seed(*last),
        _seed("mysql-bin.000002", 4),
    )

    def judge(seed, **facts):
        base = dict(
            has_committed_offset=False, connectors_exist=False, rolled_back=False,
            deployed_watermark=None, source_type=mysql,
        )
        return newer_start_point(seed, **{**base, **facts})

    # The code first. A stopped stack: a newer seed is refused, one at or before the last start
    # point (or no seed) continues, and with no recorded start point any seed is refused.
    assert judge(newer, has_committed_offset=True, deployed_watermark=last) is not None
    assert judge(same, has_committed_offset=True, deployed_watermark=last) is None
    assert judge(older, has_committed_offset=True, deployed_watermark=last) is None
    assert judge(None, has_committed_offset=True, deployed_watermark=last) is None
    assert judge(newer, has_committed_offset=True).last is None
    # Connectors in place (Retry CDC): refused only when provably past it -- hence "once it is
    # stopped" for the no-start-point case.
    assert judge(newer, connectors_exist=True, deployed_watermark=last) is not None
    assert judge(newer, connectors_exist=True) is None
    # A rolled-back first Start: judged against the seed it offered while the app knows it; the
    # retry from the same point is allowed. With no record of it, every seed is refused (G25
    # round 8) -- since G26 after an app restart only when the stack's events do not give it.
    assert judge(newer, rolled_back=True, offered_seed=last).rolled_back is True
    assert judge(same, rolled_back=True, offered_seed=last) is None
    unknown = judge(newer, rolled_back=True)
    assert unknown is not None and unknown.last is None and unknown.rolled_back is True
    assert judge(same, rolled_back=True) is not None
    # A stack never started is not judged.
    assert judge(newer) is None
    # The words: the header, the job's one-line form (under 300 characters as a job error's
    # first line), the route by type, and the Manual point's way back to Automatic.
    assert NEWER_POINT_HEADER == "This CDC stack cannot start from a newer start point"
    line = newer_point_line(MigrationType.FULL_LOAD_AND_CDC)
    assert line.startswith(
        "This CDC stack has streamed, so Start CDC does not move it forward to a newer start "
        "point"
    )
    assert len("Start CDC blocked: " + line) <= 300
    assert new_topics_route(MigrationType.CDC_ONLY).endswith("then Start CDC on the new stack")
    notice = newer_point_notice(
        point="the Manual start point (binlog mysql-bin.000003:4)",
        last="binlog mysql-bin.000002:500",
        rolled_back=False,
        migration_type=MigrationType.FULL_LOAD_AND_CDC,
        automatic_resumes=True,
    )
    assert notice[2] == NEWER_POINT_HEADER
    assert "set the CDC start point back to Automatic" in notice[3]

    page = _page(lang, _P03)
    assert _has(lang, page, "*This CDC stack cannot start from a newer start point*"), lang
    _all(lang, _P03, _CH03_A2)
    assert not _stale(lang, _CH03_STALE[lang]), lang


# -- (A2) PostgreSQL: nothing is refused, the stream continues from the stack's slot -------

# G25 round 8: the stream continues from the slot only if the stack's source connector streamed
# (a Full load only watermark has no slot, so the Start sends snapshot.mode=initial, which
# snapshots first otherwise); the re-worded pins are in test_g25_docs_r8.py.
_PG_CONTINUES = {
    _P03: {
        "en": "**PostgreSQL** has no such refusal. Start CDC continues from the stack's own "
        "replication slot",
        "ko": "**PostgreSQL**에는 이런 거부가 없습니다. 나중에 실행한 적재의 워터마크가 무엇이든, Start "
        "CDC는 스택 자체의 복제 슬롯에서 이어 갑니다",
        "ja": "**PostgreSQL** には、この拒否はありません。後のロードのウォーターマークにかかわらず、Start CDC は"
        "スタック自身のレプリケーションスロットから続けます",
    },
    _P06: {
        "en": "**PostgreSQL.** Start CDC continues from the stack's own replication slot",
        "ko": "**PostgreSQL.** Start CDC는 Full Load가 무엇을 기록했든 스택 자체의 복제 슬롯에서 이어 갑니다",
        "ja": "**PostgreSQL。** Start CDC は、Full Load が何を記録したかにかかわらず、スタック自身のレプリケーションスロットから続行します",
    },
}


@pytest.mark.parametrize("lang", LANGS)
def test_postgresql_refuses_no_newer_start_point_and_continues_from_its_slot(
    lang: str,
) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.data_migration._cdc_status import newer_start_point
    from dsql_migrator.ui.data_migration._cdc_ui import newer_start_point_refusal
    from dsql_migrator.ui.data_migration._models import MigrationType

    # The code first: no PostgreSQL stack is ever refused by the backstop, in any state.
    seed = _seed("mysql-bin.000003", 4)
    for facts in (
        dict(has_committed_offset=True, connectors_exist=False, rolled_back=False),
        dict(has_committed_offset=False, connectors_exist=True, rolled_back=False),
        dict(has_committed_offset=False, connectors_exist=False, rolled_back=True),
    ):
        assert newer_start_point(
            seed, deployed_watermark=("mysql-bin.000002", 500), offered_seed=None,
            source_type=SourceType.POSTGRES, **facts,
        ) is None
    stopped = SimpleNamespace(
        cdc_has_committed_offset=True, cdc_connector_names=[], cdc_stack_phase="infra",
        cdc_deployed_watermark=("mysql-bin.000002", 500), cdc_offered_seed=None,
        cdc_stack_phase_status="UPDATE_COMPLETE", migration_type=MigrationType.CDC_ONLY,
    )
    assert newer_start_point_refusal(stopped, seed, SourceType.POSTGRES) is None
    assert newer_start_point_refusal(stopped, seed, SourceType.MYSQL) is not None

    for page, by_lang in _PG_CONTINUES.items():
        assert _has(lang, _page(lang, page), by_lang[lang]), (lang, page)


# -- (A2) chapters 0 and 4: a later CDC start after a Full load only run ------------------

# G25 round 8 re-worded the rest of both sentences -- PostgreSQL continues from the slot only if
# the stack's source connector streamed, and MySQL's route switches the type before the CDC
# step's Delete (rule F) with a Drop & reload copy after an append (rule E): those pins, and the
# round-7 wording as stale, are in test_g25_docs_r8.py.
# Chapter 0 ("Choose a migration type") keeps these sentences as written. §4.3 (answer-first) says the same in its note on a
# later CDC start after Full load only: PostgreSQL's source connector creates its own slot and
# re-snapshots every selected table first, MySQL starts at the watermark with no re-read unless
# the stack has streamed -- and Start CDC then refuses the newer start point.
_LATER_START = {
    "pg": {
        "en": "**PostgreSQL:** on a new CDC stack, CDC first copies every selected table again",
        "ko": "**PostgreSQL:** 새 CDC 스택에서는 CDC가 선택한 모든 테이블을 처음부터 다시 복사합니다",
        "ja": "**PostgreSQL:** 新しい CDC スタックでは、CDC が最初に、選択したすべてのテーブルをもう一度"
        "コピーします",
    },
    "mysql": {
        "en": "CDC starts from the point that the Full Load recorded",
        "ko": "CDC는 Full Load가 기록한 지점에서 시작합니다",
        "ja": "CDC は、Full Load が記録した位置から始まります",
    },
}
_LATER_START_STALE = {
    "en": ("so a later CDC start resumes from the watermark with no re-read",),
    "ko": ("나중에 CDC를 시작해도 재읽기 없이 워터마크부터 재개합니다",),
    "ja": ("後から CDC を開始してもウォーターマークから再読み込みなしで再開できます",),
}
_RECOVERY_STALE = {
    "en": (
        "the first Start, a Start after a newer Full Load or Manual point, or the first Start "
        "after Delete CDC infrastructure",
        "a Start after **Re-run Full Load** or a newer Manual point, and the first Start after",
    ),
    "ko": (
        "첫 Start, 더 새 Full Load나 Manual 지점 이후의 Start, Delete CDC infrastructure 후의 첫 Start",
        "**Re-run Full Load**나 더 새 Manual 지점 이후의 Start, 그리고",
    ),
    "ja": (
        "初回の Start、より新しい Full Load や Manual 位置の後の Start、Delete CDC infrastructure 後の"
        "初回 Start",
        "**Re-run Full Load** やより新しい Manual 位置の後の Start、そして",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_a_later_cdc_start_after_full_load_only_is_scoped_to_the_stack_it_meets(
    lang: str,
) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.data_migration._cdc_status import newer_start_point

    # The code first: the Full load only watermark is newer than where a streamed MySQL stack
    # last started, so it is refused; on a stack that never streamed it is the first start.
    wm = _seed("mysql-bin.000009", 4)
    common = dict(connectors_exist=False, rolled_back=False, source_type=SourceType.MYSQL)
    assert newer_start_point(
        wm, has_committed_offset=True, deployed_watermark=("mysql-bin.000002", 500), **common
    ) is not None
    assert newer_start_point(
        wm, has_committed_offset=False, deployed_watermark=None, **common
    ) is None

    text = _page(lang, _P00)
    for key in ("pg", "mysql"):
        assert _has(lang, text, _LATER_START[key][lang]), (lang, _P00, key)
    section = _section_43(lang)
    assert _fact(lang, section, "pg-after-full-load-only"), lang
    assert _fact(lang, section, "mysql-after-full-load-only"), lang
    assert _fact(lang, section, "newer-refused"), lang
    assert not _stale(lang, _LATER_START_STALE[lang] + _RECOVERY_STALE[lang]), lang


# -- chapter 6's lead: a Manual point is a new start point ---------------------------------

# G132 moved this pin with the text: "not affected" read as "available whatever CDC does", but
# while CDC streams they wait for Stop CDC like every Full Load (G129).
_MANUAL_IS_NEW = {  # 2026-10-26: 6.2's start-point table says the first half in its Reload-specific-tables row
    "en": (
            'keep the original start point, so you can run them once CDC is stopped',
            'changes made between where CDC stopped and the new point are not replicated',
        ),
    "ko": (
        "원래 시작 지점을 유지하므로, CDC를 멈추면 바로 실행할 수 있습니다",
        "CDC가 멈춘 곳과 새 지점 사이의 변경은 복제되지 않습니다",
    ),
    "ja": (
        "元の開始位置を維持します。CDC が停止していれば実行できます",
        "CDC が停止した位置から新しい開始位置までの変更は複製されません",
    ),
}
_MANUAL_STALE = {
    "en": (
        "**Manual** start points, **Reload specific tables** and **Retry unfinished tables** "
        "keep the original start point",
        "**A new CDC start point needs new CDC topics first (Full load + CDC).**",
    ),
    "ko": (
        "**Manual** 시작 지점, **Reload specific tables**, **Retry unfinished tables**는 원래 시작 "
        "지점을 유지하므로",
        "**새 CDC 시작 지점에는 새 CDC 토픽이 먼저 필요합니다 (Full load + CDC).**",
    ),
    "ja": (
        "**Manual** の開始位置、**Reload specific tables**、**Retry unfinished tables** は元の開始"
        "位置を維持するため",
        "**新しい CDC の開始位置には、まず新しい CDC トピックが必要です (Full load + CDC)。**",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_6_lead_says_a_manual_point_is_a_new_start_point(lang: str) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.cdc_start_point_gate import NEWER_POINT_HEADER
    from dsql_migrator.ui.data_migration._cdc_ui import newer_start_point_refusal
    from dsql_migrator.ui.data_migration._models import MigrationType

    # The code first: on a stopped MySQL stack a Manual point past where it last started is
    # refused (it is a new start point, not the original one), and the notice names Automatic
    # as the way to continue the stream when the job's watermark would.
    stopped = SimpleNamespace(
        cdc_has_committed_offset=True, cdc_connector_names=[], cdc_stack_phase="infra",
        cdc_deployed_watermark=("mysql-bin.000002", 500), cdc_offered_seed=None,
        cdc_stack_phase_status="UPDATE_COMPLETE",
        migration_type=MigrationType.FULL_LOAD_AND_CDC,
    )
    refused = newer_start_point_refusal(
        stopped, _seed("mysql-bin.000003", 4), SourceType.MYSQL, origin="manual",
        job_watermark=_seed("mysql-bin.000002", 500),
    )
    assert refused is not None and refused[0][2] == NEWER_POINT_HEADER
    assert "set the CDC start point back to Automatic" in refused[0][3]

    for fact in _MANUAL_IS_NEW[lang]:
        assert _has(lang, _page(lang, _P06), fact), (lang, fact)
    assert not _stale(lang, _MANUAL_STALE[lang]), lang


# -- (B) chapter 6's remedies on a stack that has streamed: new topics first ---------------

_CH06_ROUTES = {
    "ddl": {
        "en": '[move CDC to a new start point](#moving-cdc-to-a-new-start-point) after the statement',
        "ko": "[CDC를 그 DDL 문 이후의 새 시작 지점으로 옮기세요](#cdc를-새-시작-지점으로-옮기기)",
        "ja": "その文より後の位置に [CDC を移します](#cdc-を新しい開始位置に移す)",
    },
    "schema-change": {
        "en": 'If the CDC stack has streamed, choose **Delete CDC infrastructure** and deploy it again',
        "ko": "CDC 스택이 스트리밍한 적이 있으면 **Delete CDC infrastructure**를 선택하고 다시 배포합니다",
        "ja": "CDC スタックがストリーミングしたことがある場合は、**Delete CDC infrastructure** を選択し、もう一度デプロイします",
    },
    "schema-change-start": {
        "en": 'To continue after a refusal, [move CDC to a new start point](#moving-cdc-to-a-new-start-point)',
        "ko": "거부된 뒤 계속하려면 [CDC를 새 시작 지점으로 옮기세요](#cdc를-새-시작-지점으로-옮기기)",
        "ja": "拒否された後に続行するには、[CDC を新しい開始位置に移す手順](#cdc-を新しい開始位置に移す) を行ってください",
    },
    "gtid-mode": {
        "en": 'and start CDC again. Or [move CDC to a new start point](#moving-cdc-to-a-new-start-point)',
        "ko": "되돌리고 CDC를 다시 시작합니다. 또는 [CDC를 새 시작 지점으로 옮깁니다](#cdc를-새-시작-지점으로-옮기기)",
        "ja": "CDC をもう一度開始します。または、[CDC を新しい開始位置に移します](#cdc-を新しい開始位置に移す)",
    },
    "purged": {
        "en": 'and Start CDC again. - [Move CDC to a new start point](#moving-cdc-to-a-new-start-point)',
        "ko": "Start CDC를 다시 실행합니다. - [CDC를 새 시작 지점으로 옮깁니다](#cdc를-새-시작-지점으로-옮기기)",
        "ja": "CDC をもう一度開始します。 - [CDC を新しい開始位置に移します](#cdc-を新しい開始位置に移す)",
    },
}
_CH06_ROUTES_STALE = {
    "en": (
        "Stop CDC, then give CDC a start point after the statement:",
        "so Start CDC moves the offset forward to it",
        "Start never rewinds a stopped stack's offset, but it does advance it",
        "Manual — start from a later binlog position instead",
    ),
    "ko": (
        "CDC를 Stop한 다음, 그 문 이후의 시작 지점을 CDC에 주세요:",
        "Start CDC가 오프셋을 그 위치로 앞당깁니다",
        "Start는 멈춘 스택의 오프셋을 되감지는 않지만 앞으로는 이동합니다",
        "Manual — start from a later binlog position instead",
    ),
    "ja": (
        "CDC を Stop してから、その文より後の開始位置を CDC に与えてください:",
        "Start CDC がオフセットをそこまで進めます",
        "Start は停止中のスタックのオフセットを巻き戻しませんが、前には進めます",
        "Manual — start from a later binlog position instead",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_6_remedies_put_new_topics_first_on_a_stack_that_has_streamed(
    lang: str,
) -> None:
    from dsql_migrator.core import cdc_deployer as deployer
    from dsql_migrator.ui.cdc_start_point_gate import NEW_TOPICS, _ways_after_change
    from dsql_migrator.ui.data_migration._models import MigrationType

    # The code first: every connector diagnosis that offers a new start point names new topics
    # before any re-run, with the Manual alternative on the new stack.
    route = deployer._NEW_START_POINT_ROUTE
    assert route.startswith(
        "This stack has streamed, so a new start point needs new CDC topics: Delete CDC "
        "infrastructure and deploy it again"
    )
    assert route.index("Delete CDC infrastructure") < route.index("Re-run Full Load") < (
        route.index("Start CDC")
    )
    assert "On the new stack you can instead choose Manual" in route
    for text in (
        deployer._UNPARSEABLE_DDL_GUIDANCE,
        deployer._PURGED_GTIDS_GUIDANCE,
        deployer._ANONYMOUS_GTID_GUIDANCE,
        deployer._UNKNOWN_TABLE_GUIDANCE,
    ):
        assert route in text
    # ...and the start-point check's way forward on a resume: new topics first, Manual only on
    # the new stack, and the start-point card offers no same-stack Manual position any more.
    for kind in (MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY):
        way = _ways_after_change("binlog mysql-bin.000002:500", kind, streamed=True)
        assert NEW_TOPICS in way
    cdc_only = _ways_after_change("binlog f:1", MigrationType.CDC_ONLY, streamed=True)
    assert "choose Manual on the new stack" in cdc_only
    assert "start from a later binlog position instead" not in _CDC_UI.read_text(
        encoding="utf-8"
    )

    _all(lang, _P06, _CH06_ROUTES)
    assert not _stale(lang, _CH06_ROUTES_STALE[lang]), lang


# -- (D) a restart after Stop CDC is gapless only while the CDC topics retain the tail ------

_TOPICS_CONDITION = {
    _P04: {
        "en": "a restart is gapless only while the topics still retain them",
        "ko": "토픽이 그 변경을 보존하는 동안에만 빈틈 없이 다시 시작할 수 있습니다",
        "ja": "変更が漏れずに再開始できるのは、トピックがその変更を保持している間だけです",
    },
    _P06: {
        "en": 'with no gap while the CDC topics still hold the changes that were not applied',
        "ko": "아직 적용하지 않은 변경이 CDC 토픽에 남아 있는 동안에는 빈틈이 없습니다",
        "ja": "まだ適用されていない変更が CDC のトピックに残っていれば、欠落は生じません",
    },
    _P07: {
        "en": "| **Already streaming** | **Nothing changes until the next Start CDC: Stop CDC, "
        "then Start CDC.** |",
        "ko": "| **이미 스트리밍 중** | **다음 Start CDC까지 아무것도 바뀌지 않습니다. Stop CDC를 한 뒤 "
        "Start CDC를 하세요.** |",
        "ja": "| **すでにストリーミング中** | **次の Start CDC まで、何も変わりません。Stop CDC の後に "
        "Start CDC を実行してください。** |",
    },
}
_SINK_CAPACITY = {
    "en": "gapless only while the CDC topics still retain the changes that the sink had not "
    "applied",
    "ko": "싱크가 아직 적용하지 않은 변경이 CDC 토픽에 남아 있는 동안에만 빈틈 없이 다시 시작할 수 "
    "있습니다",
    "ja": "ギャップなしで再開できるのは、Stop の時点で sink が適用していなかった変更が、CDC のトピックに"
    "残っている間だけです",
}
_TOPICS_STALE = {
    "en": (
        "so a restart can still resume gaplessly",
        "which then resumes exactly where it stopped",
        "**Nothing changes until you run Start CDC again.**",
        "and there is no gap in replication",
        "with no gap (if the binlog retention also ran out",
    ),
    "ko": (
        "재시작 시 무손실 재개를 가능케 하는",
        "그 뒤에는 멈춘 곳에서 정확히 재개합니다",
        "**Start CDC를 다시 실행할 때까지 아무것도 바뀌지 않습니다.**",
        "복제에 gap도 생기지 않습니다",
        "`file:position`으로 빈틈 없이 재개합니다",
    ),
    "ja": (
        "再起動後もギャップなく再開できるようにする",
        "その後は停止した位置から正確に再開します",
        "**Start CDC を再実行するまで何も変わりません。**",
        "レプリケーションにギャップも生じません",
        "`file:position` で欠落なく再開します(binlog の保持期間も",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_no_restart_after_stop_cdc_is_called_gapless_without_the_topics_condition(
    lang: str,
) -> None:
    from dsql_migrator.config import TUNABLE_KNOBS
    from dsql_migrator.core import cdc_deployer as deployer
    from dsql_migrator.ui.data_migration import _cdc_ui

    # The code first: the purged-GTID resume and the resume cards state the condition, and the
    # Settings help text of the sink capacity names the Stop and the condition, not an in-place
    # resize "with no gap".
    assert (
        "with no gap while the CDC topics still retain the changes the sink had not applied "
        "when CDC stopped" in deployer._PURGED_GTIDS_GUIDANCE
    )
    assert "gapless only while the topics still retain them" in _cdc_ui._MYSQL_TOPICS_CONDITION
    help_text = {k.field: k for k in TUNABLE_KNOBS}["cdc_sink_mcu_count"].help_text
    assert "offers only Stop CDC, so Stop CDC and Start CDC again" in help_text
    assert "gapless only while the topics still retain them" in help_text
    assert "no gap in replication" not in help_text and "updates in place" not in help_text

    for page, by_lang in _TOPICS_CONDITION.items():
        assert _has(lang, _page(lang, page), by_lang[lang]), (lang, page)
    assert _has(lang, _page(lang, _P07), _SINK_CAPACITY[lang]), lang
    assert not _stale(lang, _TOPICS_STALE[lang]), lang


# -- Validation's recovery card (05): unread, CDC only, never streamed, Full load only -----

# Chapter 5's recovery table (answer-first): the unread state is part of the first row's condition,
# CDC only's type switch is in that row, Full load only has its own row, and the never-streamed
# row is "the same without Stop CDC and the redeploy".
_RUNBOOK_R7 = {
    "unread": {
        "en": "until the Data Migration step has read the CDC state",
        "ko": "Data Migration 단계가 CDC 상태를 읽을 때까지 카드에 모든 단계가 나옵니다",
        "ja": "Data Migration ステップが CDC の状態を読み取るまで、すべての手順が表示されます",
    },
    "cdc-only": {
        "en": "With CDC only, set the migration type to **Full load + CDC**",
        "ko": "CDC only라면 마이그레이션 유형을 **Full load + CDC**로 바꿉니다",
        "ja": "CDC only の場合は、移行タイプを **Full load + CDC** にします",
    },
    "full-load-only": {
        "en": "*Re-run Full Load to backfill the gap*",
        "ko": "*Re-run Full Load to backfill the gap*",
        "ja": "*Re-run Full Load to backfill the gap*",
    },
    "never-streamed": {
        "en": "has never streamed, the card leaves out steps 1 and 2",
        "ko": "스트리밍한 적이 없으면 카드에서 1단계와 2단계가 빠집니다",
        "ja": "一度もストリーミングしていなければ、カードに手順 1 と 2 は表示されません",
    },
}


@pytest.mark.parametrize("lang", LANGS)
def test_validations_recovery_card_is_described_for_every_type_and_an_unread_state(
    lang: str,
) -> None:
    # The code first: an unread state takes the new-topics order (a CDC type only), CDC only
    # adds the type switch, Full load only has its own header and no CDC step, and the
    # never-streamed order has no Stop CDC step.
    section = _function(_SRC / "ui" / "validation.py", "_render_recovery_section")
    assert (
        "new_topics_first = not full_load_only and (cdc_stack_streamed or cdc_state_unread)"
        in section
    )
    assert section.count("*((switch_type,) if cdc_only else ())") == 2
    assert '"Re-run Full Load to backfill the gap"\n                    if full_load_only' in (
        section
    )
    never = section[section.index("        else:\n            render_notice(") :]
    assert "Stop CDC" not in never

    page = _page(lang, _P05)
    for key, by_lang in _RUNBOOK_R7.items():
        assert _has(lang, page, by_lang[lang]), (lang, key)


# -- chapter 13: the type switch and a deleted CDC-only stack's re-copy ---------------------

_CH13 = {
    # G25 round 8 (rule F): the Delete and the redeploy come after the type switch, on the CDC
    # step -- Full load only has none (the pin of that order: test_g25_docs_r8.py).
    "switch": {
        "en": "A stack that has streamed only continues from where it stopped, never from a "
        "newer start point",
        "ko": "그런 스택은 멈춘 위치에서만 이어 가며, 더 새로운 시작 지점에서 시작하지 못합니다",
        "ja": "ストリーミングしたことのあるスタックは、止まった位置からしか再開できません。それより"
        "新しい開始位置には移れません",
    },
    "re-copy": {
        "en": "Run the load before the first Start CDC on this stack. After the stack has "
        "streamed, a new start point needs another delete and deploy.",
        "ko": "이 스택에서 첫 Start CDC를 실행하기 전에 Full Load를 마치세요. 스택이 한 번 스트리밍하면, "
        "새 시작 지점을 쓰기 위해 스택을 다시 삭제하고 배포해야 합니다.",
        "ja": "Full Load は、このスタックで最初の Start CDC を実行する前に行ってください。スタックが"
        "ストリーミングした後で開始位置を変えるには、もう一度削除とデプロイが必要になります。",
    },
    # (2026-10-28) Section 13.10 (Upgrading from 0.1.561) was deleted, and with it the sentence
    # that named the sink plugin versions a stack deployed before them lacks: that is in the
    # CHANGELOG and in chapter 4's note under the sink table (pinned in test_deployment_artifacts).
}
_CH13_STALE = {
    "en": ("changed the sink plugin (v51, v52),", "changed the sink plugin (v51, v52, v53),"),
    "ko": ("싱크 플러그인이 바뀌었으므로(v51, v52),", "싱크 플러그인이 바뀌었으므로(v51, v52, v53),"),
    "ja": ("シンクプラグインが変わったため(v51、v52)、", "シンクプラグインが変わったため(v51、v52、v53)、"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_chapter_13_names_new_topics_for_the_type_switch_and_the_re_copy(lang: str) -> None:
    from dsql_migrator.core.s3_provision import PLUGIN_VERSION
    from dsql_migrator.ui.data_migration._models import coverage_lock_reason

    # The code first: the type lock once CDC started, the CDC-only delete's re-copy, and the
    # shipped plugin version.
    lock = coverage_lock_reason((["app.a"], []), started=True)
    # The lock's reason for new topics. (Where the manual puts the Delete -- after the type
    # switch, on the CDC step, since Full load only has none -- is pinned in r8.)
    assert lock.endswith(
        "a stack that has streamed only continues from where it stopped, never from a newer "
        "start point."
    )
    # The exclusion lock's R2 text (moved from _cdc_monitoring.py, cdcui-5).
    table_set_lock = _joined(_SRC / "ui" / "data_migration" / "_table_set_lock.py")
    assert (
        "before the new stack's first Start CDC: once that stack has streamed, a new Full Load "
        "start point needs another Delete and redeploy." in table_set_lock
    )
    assert PLUGIN_VERSION == "v60"

    _all(lang, _P13, _CH13)
    assert not _stale(lang, _CH13_STALE[lang]), lang


# -- accuracy: Full load only's cut-over re-run, and Start over on a kept CDC stack ---------

_CUTOVER_RERUN = {
    "en": "Choose **Re-run Full Load** with **Drop & reload**. The default, *Append*, only adds "
    "missing rows and applies no update or delete.",
    "ko": "**Re-run Full Load**를 선택하고 **Drop & reload**를 고릅니다. 기본값인 *Append*는 빠진 행만 "
    "추가하고, update와 delete는 반영하지 않습니다.",
    "ja": "**Drop & reload** を選んで **Re-run Full Load** を実行します。既定の *Append* は欠けている行を"
    "追加するだけで、更新と削除は反映しません。",
}
_CUTOVER_STALE = {
    "en": ("it's idempotent, so it only fills the unfinished work, never duplicates",),
    "ko": ("멱등적이라 다시 실행해도 아직 끝나지 않은 부분만 채우고 중복은 만들지 않습니다",),
    "ja": ("冪等なので、まだ終わっていない作業だけを埋め、決して重複を作りません",),
}
_START_OVER = {
    "en": "Choose **Delete CDC infrastructure**, then deploy again. The Full Load step refuses "
    "a new start point until then",
    "ko": "**Delete CDC infrastructure**를 선택한 다음 다시 배포하세요. 그때까지 Full Load 단계가 새 시작 "
    "지점을 거부합니다",
    "ja": "**Delete CDC infrastructure** を選択してから、もう一度デプロイしてください。それまでは、Full "
    "Load ステップが新しい開始位置を拒否します",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_full_load_only_cut_over_and_start_over_name_what_the_code_does(lang: str) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.data_migration._full_load_engine import new_start_point_block
    from dsql_migrator.ui.data_migration._models import MigrationType

    # The code first: a re-run's dialog defaults to Append, which keeps existing rows; and a
    # kept CDC stack that has streamed holds a new Full Load start point, which the Start over
    # dialog's keep-infrastructure choice now says.
    full_load_ui = _joined(_SRC / "ui" / "data_migration" / "_full_load_ui.py")
    assert 'migration_state.set_reload_mode("append")' in full_load_ui
    assert '"append": "Append — keep existing rows, load only the missing ones' in full_load_ui
    streamed = SimpleNamespace(
        migration_type=MigrationType.FULL_LOAD_AND_CDC, cdc_has_committed_offset=True,
        cdc_stack_phase="infra", cdc_stack_phase_status="UPDATE_COMPLETE",
        cdc_stack_phase_checked=True, cdc_connector_names=[], cdc_probe_error=None,
    )
    assert new_start_point_block(streamed, SourceType.MYSQL) is not None
    start_over = _joined(_SRC / "ui" / "start_over.py")
    assert "A fresh Full load + CDC run needs new CDC topics: choose Delete instead." in (
        start_over
    )

    assert _has(lang, _page(lang, _P10), _CUTOVER_RERUN[lang]), lang
    assert _has(lang, _page(lang, _P11), _START_OVER[lang]), lang
    assert not _stale(lang, _CUTOVER_STALE[lang]), lang
