# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""G25 round 8 (docs, the last round): the manual, in English, Korean and Japanese alike, states
what round 8 shipped, and what it said before is pinned as stale so it cannot come back.

* A first MySQL Start that CloudFormation rolled back. The rollback restores the stack's
  parameters, so the stack records only THAT it rolled back a Start, and the app keeps the start
  point that Start offered in memory. While the app holds it, Start CDC refuses a later point
  and lets a retry from the same one through; after an app restart every start point is refused
  on that stack, the same one included. Chapter 3 said a later point was refused "only until the
  app restarts", and the chapter 6 lead (finding [14]) claimed a refusal the code did not make
  after a restart. The code now makes it, so the lead states exactly that, and chapter 4 too.
* Rule E: any route that re-runs a Full Load for a new copy (before CDC from a new start point,
  or a fresh copy before cut over) names Drop & reload, because the dialog's default Append keeps
  the rows already on the target. Filling only unfinished work is Retry unfinished tables. No
  page calls an Append re-run idempotent.
* Rule F: Full load only has no CDC step, so a route from it switches the type first and deletes
  and deploys on the CDC step (chapters 4, 6, 10 and 13).
* PostgreSQL: a Start after a Full load only run continues from the stack's slot only if its
  source connector streamed. Otherwise Debezium snapshots every selected table first, so the
  manual no longer promises "no re-snapshot".
* Validation's recovery card, as round 8 renders it. A CDC type whose stack never streamed
  re-runs with Drop & reload (the card shown after the streamed order's redeploy too). The
  extra-row card of a CDC only session with no Full Load record names a new Full Load start
  point.
* The CDC-live Retry / Reload confirm dialog states the CDC-topics condition (rule D).

Each check reads the CODE first (its own constants and the real derivations, the real screens
where a notice is rendered) and only then the manual text, with the hard wrap undone (in ja,
with no whitespace at all).

G26 changed what three of these said, so their pins moved to test_g26_docs.py: after an app
restart the app reads a rolled-back first Start's start point back from the stack's
CloudFormation events, so every start point is refused only when they do not give it (chapters
3, 4 and 6); with CDC only, the refusal names the Drop & reload condition of its new-stack route
itself (chapter 3); and the chapter 6 lead's reloaded tables converge only where the stack's
source connector streamed (in the snapshot case a row deleted on the source in between stays on
the target).
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.test_g12_table_set_after_load import _c, _job, _loaded
from tests.test_g12_table_set_after_load import _screen as _flo_screen
from tests.test_g25_docs import _F43, LANGS, ROOT, _has, _page
from tests.test_g25_docs_r4 import _stale
from tests.test_g25_docs_r7 import _joined
from tests.test_g25_fl_r6 import NEVER_STARTED, ROLLED_BACK, STOPPED, _probe, _state
from tests.test_ui_validation import _CopyUi, _drift_na, _release_summary

_P00 = "00-before-you-begin.md"
_P01 = "01-setup.md"
_P03 = "03-full-load.md"
_P04 = "04-cdc-and-dsql-constraints.md"
_P05 = "05-validation.md"
_P06 = "06-limitations.md"
_P10 = "10-cut-over.md"
_P11 = "11-customer-faq.md"
_P13 = "13-excluding-tables-and-columns.md"
_SRC = ROOT / "src" / "dsql_migrator"
_NOTICE_HEADER = "Full Load complete — want continuous replication (CDC) next?"


def _seed(file: str, pos: int) -> SimpleNamespace:
    return SimpleNamespace(binlog_file=file, binlog_position=pos)


def _check(lang: str, pins: dict) -> None:
    """Every ``{page: {key: {lang: phrase}}}`` pin is on its page."""
    for page, by_key in pins.items():
        text = _page(lang, page)
        for key, by_lang in by_key.items():
            assert _has(lang, text, by_lang[lang]), (lang, page, key)


def _in_order(text: str, *words: str) -> bool:
    positions = [text.index(word) for word in words]
    return positions == sorted(positions)


def _wm_job(file: str, pos: int):
    """A finished Full Load whose watermark is ``file:pos``."""
    job = _job("DONE", [_c("app.a"), _c("app.b")], counts={"app.a": 1, "app.b": 1})
    job.watermark = job.watermark.model_copy(
        update={"binlog_file": file, "binlog_position": pos}
    )
    return job


def _stopped_at(file: str, pos: int):
    """A stopped stack whose last Start offered ``file:pos``."""
    params, status = STOPPED
    return ({**params, "WatermarkBinlogFile": file, "WatermarkBinlogPos": str(pos)}, status)


def _notice(monkeypatch, *, job, stack, pg=False) -> str:
    """The Full load only completion notice's body, from the REAL screen over the REAL
    stack-phase probe."""
    screen = _flo_screen(monkeypatch, job=job, selected=["app.a", "app.b"], pg=pg)
    _probe(monkeypatch, screen.state, stack)
    screen.content(lambda: None)
    texts = screen.ui.texts
    return texts[texts.index(_NOTICE_HEADER) + 1]


def _recovery(**kwargs) -> _CopyUi:
    """Validation's REAL recovery section for an unexplained gap (``extra``: target rows the
    source does not have)."""
    from dsql_migrator.ui.validation import _render_recovery_section

    extra = kwargs.pop("extra", 0)
    ui = _CopyUi()
    _render_recovery_section(
        ui, _release_summary(is_match=False, mismatched=1, extra=extra), _drift_na(), **kwargs
    )
    return ui


def _steps(ui: _CopyUi) -> str:
    texts = ui.texts[ui.texts.index("Steps to recover") + 1 :]
    return " ".join(texts[1::2])


# -- the rolled-back first Start, after an app restart (finding [14]) ------------------------

# G26 moved the "judged" pins of chapters 3, 4 and 6 to test_g26_docs.py: after an app restart
# the app reads the start point a rolled-back first Start offered back from the stack's
# CloudFormation events, so every start point is refused there only when they do not give it.
_ROLLED_BACK = {
    _P06: {
        # The claim finding [14] doubted, true as written now.
        "no-detour": {
            "en": 'Start CDC refuses a newer start point, whatever the migration type',
            "ko": "마이그레이션 유형과 상관없이 Start CDC가 더 새로운 시작 지점을 거부합니다",
            "ja": "移行タイプにかかわらず、Start CDC がより新しい開始位置を拒否します",
        },
    },
}
# Round 7's "until the app restarts" refusal, and the caveat finding [14] proposed for chapters
# 4 and 6, both false since round 8: a later point is refused after a restart too (since G26
# judged from the stack's events, and every start point when they do not give it).
_ROLLED_BACK_STALE = {
    "en": (
        "a start point later than the one that Start offered is refused only until the app "
        "restarts",
        "only until the app restarts",
    ),
    "ko": ("앱을 재시작하기 전까지만 거부합니다", "재시작하기 전까지만"),
    "ja": ("アプリが再起動するまでだけ拒否します", "再起動するまでだけ"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_a_rolled_back_first_start_is_refused_from_the_stack_record_after_a_restart(
    monkeypatch, lang: str
) -> None:
    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui.cdc_start_point_gate import OFFER_UNKNOWN_HEADER, new_topics_route
    from dsql_migrator.ui.data_migration._cdc_status import newer_start_point
    from dsql_migrator.ui.data_migration._cdc_ui import newer_start_point_refusal
    from dsql_migrator.ui.data_migration._models import MigrationType

    offered = ("mysql-bin.000002", 500)
    earlier, same, later = (
        _seed("mysql-bin.000002", 4), _seed(*offered), _seed("mysql-bin.000003", 4)
    )

    def judge(seed, offered_seed, source_type=SourceType.MYSQL):
        return newer_start_point(
            seed, has_committed_offset=False, connectors_exist=False, rolled_back=True,
            deployed_watermark=None, offered_seed=offered_seed, source_type=source_type,
        )

    # The code first. While the app holds the offer: a later point is refused, a retry from
    # the same one is not.
    assert judge(later, offered) is not None and judge(later, offered).rolled_back
    assert judge(same, offered) is None
    # With no record of the offer (G26: after an app restart, only when the stack's events do
    # not give it): every start point is refused, the same one included; a Start that offers
    # none is not judged, nor is PostgreSQL.
    for seed in (earlier, same, later):
        refused = judge(seed, None)
        assert refused is not None and refused.rolled_back and refused.last is None, seed
    assert judge(None, None) is None
    assert judge(later, None, SourceType.POSTGRES) is None
    # The real stack-phase probe over a rolled-back stack, with the offer gone (as after an app
    # restart whose stack events do not give it): the refusal the cards, the click and the job
    # show, with the route by type.
    for mtype in (MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY):
        state = _state(monkeypatch, ROLLED_BACK, mtype=mtype)
        assert state.cdc_offered_seed is None
        notice, line = newer_start_point_refusal(state, same, SourceType.MYSQL)
        # DELIBERATE G26 UPDATE: this header does not call that same point newer (G26 CDC-2:
        # the offer is unknown here because this probe's deployer reads no stack events).
        assert notice[2] == OFFER_UNKNOWN_HEADER
        assert notice[3].startswith(
            "CloudFormation rolled back this stack's last Start, and the start offset that "
            "Start offered is no longer known"
        )
        assert new_topics_route(mtype) in notice[3]
        assert len("Start CDC blocked: " + line) <= 300

    _check(lang, _ROLLED_BACK)
    assert not _stale(lang, _ROLLED_BACK_STALE[lang]), lang


# -- rule F: Full load only has no CDC step ---------------------------------------------------

_TYPE_SWITCH_FIRST = {
    _P04: {
        "route": {
            "en": "On one that has streamed, Start CDC refuses that newer start point: set the "
            "migration type to CDC only, then on its CDC step Delete CDC infrastructure and "
            "deploy it again before Start CDC (Full load only has no CDC step;",
            "ko": "스트리밍한 적 있는 스택에서는 Start CDC가 그 더 새 시작 지점을 거부하므로, 마이그레이션 "
            "유형을 CDC only로 바꾼 뒤 그 CDC 단계에서 Delete CDC infrastructure 후 다시 배포하고 Start "
            "CDC 하세요(Full load only에는 CDC 단계가 없습니다.",
            "ja": "ストリーミングしたことのあるスタックでは Start CDC がそのより新しい開始位置を拒否する"
            "ため、マイグレーションの種類を CDC only に切り替えてから、その CDC ステップで Delete CDC "
            "infrastructure して再デプロイし、Start CDC してください (Full load only には CDC ステップが"
            "ありません。",
        },
    },
    _P06: {
        "detour": {
            "en": 'Switch to a CDC type before you delete the stack',
            "ko": "스택을 삭제하려면 먼저 CDC 유형으로 바꾸세요",
            "ja": "スタックを削除する前に、CDC を含む移行タイプに切り替えてください",
        },
    },
    _P13: {
        "lock": {
            "en": "2. Switch the migration type. 3. If a CDC stack that has streamed still "
            "exists, choose **Delete CDC infrastructure** on the CDC step and deploy it again.",
            "ko": "2. 마이그레이션 유형을 바꿉니다. 3. 스트리밍한 적이 있는 CDC 스택이 남아 있으면 CDC "
            "단계에서 **Delete CDC infrastructure**를 선택한 뒤 다시 배포합니다.",
            "ja": "2. 移行タイプを切り替えます。 3. すでにストリーミングした CDC スタックが残っている"
            "場合は、CDC ステップで **Delete CDC infrastructure** を選択し、もう一度デプロイします。",
        },
        # (2026-10-28) The omit-only conversion recipe (13.10, step 1: delete the CDC
        # infrastructure first; Full load only has no CDC step) went with section 13.10.
    },
}
_TYPE_SWITCH_FIRST[_P00] = {"route": {  # chapter 0 gives the cost and links to 4.3 for the steps
    "en": "If the CDC stack has already streamed, you must delete it and deploy it again.",
    "ko": "CDC 스택이 이미 스트리밍한 적이 있다면 스택을 삭제하고 다시 배포해야 합니다.",
    "ja": "CDC スタックがすでにストリーミングしたことがある場合は、スタックを削除して、もう一度"
    "デプロイする必要があります。",
}}
# §4.3 (answer-first) keeps the route itself -- the switch to CDC only, then the CDC step's
# Delete and deploy, then Start CDC -- in the note on a later CDC start after Full load only.
_TYPE_SWITCH_FIRST[_P04] = {"route": _F43["full-load-only-switch"]}
# The round-7 wording: a Delete CDC infrastructure the reader cannot reach from Full load only.
_DELETE_FIRST_STALE = {
    "en": (
        "Start CDC refuses that newer start point: Delete CDC infrastructure and deploy it "
        "again first",
        "before that re-run, if this migration's CDC stack still exists, Delete CDC "
        "infrastructure and deploy it again",
    ),
    "ko": (
        "그 더 새 시작 지점을 거부하므로, 먼저 Delete CDC infrastructure 후 다시 배포하세요",
        "그 재실행 전에, 이 마이그레이션의 CDC 스택이 아직 있으면 Delete CDC infrastructure 후 다시 "
        "배포하세요",
    ),
    "ja": (
        "そのより新しい開始位置を拒否するため、先に Delete CDC infrastructure して再デプロイしてください",
        "その再実行の前に、この移行の CDC スタックがまだあれば Delete CDC infrastructure して再デプロイ"
        "してください",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_full_load_only_has_no_cdc_step_so_the_type_switch_comes_first(
    monkeypatch, lang: str
) -> None:
    from dsql_migrator.ui.data_migration._models import MigrationType, substeps_for_type

    # The code first: Full load only has no CDC sub-step (no Delete CDC infrastructure on the
    # screen), so its own completion notice on a MySQL stack that has streamed switches the type
    # before it names the CDC step's Delete and deploy.
    assert "cdc" not in substeps_for_type(MigrationType.FULL_LOAD_ONLY)
    assert "cdc" in substeps_for_type(MigrationType.CDC_ONLY)
    body = _notice(
        monkeypatch, job=_wm_job("mysql-bin.000009", 4), stack=_stopped_at("mysql-bin.000003", 100)
    )
    assert _in_order(
        body, 'set the migration type to "CDC only"',
        "on its CDC step Delete CDC infrastructure and deploy it again", "then Start CDC",
    )

    _check(lang, _TYPE_SWITCH_FIRST)
    assert not _stale(lang, _DELETE_FIRST_STALE[lang]), lang


# -- rule E: a new copy is a Drop & reload ---------------------------------------------------

_DROP_AND_RELOAD = {
    _P01: {
        "lost-slot": {
            "en": "connectors were started before, choose **Delete CDC infrastructure**, and then "
            "deploy it again. 2. Re-run Full Load with **Drop & reload**.",
            "ko": "커넥터를 전에 시작한 적이 있다면 **Delete CDC infrastructure**를 선택한 뒤 다시 배포합니다. "
            "2. **Drop & reload**로 Full Load를 다시 실행합니다.",
            "ja": "コネクタを以前に開始したことがある場合は、**Delete CDC infrastructure** を選択し、CDC "
            "インフラをデプロイし直します。 2. **Drop & reload** で Full Load を再実行します。",
        },
    },
    _P03: {
        "coverage-lock": {
            "en": "choose **Re-run Full Load** with **Drop & reload**. - **Full load + CDC:**",
            "ko": "**Drop & reload**로 **Re-run Full Load**를 실행하세요. - **Full load + CDC:**",
            "ja": "**Re-run Full Load** を **Drop & reload** で実行します。 - **Full load + CDC:**",
        },
        "rerun-all": {
            "en": "choose **Re-run all tables** with **Drop & reload**. Do not use **Append** for "
            "these re-runs. It keeps the old rows as they are",
            "ko": "**Drop & reload**로 **Re-run all tables**를 실행하세요. 이런 재실행에는 "
            "**Append**를 쓰지 마세요. 이전 행을 그대로 두므로",
            "ja": "**Re-run all tables** を **Drop & reload** で実行します。このような再実行では、**Append** を"
            "使わないでください。古い行がそのまま残るため",
        },
        # G26 moved the "cdc-only-route" pin to test_g26_docs.py: the refusal itself now names
        # that route's Drop & reload condition, with the type switch CDC only needs.
    },
    _P04: {
        # §4.3 (answer-first): the Full load only note, and the binlog bullet of "Before you start
        # CDC" (what an append would keep is in the "Did the Full Load append?" bullet).
        "after-full-load-only": _F43["after-full-load-only"],
        "binlog-purged": _F43["binlog-purged"],
    },
    _P10: {
        # The principles section is gone: the Full load only runbook says it (step 2).
        "runbook": {
            "en": "Choose **Re-run Full Load** with **Drop & reload**. The default, *Append*, only "
            "adds missing rows",
            "ko": "**Re-run Full Load**를 선택하고 **Drop & reload**를 고릅니다. 기본값인 *Append*는 "
            "빠진 행만 추가하고",
            "ja": "**Drop & reload** を選んで **Re-run Full Load** を実行します。既定の *Append* は"
            "欠けている行を追加するだけで",
        },
    },
    _P11: {
        "start-over": {
            "en": "choose **Drop & reload** in the Start Full Load dialog. The default, *Append*, "
            "keeps those rows as they are.",
            "ko": "Start Full Load 대화 상자에서 **Drop & reload**를 선택하세요. 기본값인 *Append*는 그 "
            "행을 그대로 둡니다.",
            "ja": "Start Full Load のダイアログで **Drop & reload** を選択してください。既定の "
            "*Append* では、それらの行がそのまま残ります。",
        },
    },
    _P13: {
        "coverage-lock": {
            "en": "Do not use *Append*: it misses the updates and deletes",
            "ko": "*Append*는 쓰지 마세요. 이전 적재 이후 소스에서 일어난 update와 delete가 빠집니다.",
            "ja": "*Append* は使わないでください。前回のロードの後にソースで行われた更新と削除が反映"
            "されません。",
        },
        "no-definition": {
            "en": "changed or has no record, choose **Re-run all tables** with "
            "**Drop & reload**, or untick the table.",
            "ko": "정의가 바뀌었거나 기록이 없으면 **Drop & reload**로 **Re-run all tables**를 "
            "실행하거나, 테이블의 체크를 해제하세요.",
            "ja": "定義が変わった場合や記録がない場合は、**Drop & reload** を選んで **Re-run all "
            "tables** を実行するか、テーブルのチェックを外してください。",
        },
        "after-delete": {
            "en": "the publication is gone. Choose **Re-run all tables** with **Drop & reload**",
            "ko": "publication이 없습니다. 이때는 **Drop & reload**로 **Re-run all tables**를 실행하세요.",
            "ja": "publication は残っていません。代わりに、**Drop & reload** を選んで **Re-run all "
            "tables** を実行してください。",
        },
        "current-set": {
            "en": "whole set instead**, choose **Re-run Full Load** with **Drop & reload**. CDC "
            "starts from the new watermark.",
            "ko": "**전체 테이블을 다시 적재하려면** 대신 **Drop & reload**로 **Re-run Full Load**를 "
            "실행하세요. CDC는 새 워터마크에서 시작합니다.",
            "ja": "**すべてのテーブルを再ロードする場合は**、**Drop & reload** を選んで **Re-run Full "
            "Load** を実行します。CDC は新しいウォーターマークから始まります。",
        },
    },
}
_DROP_AND_RELOAD[_P00] = {"after-full-load-only": {
    # Chapter 0 links to 4.3, which says it (its own pin above).
    "en": "04-cdc-and-dsql-constraints.md#start-cdc-after-a-full-load-only-run",
    "ko": "04-cdc-and-dsql-constraints.md#full-load-only-실행-후에-cdc-시작하기",
    "ja": "04-cdc-and-dsql-constraints.md#full-load-only-の後に-cdc-を開始する",
}}
# The wording rule E retires: an Append re-run called idempotent, and new-copy routes with no
# Drop & reload.
_APPEND_STALE = {
    "en": (
        "makes any re-run idempotent",
        "Re-running Full Load or replaying CDC never creates duplicates",
        "you'd re-run Full Load to capture a fresh watermark",
        "or run the Full Load again (under its own CDC stack name",
        "is loaded by Re-run all tables instead.",
        "needs Re-run all tables instead",
        "use **Re-run all tables**, or untick it",
    ),
    "ko": (
        "몇 번을 다시 실행해도 중복이 생기지 않음",
        "Full Load 재실행이나 CDC 재적용은 중복을 만들지 않으며",
        "새 워터마크를 얻기 위해 Full Load를 다시 실행해야 합니다",
        "모든 테이블을 다시 스냅샷하거나 Full Load를 다시 실행하세요",
        "대신 Re-run all tables가 로드합니다.",
        "대신 Re-run all tables가 필요합니다",
        "**Re-run all tables**를 사용하거나 체크를 해제하세요",
    ),
    "ja": (
        "どの再実行も冪等になります",
        "Full Load の再実行や CDC の再適用が重複を作ることはなく",
        "新しいウォーターマークを取得するために Full Load を再実行することになります",
        "すべてのテーブルを再スナップショットするか、Full Load を再実行してください",
        "代わりに Re-run all tables がロードします。Full load only は変わりません",
        "代わりに Re-run all tables が必要です",
        "**Re-run all tables** を使うか、チェックを外してください",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_every_route_to_a_new_copy_names_drop_and_reload(monkeypatch, lang: str) -> None:
    from dsql_migrator.core import cdc_pg_slot as pg
    from dsql_migrator.ui.cdc_start_point_gate import new_topics_route
    from dsql_migrator.ui.data_migration._models import MigrationType

    # The code first: every Full Load dialog opens on Append, which keeps the rows already on
    # the target, so a re-run for a new copy must choose Drop & reload -- as the routes the code
    # names do (PostgreSQL's and the new-topics one), and the Full load only notice whose CDC
    # only Start seeds this run's watermark.
    full_load_ui = _joined(_SRC / "ui" / "data_migration" / "_full_load_ui.py")
    assert 'migration_state.set_reload_mode("append")' in full_load_ui
    assert '"append": "Append — keep existing rows, load only the missing ones' in full_load_ui
    assert pg._RERUN_FULL_LOAD == "Re-run Full Load on the Full Load step choosing 'Drop & reload'"
    assert "choosing 'Drop & reload'" in new_topics_route(MigrationType.FULL_LOAD_AND_CDC)
    body = _notice(monkeypatch, job=_wm_job("mysql-bin.000009", 4), stack=NEVER_STARTED)
    assert (
        "If this run appended to rows an earlier load left on the target, first Re-run Full "
        "Load choosing 'Drop & reload'" in body
    )

    _check(lang, _DROP_AND_RELOAD)
    assert not _stale(lang, _APPEND_STALE[lang]), lang


# -- PostgreSQL: a stack started before continues from its slot only if it streamed ----------

_PG_SLOT = {
    _P03: {
        "en": "If the stack's source connector never streamed, it first copies every "
        "selected table again",
        "ko": "스택의 소스 커넥터가 한 번도 스트리밍하지 않았다면 선택한 모든 테이블을 먼저 다시 "
        "복사합니다",
        "ja": "スタックのソースコネクタが一度もストリーミングしていない場合は、選択したすべてのテーブルを"
        "先にコピーし直します",
    },
    # Chapter 0 keeps this sentence as written (en: only the new-stack case). §4.3 (answer-first) says the PostgreSQL half of a
    # later CDC start in its Full load only note (the source connector creates its own slot and
    # re-snapshots) and the bound in its restart row, without the "continues from that stack's
    # own slot" nuance.
    _P00: {
        "en": "on a new CDC stack, CDC first copies every selected table again",
        "ko": "새 CDC 스택에서는 CDC가 선택한 모든 테이블을 처음부터 다시 복사합니다",
        "ja": "新しい CDC スタックでは、CDC が最初に、選択したすべてのテーブルをもう一度コピーします",
    },
    # G26 moved the chapter 6 pin to test_g26_docs.py: the reloaded tables converge only where
    # the stack's source connector streamed, not in the snapshot case.
}
# The promise round 8 withdrew: a Start after a Full load only run records no slot, so it sends
# snapshot.mode=initial, which snapshots first when the source connector never streamed.
_PG_SLOT_STALE = {
    "en": (
        "own slot, with no re-snapshot",
        "so CDC continues from where it stopped, as in any restart after Stop CDC (above).",
        "so CDC continues from where it stopped (gapless only while",
    ),
    "ko": (
        "재스냅샷 없이 이어 갑니다",
        "CDC는 Stop CDC 후의 모든 재시작처럼(위) 멈춘 곳에서 이어 갑니다.",
        "CDC는 멈춘 곳에서 이어 가고(싱크가 적용하지 않은",
    ),
    "ja": (
        "再スナップショットなしで続けます",
        "CDC は Stop CDC 後のあらゆる再起動と同じく (上記) 停止したところから続きます。",
        "CDC は停止した位置から続き (sink が適用していなかった",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_postgresql_continues_from_its_slot_only_if_its_source_connector_streamed(
    monkeypatch, lang: str
) -> None:
    from dsql_migrator.core.cdc_postgres import pg_snapshot_mode
    from dsql_migrator.ui.data_migration import _cdc_ui as cu

    # The code first: a Full load only run records no slot, so its watermark's Start sends
    # snapshot.mode=initial, which continues from the slot only from a stored position (the
    # source connector streamed) and otherwise snapshots first -- the card and the step's own
    # notice say so.
    job = _loaded()
    assert pg_snapshot_mode(job.watermark) == "initial"
    card = cu._pg_resume_continues("s", snapshot_never=False)
    assert "If its source connector streamed, it picks up where streaming stopped." in card
    assert "Debezium snapshots every selected table first" in card
    body = _notice(monkeypatch, job=job, stack=STOPPED, pg=True)
    assert (
        "continues from that stack's replication slot if its source connector streamed "
        "(otherwise Debezium snapshots every selected table first)" in body
    )
    assert "no re-snapshot" not in body

    for page, by_lang in _PG_SLOT.items():
        assert _has(lang, _page(lang, page), by_lang[lang]), (lang, page)
    assert not _stale(lang, _PG_SLOT_STALE[lang]), lang


# -- Validation's recovery card (05) ---------------------------------------------------------

_CARD = {
    # Chapter 5 (answer-first) gives the card as a table: one row for a stack that never streamed,
    # one for the extra rows (with its CDC only variant), and a pointer to the first row's steps
    # for CDC only without a Full Load record.
    _P05: {
        "never-streamed": {
            "en": "An append would keep rows that are older than the new start point",
            "ko": "Append를 쓰면 새 시작 지점보다 오래된 행이 남습니다",
            "ja": "Append を選ぶと、新しい開始位置より古い行が残ってしまいます",
        },
        "extra-rows": {
            "en": "Appending cannot remove a row, so [reload that table](#reload-one-table)",
            "ko": "Append로는 행을 없앨 수 없으므로 [그 테이블을 다시 적재](#테이블-하나-다시-적재하기)",
            "ja": "Append では行を消せません。[そのテーブルをロードし直してください]"
            "(#テーブルを-1-つロードし直す)",
        },
        "extra-rows-header": {
            "en": "*The target holds rows the source does not — a delete never landed*",
            "ko": "*The target holds rows the source does not — a delete never landed*",
            "ja": "*The target holds rows the source does not — a delete never landed*",
        },
        "extra-rows-no-record": {
            "en": "With CDC only and no Full Load record in this session, there is no table to "
            "reload",
            "ko": "CDC only이고 이 세션에 Full Load 기록이 없으면 다시 적재할 테이블이 없습니다",
            "ja": "CDC only で、このセッションに Full Load の記録がない場合は、ロードし直せるテーブルが"
            "ありません",
        },
    },
}
# The never-streamed order before round 8: a re-run with the dialog's default (Append), then CDC
# from the new snapshot's start point -- rows the source changed before it stay stale.
_CARD_STALE = {
    "en": ("Start/Re-run on the Full Load sub-step, then Start CDC from the new snapshot's start "
           "point",),
    "ko": ("Full Load 하위 단계에서 Start/Re-run, 그다음 새 스냅샷의 시작 지점에서 Start CDC",),
    "ja": ("Full Load のサブステップで Start/Re-run、次に新しいスナップショットの開始位置から Start CDC",),
}


@pytest.mark.parametrize("lang", LANGS)
def test_validations_recovery_card_is_described_as_round_8_renders_it(lang: str) -> None:
    from dsql_migrator.ui.data_migration._models import MigrationType

    flc, cdc_only = MigrationType.FULL_LOAD_AND_CDC, MigrationType.CDC_ONLY
    # The code first. A CDC type whose stack never streamed: the re-run is a Drop & reload and
    # CDC starts from its start point, with no Stop CDC and no redeploy.
    for mtype in (flc, cdc_only):
        steps = _steps(_recovery(migration_type=mtype))
        assert "choose 'Drop & reload'" in steps, mtype
        assert "Start CDC: it starts from the new Full Load's start point" in steps, mtype
        assert "Stop CDC" not in steps and "Delete CDC infrastructure" not in steps, mtype
        assert "Start/Re-run to backfill" not in steps, mtype
    # Extra rows: a session with a Full Load record reloads the one table (original start
    # point); CDC only with none takes a new Full Load start point, behind new topics on a stack
    # that has streamed.
    kept = _recovery(migration_type=cdc_only, cdc_stack_streamed=True, extra=1).body()
    assert "The target holds rows the source does not — a delete never landed" in kept
    assert "'Reload specific tables…', with CDC stopped" in kept
    assert "keeps the original start point" in kept
    none = _recovery(
        migration_type=cdc_only, cdc_stack_streamed=True, full_load_record=False, extra=1
    ).body()
    assert "Reload specific tables" not in none
    assert _in_order(
        none, "Stop CDC if it is running", "Delete CDC infrastructure and deploy it again",
        "switch the migration type to Full load + CDC", "run its Full Load choosing Drop & "
        "reload", "and Start CDC.",
    )
    never = _recovery(migration_type=cdc_only, full_load_record=False, extra=1).body()
    assert "Delete CDC infrastructure" not in never
    assert "run its Full Load choosing Drop & reload" in never

    _check(lang, _CARD)
    assert not _stale(lang, _CARD_STALE[lang]), lang


# -- rule D: the CDC-live Retry / Reload confirm dialog --------------------------------------

# G129: those actions are disabled while CDC is live (a dialog already open cannot be
# confirmed), and they name the same route.
_CDC_LIVE = {
    _P03: {
        # Chapter 3 (2026-10-25) shows the live row as one cell of the CDC-state table, so the
        # pin is the way on. (2026-10-28) That an already-open confirm dialog cannot be
        # confirmed is dialog behavior a tool user does not need; the code assertions pin it.
        "keeps-start-point": {
            "en": "After Stop CDC, start CDC again before the CDC topics' retention period ends",
            "ko": "Stop CDC 후에는 CDC 토픽의 보존 기간이 끝나기 전에 CDC를 다시 시작하세요",
            "ja": "Stop CDC の後は、CDC トピックの保持期間が終わる前に CDC をもう一度開始してください",
        },
    },
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_cdc_live_retry_and_reload_dialog_states_the_topics_condition(lang: str) -> None:
    from dsql_migrator.ui.data_migration import _full_load_ui as fl

    # The code first: the dialog's way on for an action that keeps the original start point.
    assert fl._CDC_LIVE_KEEPS_START_POINT.startswith(
        "Stop CDC first (CDC step → Stop CDC), run this, then Start CDC again: this run keeps "
        "the original start point, so CDC continues from where it stopped"
    )
    assert fl._CDC_LIVE_KEEPS_START_POINT.endswith(
        "gapless only while the CDC topics still retain what the sink had not applied (their "
        "retention period on MSK)."
    )

    _check(lang, _CDC_LIVE)
