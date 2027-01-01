"""G25 (docs): the manual, the sink README, the 0.1.567 changelog entry and the plugin history
say what the final G25 code does, in English, Korean and Japanese alike.

A max-effort review found user-facing copy that the code contradicts: a unique-index hold that
"shows as lag on that partition" (the tool has no per-partition lag, and a held change showed no
lag at all before G25), a 5-minute bound stated per partition (it is per held change), a skip
of a replaced change stated for every table (re-keyed tables never skip), "FULL always works"
for REPLICA IDENTITY (PostgreSQL 18 refuses it on a table with a generated column), a
"Reloaded and verified" header (nothing checks a reload), and 0.1.567 release notes that
overstate the GTID record (a legacy stack's first Start is judged the old way) and understate
the downgrade risk (a stack only deployed on 0.1.567 fails an older version's Start too).

The review of that fix then found two more: the deployment guides' teardown left out the plugin
bucket that no stack owns (and that G25's content-addressed keys make grow), and §3.1 placed the
publish_via_partition_root repair at the Full Load alone although Start CDC and the guard for a
table added after the Full Load write it too. A second review found that the manual restarted a
hold's 5 minutes after "the sink's" last transient failure, so that an outage "never" used them
up, although the restart is per sink task.

Round 3: the sink's redesigns of the skip of a replaced change (a skipped change "held after
all", then one "tried before each try" of a later hold) were reverted to G23's skip, so the
manual, the README and the v53 history described holds the plugin does not have and cited test
classes that do not exist. They now describe the skip that ships and its documented limit: a
change of another row that needs a value a skipped change would have freed waits for that
change's replacement, and is dead-lettered after its 5 minutes when the replacement is queued
behind it (or waits for it in turn). The same round's PostgreSQL and UI changes are described
where the manual covers them: an inheritance parent read FROM ONLY, the slot-position block's
way out by stack, a PostgreSQL Start after a stop mid-snapshot, a PostgreSQL 18 re-keyed
table's fix, and a refused Start recorded whole in the activity log.

Round 3, repair round 2: chapter 6 still said a Start CDC that snapshots "lets Debezium publish
the child tables" of an inheritance parent, which Start CDC (and, before it, the prerequisite
check) now refuses outright; the inheritance children's REPLICA IDENTITY is no longer graded at
all; the CDC monitor's PostgreSQL 18 fix depends on the migration type; a skip is not remembered,
so Connect's redelivery of its put runs the skipped change again; a held change's failed tries
back off and are logged; and the CDC-only dead-letter card withholds a key value that is not an
integer or a UUID. The code is read first wherever a check can, through its own constants.

Round 3, repair round 2 (continued, after the final PostgreSQL and UI repairs): chapter 4 said a
skipped change is "neither held nor dead-lettered", though a change its one-poll look-ahead
finds replaced is held until then, and the README said the same of every skipped change; §5.5's
CDC-only way forward still said the card "lists each record's primary key" with no word of the
key values it withholds; the re-keyed notice's PostgreSQL 18 fix is kept from the last
successful read, and after an app restart, until the source is read again, the notice names
FULL with that fix beside it; and the inheritance prerequisite row is not what refuses a
CDC-only Deploy (the Deploy dialog's own publication/slot gate does, as Start CDC does).

Round 4 (the closing round) changed what two of these said, so their pins moved to
test_g25_docs_r4.py: the slot-position check is stateless and judges only a stack's first Start
(no window is kept or saved for it), and the inheritance WARN is listed in every migration type,
Full load only included.

A line break is a space in en/ko and nothing in ja, so each check reads the text with the hard
wrap undone (and, in ja, with no whitespace at all).
"""

from __future__ import annotations

import json
import pathlib
import re

import pytest
import yaml

from tests._deploy_docs import deploy_docs

ROOT = pathlib.Path(__file__).resolve().parents[1]
MANUAL = ROOT / "docs" / "manual"
DEPLOY = ROOT / "deploy"
LANGS = ("en", "ko", "ja")


def _flat(lang: str, text: str) -> str:
    text = re.sub(r"(?m)^[ \t]*>[ \t]?", "", text)  # a blockquote's continuation lines
    return re.sub(r"\s+", "", text) if lang == "ja" else re.sub(r"\s+", " ", text)


def _page(lang: str, page: str) -> str:
    return _flat(lang, (MANUAL / lang / page).read_text(encoding="utf-8"))


def _has(lang: str, text: str, phrase: str) -> bool:
    return _flat(lang, phrase).strip() in text


def _all_pages(lang: str) -> dict:
    return {
        md.name: _flat(lang, md.read_text(encoding="utf-8"))
        for md in sorted((MANUAL / lang).glob("*.md"))
    }


def _unique_row(lang: str) -> str:
    """Chapter 4's sink-table row for the unique-index hold (23505); a section of its own in
    each language."""
    text = (MANUAL / lang / "04-cdc-and-dsql-constraints.md").read_text(encoding="utf-8")
    heads = {"en": "Unique indexes besides the primary key", "ja": "主キー以外の一意インデックス",
             "ko": "기본 키 외의 고유 인덱스"}
    section = text.split(f"\n### {heads[lang]}\n", 1)[1]
    return _flat(lang, section.split("\n### ", 1)[0])


def _function(path: pathlib.Path, name: str) -> str:
    """The source of the function or method ``name``, nested functions included."""
    source = path.read_text(encoding="utf-8")
    head = re.search(rf"(?m)^([ \t]*)def {re.escape(name)}\(", source)
    indent, body = head.group(1), source[head.end() :]
    sibling = rf"{indent}(?:@|def |async def |class )" + (r"|\S" if indent else "")
    stop = re.search(rf"(?m)^(?:{sibling})", body)
    return body[: stop.start()] if stop else body


_SINK_TASK = ROOT / "connectors/dsql-sink/src/main/java/dev/dsqlmigrator/connect/DsqlSinkTask.java"
_SINK_TESTS = ROOT / "connectors/dsql-sink/src/test/java/dev/dsqlmigrator/connect"
_SINK_README = ROOT / "connectors" / "dsql-sink" / "README.md"
_CDC_UI = ROOT / "src/dsql_migrator/ui/data_migration/_cdc_ui.py"
_PAGE = {
    "04": "04-cdc-and-dsql-constraints.md",
    "06": "06-limitations.md",
    "08": "08-testing-and-verification.md",
    "13": "13-excluding-tables-and-columns.md",
}


# -- chapter 4 §4.3 is written answer-first, so its tests pin FACTS --------------------------
# §4.3 says each route once -- a row of one of its two tables, or a sentence of the closing
# "route" paragraph. The G25 review rounds pinned the section sentence by sentence (card titles,
# what each card promises, the list of CloudFormation rollback statuses); that detail is in the
# UI itself, which the code assertions beside every manual check read. What the page still owes
# the reader, and these pin: the UI strings to look for (English in every language), the ORDER
# of a route's steps, and the condition a route applies under.


def _h2_section(lang: str, page: str, number: str) -> str:
    """One numbered ``## N.M`` section of a manual page, flattened (up to the next ``## ``)."""
    raw = (MANUAL / lang / page).read_text(encoding="utf-8")
    start = re.search(rf"(?m)^## {re.escape(number)} ", raw).start()
    following = re.search(r"(?m)^## ", raw[start + 3 :])
    return _flat(lang, raw[start : start + 3 + following.start()] if following else raw[start:])


def _steps_in_order(lang: str, text: str, *steps: str) -> bool:
    """Whether ``steps`` occur in ``text`` in that order (a route's steps, as the page lists them)."""
    at = 0
    for step in steps:
        found = text.find(_flat(lang, step).strip(), at)
        if found < 0:
            return False
        at = found + 1
    return True


def _section_43(lang: str) -> str:
    return _h2_section(lang, _PAGE["04"], "4.3")


# Facts of §4.3 that have no English UI string to pin them by. Each is a verbatim fragment of the
# page in that language.
_F43 = {
    # where the closing route paragraph turns from one kind of stack to the other
    "route-mark": {"en": "**The route.**", "ko": "**경로.**", "ja": "**手順:**"},
    "never": {
        "en": "**If they were never started:**",
        "ko": "**시작한 적이 없다면:**",
        "ja": "**一度も開始していない場合**",
    },
    "started": {
        "en": "were started before",
        "ko": "**시작한 적이 있다면:**",
        "ja": "**以前に開始したことがある場合:**",
    },
    "topics-hold": {
        "en": "the CDC topics may still hold changes no sink applied",
        "ko": "어떤 싱크도 적용하지 않은 변경이 CDC 토픽에 남아 있을 수 있습니다",
        "ja": "どの sink も適用していない変更が、CDC のトピックに残っている可能性があります",
    },
    "no-resnapshot": {
        "en": "No re-snapshot is offered",
        "ko": "스냅샷을 다시 뜨는 선택지는 나오지 않습니다",
        "ja": "スナップショットの取り直しは選べません",
    },
    "cdc-only-new-stack": {
        "en": "It snapshots every selected table",
        "ko": "선택한 모든 테이블의 스냅샷을 뜹니다",
        "ja": "選択したすべてのテーブルのスナップショットが取られます",
    },
    "extra-row": {
        "en": "Validation reports it as an EXTRA row",
        "ko": "Validation이 EXTRA 행으로 보고합니다",
        "ja": "Validation が EXTRA の行として報告します",
    },
    "offered-only-when": {
        "en": "offers it only when that Start would pass its own checks",
        "ko": "이 선택지는 그 Start가 확인을 통과할 수 있을 때만 나옵니다",
        "ja": "この選択肢が表示されるのは、スナップショットを取り直す Start が確認に合格する場合だけです",
    },
    "cdc-only-switch": {
        "en": "switch the migration type to Full load + CDC first",
        "ko": "먼저 마이그레이션 유형을 Full load + CDC로 바꾼 뒤",
        "ja": "先に移行タイプを Full load + CDC に切り替え",
    },
    "slot-name": {
        "en": "Give each migration in one AWS account and Region its own CDC stack name",
        "ko": "마이그레이션마다 다른 CDC 스택 이름을 쓰세요",
        "ja": "移行ごとに異なる CDC スタック名を付けてください",
    },
    # the blocked-Start table
    "unusable-cell": {
        "en": "belongs to another database, or is not a logical `pgoutput` slot",
        "ko": "다른 데이터베이스의 것이거나, 논리 `pgoutput` 슬롯이 아닙니다",
        "ja": "別のデータベースのものであるか、論理 `pgoutput` スロットではない",
    },
    "unusable-fix": {
        "en": "Drop it, or give this migration its own CDC stack name",
        "ko": "그 슬롯을 삭제하거나, 이 마이그레이션에 별도의 CDC 스택 이름을 지정합니다",
        "ja": "そのスロットを削除するか、この移行に専用の CDC スタック名を付けます",
    },
    "unusable-cdc-only": {
        "en": "With CDC only, start CDC again",
        "ko": "CDC only라면 대신 CDC를 다시 시작합니다",
        "ja": "CDC only では、代わりに CDC をもう一度開始します",
    },
    "narrowed-not-back": {
        "en": "Only the route brings back the changes missed meanwhile",
        "ko": "그동안 빠진 변경은 이 경로로만 되살릴 수 있습니다",
        "ja": "その間に漏れた変更は、この手順でしか取り戻せません",
    },
    "coverage-cell": {
        "en": "a publication that misses a selected table",
        "ko": "publication에 선택한 테이블이 빠져 있음",
        "ja": "publication に、選択したテーブルが含まれていない",
    },
    "inheritance-rerun": {
        "en": "Re-run Full Load with **Drop & reload**",
        "ko": "**Drop & reload**로 Re-run Full Load를 실행합니다",
        "ja": "**Re-run Full Load** を **Drop & reload** で実行します",
    },
    "inheritance-started-first": {
        "en": "**Delete CDC infrastructure** and deploy it again",
        "ko": "**Delete CDC infrastructure**를 선택하고 다시 배포한 뒤",
        "ja": "**Delete CDC infrastructure** を選択してもう一度デプロイし",
    },
    "untick": {
        "en": "while the table picker can still change",
        "ko": "테이블 선택을 아직 바꿀 수 있는 동안 부모 테이블의 체크를 해제합니다",
        "ja": "テーブルの選択をまだ変更できる場合は、親テーブルのチェックを外しても解決します",
    },
    "checks-not-run": {
        "en": "The checks above do not run",
        "ko": "위의 확인이 실행되지 않은 상태입니다",
        "ja": "上の確認は実行されていません",
    },
    "test-connection": {
        "en": "Test the source connection on the Connect step, then open Start CDC again",
        "ko": "Connect 단계에서 소스 연결을 테스트한 뒤 Start CDC를 다시 여세요",
        "ja": "Connect ステップでソースの接続をテストしてから、Start CDC をもう一度開いてください",
    },
    # "Starting again"
    "gapless-while-retained": {
        "en": "a restart is gapless only while the topics still retain them",
        "ko": "토픽이 그 변경을 보존하는 동안에만 빈틈 없이 다시 시작할 수 있습니다",
        "ja": "変更が漏れずに再開始できるのは、トピックがその変更を保持している間だけです",
    },
    "restart-row": {
        "en": "After a Stop CDC, or after a Start that CloudFormation rolled back",
        "ko": "Stop CDC 후, 또는 CloudFormation이 롤백한 Start 후의 다음 Start",
        "ja": "Stop CDC の後、または CloudFormation が Start をロールバックした後",
    },
    "restart-cdc-only": {
        "en": "With CDC only on PostgreSQL, this snapshots every selected table",
        "ko": "PostgreSQL의 CDC only라면 이때 선택한 모든 테이블의 스냅샷을 뜹니다",
        "ja": "PostgreSQL の CDC only では、選択したすべてのテーブルのスナップショットを取ります",
    },
    "pg-slot-position": {
        "en": "On PostgreSQL that is the slot's position",
        "ko": "PostgreSQL에서는 슬롯의 위치입니다",
        "ja": "PostgreSQL では、スロットの位置です",
    },
    "mid-snapshot": {
        "en": "source connector never completed its first snapshot",
        "ko": "소스 커넥터가 첫 스냅샷을 끝내지 못했습니다. | 선택한 모든 테이블의 스냅샷을 다시 뜹니다",
        "ja": "ソースコネクタが最初のスナップショットを完了していない",
    },
    "newer-refused": {
        "en": "Refuses it: *This CDC stack cannot start from a newer start point*",
        "ko": "거부합니다. *This CDC stack cannot start from a newer start point*",
        "ja": "拒否します。*This CDC stack cannot start from a newer start point* と表示されます",
    },
    "lost-slot": {
        "en": "(`wal_status='lost'`), Start CDC is blocked",
        "ko": "슬롯이 너무 뒤처지면(`wal_status='lost'`) Start CDC가 차단됩니다",
        "ja": "`wal_status='lost'` になると、Start CDC はブロックされます",
    },
    # before you start CDC
    "binlog-started": {
        "en": "On a stack that has streamed, delete and redeploy the CDC infrastructure first",
        "ko": "스트리밍한 적이 있는 스택이라면 먼저 CDC 인프라를 삭제하고 다시 배포하세요",
        "ja": "ストリーミングしたことのあるスタックでは、先に CDC インフラを削除して再デプロイしてください",
    },
    "binlog-purged": {
        "en": "re-run Full Load with **Drop & reload** to record a new watermark",
        "ko": "**Drop & reload**로 Re-run Full Load를 실행해 새 워터마크를 기록하세요",
        "ja": "**Re-run Full Load** を **Drop & reload** で実行し、新しいウォーターマークを記録します",
    },
    "append-card": {
        "en": "*Gapless only if this Full Load did not append*",
        "ko": "시작 지점 카드에 *Gapless only if this Full Load did not append*가 표시됩니다",
        "ja": "開始位置のカードに *Gapless only if this Full Load did not append* と表示されます",
    },
    "append-fix": {
        "en": "Re-run Full Load choosing **Drop & reload** before Start CDC. With CDC only, "
        "switch the migration type to Full load + CDC for that run",
        "ko": "Start CDC 전에 **Drop & reload**로 Re-run Full Load를 실행하세요. CDC "
        "only라면 그 실행 동안 마이그레이션 유형을 Full load + CDC로 바꾸세요",
        "ja": "Start CDC の前に、"
        "**Re-run Full Load** を **Drop & reload** で実行します。CDC only の場合は、その実行の間だけ移行タイプを Full load + CDC に切り替えます",
    },
    "append-notice": {
        "en": "does not block Start CDC",
        "ko": "이 알림은 Start CDC를 막지 않습니다. append하지 않은 복사 뒤에도 나타날 수 있습니다. Drop & reload를 하면 사라집니다",
        "ja": "この通知は Start CDC をブロックしません",
    },
    "append-dialog": {
        "en": "The Full Load dialog warns in advance: *CDC from this run's new start point "
        "needs 'Drop & reload' …*",
        "ko": "Full Load 대화 상자가 미리 경고합니다. *CDC from this run's new start point "
        "needs 'Drop & reload' …*",
        "ja": "Full Load のダイアログが事前に警告します。*CDC from this run's new start point needs 'Drop & reload' …*",
    },
    # the Full load only note
    "pg-after-full-load-only": {
        "en": "creates its own slot and **re-snapshots every selected table first**",
        "ko": "소스 커넥터가 자체 슬롯을 만들고 **선택한 모든 테이블의 스냅샷을 먼저 다시 뜹니다**",
        "ja": "ソースコネクタが自分のスロットを作成し、**先に、選択したすべてのテーブルのスナップショットを取り直します**",
    },
    "mysql-after-full-load-only": {
        "en": "on a stack that has streamed before:** Start CDC refuses the newer start point",
        "ko": "**스트리밍한 적이 있는 스택의 MySQL:** Start CDC가 더 새로운 시작 지점을 거부합니다",
        "ja": "ストリーミングしたことのあるスタックを使う場合、** Start CDC はより新しい開始位置を拒否します",
    },
    "full-load-only-switch": {
        "en": "Set the migration type to CDC only. 2. On the CDC step, delete the CDC "
        "infrastructure, then deploy it again",
        "ko": "마이그레이션 유형을 CDC only로 바꿉니다. 2. CDC 단계에서 CDC 인프라를 삭제하고 다시 배포합니다",
        "ja": "移行タイプを CDC only に変更します。2. CDC ステップで CDC インフラを削除し、もう一度デプロイします",
    },
    "after-full-load-only": {
        "en": "The run appended to rows from an earlier load:** Re-run Full "
        "Load choosing **Drop & reload**",
        "ko": "**이전 적재의 행이 있는 상태에서 append했다면:** **Drop & reload**로 Re-run Full Load를 실행합니다",
        "ja": "以前のロードの行が残っているテーブルに Append した場合:** **Re-run Full Load** を **Drop & reload** で実行します",
    },
}


def _route_halves(lang: str) -> tuple:
    """§4.3's closing route paragraph, split where it turns from a stack whose connectors were
    never started (first) to one started before (second)."""
    section = _section_43(lang)
    route = section[section.index(_flat(lang, _F43["route-mark"][lang]).strip()) :]
    turn = route.index(_flat(lang, _F43["started"][lang]).strip())
    return route[:turn], route[turn:]


def _fact(lang: str, text: str, key: str) -> bool:
    return _has(lang, text, _F43[key][lang])


def _v53_history() -> str:
    """The v53 entries of the plugin-version history in s3_provision.py, comment marks removed."""
    source = (ROOT / "src" / "dsql_migrator" / "core" / "s3_provision.py").read_text(
        encoding="utf-8"
    )
    start = source.index("# v53 (G23)")
    note = source[start : source.index("# v54:", start)]
    return " ".join(note.replace("#", " ").split())


_STALE_FULL = {"en": "`FULL` always works", "ko": "`FULL`은 항상 동작", "ja": "`FULL` は常に動作"}
_PG18_FULL = {
    "en": "except, on PostgreSQL 18, one with a generated column",
    "ko": "PostgreSQL 18에서 생성 컬럼이 있는 테이블은 예외",
    "ja": "PostgreSQL 18 で生成列を持つテーブルは例外",
}


@pytest.mark.parametrize("lang", LANGS)
def test_no_page_says_replica_identity_full_always_works(lang: str) -> None:
    # confirmed[21]: PostgreSQL 18 refuses UPDATE/DELETE on a published table whose replica
    # identity holds an unpublished generated column, and CDC's publication publishes none.
    pages = _all_pages(lang)
    stale = [name for name, text in pages.items() if _has(lang, text, _STALE_FULL[lang])]
    assert not stale, (lang, stale)
    for name in (
        "00-before-you-begin.md",
        "01-setup.md",
        "06-limitations.md",
        "11-customer-faq.md",
    ):
        assert _has(lang, pages[name], _PG18_FULL[lang]), (lang, name)


# Round 3, repair round 2: an inheritance child's REPLICA IDENTITY is no longer graded -- the
# tool's publication lists each table ONLY, and Start CDC refuses the snapshot that would let
# Debezium's own publication add the children -- so no page may still require one.
_STALE_CHILD_IDENTITY = {
    "en": ("child of a selected table", "and each one's inheritance children, keeps a usable",
           "each of its inheritance children must have a usable"),
    "ko": ("선택한 테이블의 상속(`INHERITS`) 자식 테이블", "그 상속 자식 테이블에 사용 가능한",
           "그 모든 상속 자식 테이블에는"),
    "ja": ("選択したテーブルの継承", "その継承の子テーブルに使用可能な",
           "そのすべての継承の子テーブルには"),
}


@pytest.mark.parametrize("lang", LANGS)
def test_no_page_requires_a_replica_identity_of_an_inheritance_child(lang: str) -> None:
    from dsql_migrator.core import cdc_pg_slot

    # The code first: the grading reads a table's own identity and its LEAF partitions only.
    assert "pg_inherits" not in cdc_pg_slot._REPLICA_IDENTITY_USABLE_SQL
    assert not hasattr(cdc_pg_slot, "is_child_tables_problem")
    pages = _all_pages(lang)
    stale = [
        (name, phrase)
        for name, text in pages.items()
        for phrase in _STALE_CHILD_IDENTITY[lang]
        if _has(lang, text, phrase)
    ]
    assert not stale, (lang, stale)


_ONLY = {
    "en": "(`FOR TABLE ONLY`: a table's inheritance children are not added with it",
    "ko": "publication(`FOR TABLE ONLY`: 테이블의 상속 자식 테이블은 함께 추가되지 않고",
    "ja": "publication(`FOR TABLE ONLY`: テーブルの継承の子テーブルは一緒に追加されず",
}
_SLOT_REFUSAL = {
    "en": "A slot of that name is in use, belongs to another database",
    "ko": "같은 이름의 슬롯이 사용 중이거나, 다른 데이터베이스의 것이거나",
    "ja": "同じ名前のスロットが使用中であるか、別のデータベースのものであるか",
}
_CHILD_ADD = {  # §13.7: the one-table ADD is ONLY, and so is what it grades
    "en": "The tool adds the table to CDC's publication, without its inheritance children",
    "ko": "도구는 이 테이블을 CDC의 publication에 추가합니다. 상속 자식 테이블은 추가하지 않습니다.",
    "ja": "ツールは、継承の子テーブルを除き、このテーブルを CDC の publication に追加します",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_publication_is_only_the_migrated_tables_and_its_refusals_are_named(lang) -> None:
    # confirmed[20] + residuals[2]: FOR TABLE ONLY / ADD TABLE ONLY (a table's inheritance
    # children are never added with it), and the same-named slot of another pipeline refused
    # (never dropped).
    full_load = _page(lang, "03-full-load.md")
    # The FOR TABLE ONLY / FROM ONLY inheritance rule is chapter 6.1's and 13.7's (2026-10-25:
    # chapter 3 no longer repeats it); the slot refusal is what a user meets.
    assert _has(lang, full_load, _SLOT_REFUSAL[lang]), lang
    assert _has(lang, full_load, "`ALTER PUBLICATION`"), lang  # the failed root repair
    assert _has(lang, _page(lang, "13-excluding-tables-and-columns.md"), _CHILD_ADD[lang]), lang
    # The Start check on the slot's position quotes the UI header (English in every manual).
    cdc = _page(lang, "04-cdc-and-dsql-constraints.md")
    assert _has(lang, cdc, "CDC's replication slot is not at this Full Load's start point"), lang


_STALE_LAG = {"en": "lag on that partition", "ko": "그 파티션의 지연", "ja": "そのパーティションのラグ"}
_TABLE_LAG = {
    "en": "Stream lag on its table",
    "ko": "그 테이블의 Stream lag",
    "ja": "そのテーブルの Stream lag",
}
_HELD_LAG_BULLET = {
    "en": "counts as lag on its table while it waits",
    "ko": "기다리는 동안 그 테이블의 지연으로 집계됩니다",
    "ja": "待っている間、そのテーブルの遅れとして数えられます",
}


@pytest.mark.parametrize("lang", LANGS)
def test_a_held_change_shows_as_stream_lag_on_its_table_not_its_partition(lang: str) -> None:
    # confirmed[1], [5]: there is no per-partition lag; since G25 the held change itself counts
    # as its table's ReplicationLagMs.
    pages = _all_pages(lang)
    stale = [name for name, text in pages.items() if _has(lang, text, _STALE_LAG[lang])]
    assert not stale, (lang, stale)
    for name in ("04-cdc-and-dsql-constraints.md", "07-performance-and-tuning.md"):
        assert _has(lang, pages[name], _TABLE_LAG[lang]), (lang, name)
    assert _has(lang, pages["04-cdc-and-dsql-constraints.md"], _HELD_LAG_BULLET[lang]), lang


_PER_CHANGE = {
    "en": ("5 minutes apply to each held change", "up to 5 minutes for each held change"),
    "ko": ("5분은 보류된 변경마다 따로 적용", "보류된 변경마다 최대 5분"),
    "ja": ("5 分は、保留された変更ごとに数えます", "保留された変更ごとに最大 5 分"),
}
_NOT_REKEYED = {
    "en": ("On a table that is not re-keyed", "On a re-keyed (Composite key) table nothing is skipped"),
    "ko": (
        "재키잉되지 않은 테이블에서",
        "재키잉된(Composite key) 테이블에서는 아무것도 건너뛰지 않습니다",
    ),
    "ja": ("リキーされていないテーブルで", "リキーされた (Composite key) テーブルでは、何もスキップしません"),
}
# Chapter 4's row: the wait is longer when an outage interrupts it (the rule itself is in 6.2).
_OUTAGE = {
    "en": "longer if an Aurora DSQL outage interrupts the wait",
    "ko": "Aurora DSQL 장애로 대기가 끊기면 더 길어집니다",
    "ja": "Aurora DSQL の障害で待機が中断した場合は、さらに長くなります",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_hold_budget_is_per_change_and_the_skip_is_scoped(lang: str) -> None:
    # confirmed[2], [6], [11], [30]: the wait is per held change (conflicts on one partition
    # are waited out one after another), restarts after a transient failure, and only a table
    # that is not re-keyed skips a replaced change.
    row = _unique_row(lang)
    per_change, per_change_ch7 = _PER_CHANGE[lang]
    assert _has(lang, row, per_change), lang
    assert _has(lang, row, _OUTAGE[lang]), lang
    for phrase in _NOT_REKEYED[lang]:
        assert _has(lang, row, phrase), (lang, phrase)
    # (6.2 no longer repeats that the 5 minutes apply to each held change: chapter 4's row says it)
    assert _has(lang, _page(lang, "07-performance-and-tuning.md"), per_change_ch7), lang


_RUNBOOK_WAIT = {
    "en": "at least 5 minutes after the last source write",
    "ko": "소스의 마지막 쓰기 후 최소 5분",
    "ja": "ソースの最後の書き込みから少なくとも 5 分",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_cut_over_runbook_waits_five_minutes_after_the_last_source_write(lang: str) -> None:
    # confirmed[5], [8]: a held change is dead-lettered only when its wait ends, so the final
    # drain waits at least that long; the docs say what the UI runbook (step 3) says.
    ui = (ROOT / "src" / "dsql_migrator" / "ui" / "cutover.py").read_text(encoding="utf-8")
    assert "at least 5 minutes after " in ui and "the last source write" in ui
    assert _has(lang, _page(lang, "10-cut-over.md"), _RUNBOOK_WAIT[lang]), lang
    assert _has(lang, _page(lang, "05-validation.md"), "§10.3"), lang


@pytest.mark.parametrize("lang", LANGS)
def test_the_verified_notice_is_quoted_as_the_ui_names_it(lang: str) -> None:
    # confirmed[9]: the success header names what was proven, not a reload.
    pages = _all_pages(lang)
    assert not [n for n, t in pages.items() if "Reloaded and verified" in t], lang
    assert _has(lang, pages["06-limitations.md"], "*Verified by CHECKSUM*"), lang


_STALL = {  # §4.6's log-line table row: the SQLSTATE group, then what it means
    "en": "`08xxx`, `57xxx` or `null` | The sink cannot reach the cluster",
    "ko": "`08xxx`, `57xxx`, `null` | 싱크가 클러스터에 연결할 수 없습니다",
    "ja": "`08xxx`、`57xxx`、`null` | sink がクラスターに到達できません",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_other_g25_ui_changes_are_described_where_the_manual_covers_them(lang) -> None:
    # The stall notice read by SQLSTATE, the CDC-only target-side repair, and the GTID refusal
    # shown in full on the CDC card.
    cdc = _page(lang, "04-cdc-and-dsql-constraints.md")
    assert _has(lang, cdc, _STALL[lang]), lang
    assert _has(lang, cdc, "*Stop CDC and repair these tables*"), lang
    blocked = "*Start CDC blocked: …*"
    assert _has(lang, _page(lang, "06-limitations.md"), blocked), lang
    # (chapter 8 no longer cites the sink's Java test classes: a user guide does not name tests)


def _v0_1_567(lang: str) -> str:
    name = "CHANGELOG.md" if lang == "en" else f"CHANGELOG.{lang}.md"
    text = (ROOT / name).read_text(encoding="utf-8")
    start = text.index("## v0.1.567")
    return _flat(lang, text[start : text.index("## v0.1.566", start)])


_CHANGELOG = {
    "en": (
        ("never continues from a GTID set that stopped advancing",
         "judged as before until its first Start on this version",
         "After a Start on this version, do not start that stack"),
        ("up to and including its first Start on this version",
         "After you deploy or start a CDC stack on this version, do not Start it",
         "(Stop and Delete CDC infrastructure still work)",
         "a Start that failed and was rolled back"),
    ),
    "ko": (
        ("CDC Start가 진행이 멈춘 GTID 집합에서 이어가지 않습니다",
         "이 버전에서 처음 Start할 때까지 예전 방식으로 판단합니다",
         "이 버전으로 Start한 스택은 이전 버전에서"),
        ("그 Start를 포함해 예전 방식으로 판단하고",
         "이 버전으로 배포하거나 Start한 CDC 스택은 이전 버전에서 Start하지 마세요",
         "(Stop과 Delete CDC infrastructure는 그대로 동작합니다)",
         "실패해 롤백된 Start"),
    ),
    "ja": (
        ("CDC の Start が進まなくなった GTID セットから続行しなくなりました",
         "このバージョンで最初に Start するまで従来どおりに判定されます",
         "このバージョンで Start したスタックを、以前のバージョンから"),
        ("その Start を含めて従来どおりに判定され",
         "このバージョンでデプロイまたは Start した CDC スタックを、以前のバージョンから Start しないでください",
         "(Stop と Delete CDC infrastructure はそのまま動作します)",
         "失敗してロールバックされた Start"),
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_0_1_567_notes_scope_the_gtid_record_and_the_downgrade(lang: str) -> None:
    # confirmed[18]: a legacy stack's first 0.1.567 Start is judged the old way (and the record
    # has blind spots); confirmed[19]: a deploy alone adds StartGtidMode, so an older version's
    # Start fails on a stack only deployed on 0.1.567 too (Stop and Delete still work).
    entry = _v0_1_567(lang)
    stale, wanted = _CHANGELOG[lang]
    for phrase in stale:
        assert not _has(lang, entry, phrase), (lang, phrase)
    for phrase in wanted:
        assert _has(lang, entry, phrase), (lang, phrase)


def test_the_sink_readme_and_the_plugin_history_describe_the_g25_hold() -> None:
    readme = _flat("en", _SINK_README.read_text(encoding="utf-8"))
    for phrase in (
        "The 5 minutes apply per held change",
        "resumed only when the put returns normally",
        "counts as `ReplicationLagMs` on its table",
        "A skip is not remembered, for an insert and an update alike",
        "the dead letter carries the describe's own SQLSTATE",
        "how many transactions Aurora DSQL asked it to retry",
    ):
        assert phrase in readme, phrase
    # The logging note said the sink logs only DLQ / dropped records.
    assert "(only `reportOrThrow` logs DLQ/dropped records" not in readme
    source = (ROOT / "src" / "dsql_migrator" / "core" / "s3_provision.py").read_text(
        encoding="utf-8"
    )
    history = " ".join(source.replace("#", " ").split())
    # Rebuilt in place (v53 reached no stack then); v54 later moved past the released v53,
    # v55 (A7) past the released v54, v56 (T1) past the released v55, v57 (dotted table
    # names) past the released v56, v58 (network-address types) past the released v57,
    # v59 (the column a 22001 / 22003 refused) past the released v58, v60 (inet held as
    # text) past the released v59, v61 (a value written by its column's type) past v60, and
    # v62 (a value written as Full Load writes it) past the released v61, and v63 (a value in
    # the source's own text) past the released v62, and v64 (a newer PostgreSQL driver) past
    # the released v63, v65 (the connectors prepare Kafka) past the released v64,
    # v66 (topic retention) past the released v65.
    assert 'PLUGIN_VERSION = "v66"' in source
    assert "v53, rebuilt in place (G25" in history
    assert "lastTransientNanos" in history and "recordLag" in history


# -- Review of the G25 fix ------------------------------------------------------------------

_PLUGIN_BUCKET = "mysql-dsql-migrator-plugins-<account>-<region>"
_RB = f'aws s3 rb "s3://{_PLUGIN_BUCKET}" --force --region "$AWS_REGION"'
# The delete runs only once this account is shown to own the bucket: its name follows from
# the account ID and Region, so a bucket by that name can be another account's.
_OWNER_CHECK = (
    f'aws s3api head-bucket --bucket "{_PLUGIN_BUCKET}" --expected-bucket-owner "<account>"'
)


def _section(text: str, heading: str, end: str) -> str:
    """The body under the line ``heading``, up to the first line matching ``end``."""
    start = text.index(f"\n{heading}\n") + len(heading) + 2
    stop = re.search(end, text[start:], re.M)
    return text[start : start + stop.start()] if stop else text[start:]


#: The reference's teardown sections: the ECS Fargate stack's, then the EC2 host's.
_TEARDOWN_BY_HAND = {
    "": ("## Remove everything, by hand", "### Teardown by hand"),
    ".ko": ("## 모두 직접 제거하기", "### 직접 정리하기"),
    ".ja": ("## すべてを手動で削除する", "### 手動での削除"),
}


@pytest.mark.parametrize("suffix", ("", ".ko", ".ja"))
def test_the_teardown_guides_delete_the_plugin_bucket_no_stack_owns(suffix: str) -> None:
    # §Teardown promised "nothing — and no cost — is left behind" and the EC2 teardown never
    # named S3, yet the bucket the app creates itself survives every delete-stack and, since
    # G25, keeps one content-addressed copy of each artifact a deploy uploaded. FAQ Q31, which
    # links to §Teardown, already said so.
    from dsql_migrator.core import s3_provision

    # The guides' teardown names both of the managed bucket's names: the -an one (a new
    # deployment's) and the earlier one (kept by a deployment that has it, and always used in
    # me-south-1 and me-central-1).
    assert s3_provision.earlier_plugin_bucket_name("<account>", "<region>") == _PLUGIN_BUCKET
    assert s3_provision.regional_plugin_bucket_name("<account>", "<region>") == (
        f"{_PLUGIN_BUCKET}-an"
    )
    templates = [*DEPLOY.glob("*.yaml"), *DEPLOY.glob("cdc-stack/*.yaml")]
    assert len(templates) >= 4, templates
    for path in templates:
        resources = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("Resources")
        for name, resource in (resources or {}).items():
            if resource.get("Type") == "AWS::S3::Bucket":
                assert "mysql-dsql-migrator-plugins" not in json.dumps(resource), (path, name)
    text = deploy_docs(f"DEPLOYMENT{suffix}.md")
    fargate = _section(text, _TEARDOWN_BY_HAND[suffix][0], r"^## ")
    ec2 = _section(text, _TEARDOWN_BY_HAND[suffix][1], r"^## ")
    regional = f"{_PLUGIN_BUCKET}-an"
    for block in (fargate, ec2):
        assert _PLUGIN_BUCKET in block, suffix
        assert "cdc-plugins/<hash>/<file>" in block, suffix
        assert _RB in block, suffix
        # The owner check gates the delete: `check && delete`, the check first.
        joined = " ".join(block.replace("\\\n", " ").split())
        assert f"{_OWNER_CHECK} && {_RB}" in joined, suffix
        # FAILS WITHOUT THE FIX: only the earlier name was deleted, so a new deployment's
        # -an bucket survived the teardown. Its delete is gated the same way.
        regional_check = _OWNER_CHECK.replace(_PLUGIN_BUCKET, regional)
        regional_rb = _RB.replace(_PLUGIN_BUCKET, regional)
        assert f"{regional_check} && {regional_rb}" in joined, suffix
    # The order deletes, then checks for, the DEFAULT cdc-stack name as well as a legacy one.
    assert "export CDC_STACK=dsql-cdc-stack" in fargate, suffix
    assert "starts_with(StackName,\\`dsql-cdc-\\`)" in fargate, suffix


@pytest.mark.parametrize("lang", LANGS)
def test_faq_q31_teardown_names_the_default_cdc_stack_and_how_to_remove_the_bucket(lang) -> None:
    text = (MANUAL / lang / "11-customer-faq.md").read_text(encoding="utf-8")
    start = text.index("**Q31.")
    q31 = text[start : text.index("\n---", start)]
    assert "`dsql-cdc-stack`" in q31, lang
    assert "`dsql-cdc-*`" in q31, lang
    assert "`aws s3 rb`" in q31 and "`--force`" in q31, lang
    assert _PLUGIN_BUCKET.replace("<account>-<region>", "") in q31, lang
    # FAILS WITHOUT THE FIX: Q31 named only the earlier name; a new deployment's bucket is
    # the -an one (the placeholders are translated in some languages).
    assert re.search(r"`mysql-dsql-migrator-plugins-<[^>`]+>-<[^>`]+>-an`", q31), lang
    assert re.search(r"`mysql-dsql-migrator-plugins-<[^>`]+>-<[^>`]+>`", q31), lang
    # ...only after the owner check confirms the bucket is this account's.
    assert "`aws s3api head-bucket --expected-bucket-owner`" in q31, lang


# The rollback note under "Update to a new image version": its heading, and what it must say
# about an older image on a deployment whose managed bucket is the -an one.
_ROLLBACK_NOTE = {
    "en": (
        "**Rolling back to an older image can cost you saved sessions.**",
        "**An image older than v0.1.589 does not see the `-an` bucket.**",
        "do not, because deleting the CDC infrastructure loses the position the stream has "
        "reached; run v0.1.589 or later instead.",
    ),
    "ko": (
        "**이전 이미지로 롤백하면 저장된 세션을 잃을 수 있습니다.**",
        "**v0.1.589보다 오래된 이미지는 `-an` 버킷을 보지 못합니다.**",
        "그렇게 하지 마세요. CDC 인프라를 삭제하면 스트림이 도달한 위치를 잃습니다. 대신 "
        "v0.1.589 이상을 실행하세요.",
    ),
    "ja": (
        "**古いイメージにロールバックすると、保存されたセッションを失うことがあります。**",
        "**v0.1.589 より古いイメージには `-an` バケットが見えません。**",
        "そうしないでください。CDC インフラを削除すると、ストリームが到達した位置が失われます。"
        "代わりに v0.1.589 以降を実行してください。",
    ),
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_rollback_note_says_an_older_image_does_not_see_the_regional_bucket(lang) -> None:
    # FAILS WITHOUT THE FIX: the note said only that versions after v0.1.574 restore a saved
    # session. An image older than the -an bucket uses the earlier name alone and creates it,
    # so on a deployment whose bucket is the -an one it restores no session and resumes no
    # Full Load, and what it saves is not seen after rolling forward; on the EC2 host its Start
    # CDC sends the operator to delete the CDC infrastructure, which loses the stream's place.
    suffix = "" if lang == "en" else f".{lang}"
    text = deploy_docs(f"DEPLOYMENT{suffix}.md")
    heading, regional, ec2 = _ROLLBACK_NOTE[lang]
    (note,) = [
        block for block in text.split("\n\n")
        if block.startswith("> [!IMPORTANT]") and heading in block
    ]
    flat = _flat(lang, note)
    assert _has(lang, flat, regional), lang
    assert f"`{_PLUGIN_BUCKET}-an`" in note and f"`{_PLUGIN_BUCKET}`" in note, lang
    assert "*S3 bucket in use*" in note, lang  # where to see which bucket a deployment uses
    assert "ECS Fargate" in note and "EC2" in note, lang
    assert _has(lang, flat, ec2), lang


_ROOT_REPAIR = {
    "en": (
        "a failed repair of `publish_via_partition_root` does not stop the Start",
        "when the session has no source password",
    ),
    "ko": (
        "`publish_via_partition_root`를 바로잡지 못해도 Start가 계속됩니다",
        "세션에 소스 비밀번호가 없을 때도 바로잡기가 실패합니다",
    ),
    "ja": (
        "Start CDC で `publish_via_partition_root` の修正に失敗しても、Start は続きます",
        "セッションにソースのパスワードがない場合も、この修正は失敗します",
    ),
}
_STALE_ROOT_REPAIR = {
    "en": "`publish_via_partition_root` (on a publication it reuses, before it creates the slot)",
    "ko": "`publish_via_partition_root`를 바로잡으며(재사용하는 publication이면 슬롯을 만들기 전에)",
    "ja": "`publish_via_partition_root` を修正し(再利用する publication では、スロットを作成する前に)",
}
_STALE_CONNECTOR_PUBLICATION = {
    "en": "the source connector creates its own publication and slot",
    "ko": "소스 커넥터가 자체 publication과 슬롯을 만들고",
    "ja": "source connector が自前の publication とスロットを作成し",
}


@pytest.mark.parametrize("lang", LANGS)
def test_3_1_names_the_partition_root_repair_and_that_a_failed_one_never_stops_a_start(
    lang: str,
) -> None:
    # §3.1 lists every source write ("the only writes the tool ever makes to any source"), and
    # the publish_via_partition_root repair is one. Every PostgreSQL Start CDC repairs it too
    # (creating the publication, empty, when there is none yet), and so does the guard for a
    # table added after the Full Load. The code is read first, so the claim fails if a site goes
    # away. Chapter 3 is a user guide (2026-10-25): which of those sites runs it is CHANGELOG
    # detail; the page keeps that the repair is a source write and that a failed one at Start
    # CDC never stops the Start.
    deployer = ROOT / "src/dsql_migrator/core/cdc_deployer.py"
    assert "_repair_publication_via_partition_root(" in _function(deployer, "run_cdc_start")
    # ...never fatal: no source password in the session, or a failed write, is a warning
    # naming the statement.
    repair = _function(deployer, "_repair_publication_via_partition_root")
    for line in ("WARNING: no source credentials in this session", "WARNING: could not set"):
        assert line in repair, line
    assert "SET (publish_via_partition_root = true);" in repair
    guard = _function(
        ROOT / "src/dsql_migrator/ui/data_migration/_full_load_engine.py", "_guard_pg_on_source"
    )
    assert "ensure_publication_via_partition_root(" in guard
    slot = (ROOT / "src/dsql_migrator/core/cdc_pg_slot.py").read_text(encoding="utf-8")
    assert 'f\'CREATE PUBLICATION "{name}" WITH (publish_via_partition_root = true)\'' in slot

    full_load = _page(lang, "03-full-load.md")
    assert not _has(lang, full_load, _STALE_ROOT_REPAIR[lang]), lang
    for phrase in _ROOT_REPAIR[lang]:
        assert _has(lang, full_load, phrase), (lang, phrase)
    # Chapter 4 no longer says the connector creates the publication on a later CDC start.
    cdc = _page(lang, "04-cdc-and-dsql-constraints.md")
    assert not _has(lang, cdc, _STALE_CONNECTOR_PUBLICATION[lang]), lang


# -- Second review of the G25 fix -----------------------------------------------------------

_STALE_RESTART = {
    "en": (
        "the sink's last transient failure",
        "never uses up the wait",
        "counted again after an Aurora DSQL outage",
    ),
    "ko": (
        "싱크의 마지막 일시적 실패",
        "Aurora DSQL 장애가 대기를 다 써 버리지 않음",
        "Aurora DSQL 장애가 그 시간을 다 써 버리지 않음",
        "그 5분은 Aurora DSQL 장애 뒤 다시 세고",
    ),
    "ja": (
        "sink の最後の一時的な失敗",
        "シンクの最後の一時的な失敗",
        "Aurora DSQL の障害が待機を使い切ることはありません",
        "Aurora DSQL の障害がその時間を使い切ることはありません",
        "その 5 分は Aurora DSQL の障害の後に数え直され",
    ),
}
# The sink task whose own transient failure counts the 5 minutes again (ch. 6). Chapters 4 and 8 only say
# the wait is longer when an outage interrupts it (or that a stuck change is dead-lettered after 5
# minutes) and point to 6.2: which sink task's failure restarts the wait is the sink's internals.
# 2026-10-26: 6.2 no longer says WHICH sink task's transient failure restarts the wait, nor that an outage only
# another task sees can use it up -- that is the sink's internals (the code assertions of the test below stay).
_HOLDING_TASK = {"en": {}, "ko": {}, "ja": {}}
_OTHER_TASK = {"en": {}, "ko": {}, "ja": {}}


def _unique_texts(lang: str) -> dict:
    """The unique-hold text the manual states the 5 minutes in, keyed by chapter."""
    return {
        "04": _unique_row(lang),
        "06": _page(lang, _PAGE["06"]),
        "08": _page(lang, _PAGE["08"]),
    }


@pytest.mark.parametrize("lang", LANGS)
def test_the_hold_budget_restarts_only_on_the_holding_tasks_transient_failure(lang) -> None:
    # The restart is per sink task: lastTransientNanos is an instance field (Kafka Connect runs
    # one SinkTask instance per task), set only by that task's own transient failures. With
    # SinkTasksMax > 1 the old key's delete and the new key's insert can sit on different tasks,
    # so an outage only the delete's task sees does not restart the insert's hold: it is
    # dead-lettered after 5 minutes and the delete then removes the row. The manual said "the
    # sink's" failure and "never". The code is read first, so this fails if the restart becomes
    # connector-wide.
    source = _SINK_TASK.read_text(encoding="utf-8")
    assert re.search(r"(?m)^\s*private long lastTransientNanos = Long\.MIN_VALUE;", source)
    assert "now - Math.max(hold.firstNanos, lastTransientNanos) < UNIQUE_HOLD_BUDGET_NANOS" in (
        " ".join(source.split())
    )
    pages = _all_pages(lang)
    stale = [
        (name, phrase)
        for name, text in pages.items()
        for phrase in _STALE_RESTART[lang]
        if _has(lang, text, phrase)
    ]
    assert not stale, (lang, stale)
    texts = _unique_texts(lang)
    for chapter, phrase in _HOLDING_TASK[lang].items():
        assert _has(lang, texts[chapter], phrase), (lang, chapter)
    for chapter, phrase in _OTHER_TASK[lang].items():
        assert _has(lang, texts[chapter], phrase), (lang, chapter)


# -- Round 3: the skip that ships (G23's), and the change it can strand ----------------------


def test_the_sink_skips_as_g23_did_and_ends_a_hold_three_ways() -> None:
    # The facts the docs below describe, read from the final source first. A conflicting change
    # of a table that is not re-keyed (and not a move) is skipped when a later change of its row
    # in the put replaces it -- looked for in a held tail too, which only Connect's redelivery
    # of the put that made the hold has -- and a hold ends APPLIED, DEAD_LETTERED or REPLACED.
    # The reverted designs (a converted hold ending MOOT, an earlier skip applied first) are
    # gone.
    source = " ".join(_SINK_TASK.read_text(encoding="utf-8").split())
    for present in (
        "enum HoldEnd { APPLIED, DEAD_LETTERED, REPLACED }",
        "private boolean supersededInPut(Applicable failing)",
        "private List<Applicable> heldTailInPut()",
        "if (!event.hasSourceKey() && !event.isMove() && supersededInPut(a)) {",
        "if (holds.containsKey(partitionOf(failing.record()))) {",
        # A change the one-poll look-ahead finds replaced was held until then: its hold ends.
        "hold.end(HoldEnd.REPLACED, putNanos);",
    ):
        assert present in source, present
    for absent in (
        "hold.converted",
        "HoldEnd.MOOT",
        "HoldEnd.EARLIER_APPLIED",
        "applyEarlier",
        "ownRow && !skipped.readAhead()",
        "record Replaced",
    ):
        assert absent not in source, absent


_STALE_SKIP = {
    "en": (
        "held after all",
        "skipped after all",
        "is held instead",
        "unless another unique conflict on its partition lies between the two",
        "MOOT",
        "EARLIER_APPLIED",
        # A skip is not remembered: Connect's redelivery of its put runs the change again.
        "never written or dead-lettered",
        "a skip that such a redelivery repeats",
        # A change the one-poll look-ahead finds replaced was held until then.
        "neither held nor dead-lettered",
    ),
    "ko": (
        "결국 보류",
        "다른 고유 충돌이 없을 때",
        "쓰지도, dead-letter 처리하지도 않음",
        "보류하지도, dead-letter 처리하지도 않음",
    ),
    "ja": (
        "結局保留",
        "別の一意競合がない場合",
        "書き込まれず、dead letter にもなりません",
        "保留されず、dead letter にもなりません",
    ),
}
# Chapter 4's 23505 row: the skip, and the change of another row it can strand.
_SKIP_ROW = {
    "en": (
        "the sink skips the held change",
        "the row keeps its earlier values",
        # The cases still dead-lettered are listed once, in 6.2 (_STILL_DEAD_LETTERED below).
        "can still be dead-lettered",
    ),
    "ko": (
        "싱크는 보류된 변경을 건너뜁니다",
        "행은 이전 값을 유지합니다",
        "그래도 dead letter가 될 수 있습니다",
    ),
    "ja": (
        "sink は保留中の変更をスキップします",
        "その行には以前の値が残ります",
        "それでも dead letter になることがあります",
    ),
}
# Chapter 6's list of the cases still dead-lettered (2026-10-26: the sink-internal cases -- a change queued behind a
# skipped change, a unique value passed along several rows -- are gone; the cases a user can recognise stay).
_STILL_DEAD_LETTERED = {
    "en": (
            'change that frees the value is more than 5 minutes behind',
            'target already holds the value from outside the stream',
            'changes wait on each other',
        ),
    "ko": (
        "값을 비우는 변경이 5분 넘게 뒤처져 있습니다",
        "스트림 밖에서 쓴 값이 타깃에 이미 있습니다",
        "두 변경이 서로를 기다립니다",
    ),
    "ja": (
        "値を空ける変更が 5 分を超えて遅れている",
        "ストリーム以外の経路で、ターゲットがすでにその値を持っている",
        "2 つの変更が互いを待っている",
    ),
}
# Chapter 8's 23505 row.
_STRANDED_TEST = {
    "en": "a change of another row between such a skipped change and its replacement that needs "
    "a value the skipped change would have freed is dead-lettered after its 5 minutes, never "
    "lost silently (`DsqlSinkSupersededSkipTest.java`)",
    "ko": "그런 건너뛴 변경과 그 대체 변경 사이에서 건너뛴 변경이 비웠을 값이 필요한 다른 행의 변경은 "
    "5분 뒤 dead-letter 처리되며 조용히 사라지지 않음(`DsqlSinkSupersededSkipTest.java`)",
    "ja": "そのようなスキップした変更とその置き換えの間にあって、スキップした変更が空けるはずだった値を"
    "必要とする別の行の変更は 5 分後にデッドレターになり、静かに失われることはない "
    "(`DsqlSinkSupersededSkipTest.java`)",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_manual_describes_the_skip_and_the_change_it_can_strand(lang: str) -> None:
    # remaining[2], [12]: ch. 4, 6 and 8 described a skipped UPDATE "held after all" and
    # "skipped then" past the wait, and the XX000 row skipped a landed image only "unless
    # another unique conflict lies between". The final sink skips a replaced change for good
    # (G23), and the known limit is the other row's change it can strand, dead-lettered after
    # its own 5 minutes (the original confirmed[30]).
    pages = _all_pages(lang)
    stale = [(n, p) for n, t in pages.items() for p in _STALE_SKIP[lang] if _has(lang, t, p)]
    assert not stale, (lang, stale)
    row = _unique_row(lang)
    for phrase in _SKIP_ROW[lang]:
        assert _has(lang, row, phrase), (lang, phrase)
    for fact in _STILL_DEAD_LETTERED[lang]:
        assert _has(lang, pages[_PAGE["06"]], fact), (lang, fact)
    # (chapter 8's 23505 row no longer carries the stranded-change sentence or names the sink's
    # Java test classes -- it says a change stuck for 5 minutes is dead-lettered, never lost, and
    # points to 4.4 and 6.2, where _STILL_DEAD_LETTERED above is pinned.)


_CITED_TEST = re.compile(r"`([A-Z][A-Za-z0-9]*Test)(?:\.java)?`")


def test_every_sink_test_class_the_docs_cite_exists() -> None:
    # Round 2 cited DsqlSinkConvertedHoldTest, which never existed; round 3 removed
    # DsqlSinkReplacedSkipTest, DsqlSinkSkipMemoryTest and DsqlSinkHeldBehindSkipTest.
    cited = {
        name
        for path in (*sorted(MANUAL.glob("*/*.md")), _SINK_README)
        for name in _CITED_TEST.findall(path.read_text(encoding="utf-8"))
    }
    assert {"DsqlSinkSupersededSkipTest", "DsqlSinkHoldRedeliveryTest"} <= cited, cited
    missing = sorted(name for name in cited if not (_SINK_TESTS / f"{name}.java").is_file())
    assert not missing, missing


def test_the_readme_and_the_v53_history_describe_the_skip_that_ships() -> None:
    # remaining[3], [13]: both described the reverted design (the skipped change "held after
    # all", ending MOOT past the wait; a hold ending "skipped after all"). The skip is G23's,
    # kept through Connect's redelivery since G25, and its limit is documented.
    readme = _flat("en", _SINK_README.read_text(encoding="utf-8"))
    history = _v53_history()
    for text in (readme, history):
        for stale in (
            "held after all",
            "skipped after all",
            "is held instead",
            "MOOT",
            "EARLIER_APPLIED",
            "remembered until its replacement applies",
            "never skipped again",
            "never uses up",
            # A skip is not remembered (DsqlSinkHoldRedeliveryTest), and a held change's
            # failed tries back off from 500 ms to 10 s (DsqlSinkHoldBudgetAndLagTest).
            "A skip is final",
            "never written, tried again or dead-lettered",
            "waits at least 500 ms before its next try",
            # A change the one-poll look-ahead finds replaced was held until then.
            "the skipped change is not held or dead-lettered",
        ):
            assert stale not in text, stale
    for phrase in (
        "A skip is not remembered, for an insert and an update alike",
        "a change skipped in its put is not held or dead-lettered and never holds the "
        "committed offset back",
        "the hold ends and the change is skipped",
        "Connect's redelivery of its put runs it again with the rest of the batch",
        "or written once its conflict has cleared, its replacement then applied over it",
        "so the redelivery skips the change again instead of dead-lettering it",
        "A hold ends when its change applies, is dead-lettered, or is replaced (look-ahead)",
        "Known limit (documented, not fixed; v52 dead-lettered both changes at once)",
        "is dead-lettered after its 5 minutes when the replacement sits in its held tail",
        "so an Aurora DSQL outage this task sees does not use up the wait",
        "(restarted after a transient failure of that task)",
        "`DsqlSinkSupersededSkipTest`",
        "every hold's next try waits 500 ms, doubling to 10 s while the tries keep failing",
        "WARN that starts like Connect's retry line (`DSQL apply failed (transient sqlstate=…)`)",
        "WARN when one outlasts its wait or a try of it fails transiently",
    ):
        assert phrase in readme, phrase
    for phrase in (
        "The skip of a replaced change stays G23's",
        "and not remembered: Connect's redelivery of the put runs it again",
        "it is looked for there too (heldTailInPut)",
        "is dead-lettered with 23505 after its 5 min, as v52 dead-lettered both changes at once",
        "an Aurora DSQL outage the holding task sees does not use up its hold",
        "hold's next try waits 500 ms, doubling to 10 s while the tries keep failing",
        'logs a WARN that starts like Connect\'s retry line ("DSQL apply failed (transient',
    ):
        assert phrase in history, phrase


def test_a_held_changes_failed_try_is_logged_as_the_docs_quote_it() -> None:
    # The sink's own WARN for a held change's try that Aurora DSQL did not answer (the put no
    # longer throws for it, so Connect logs nothing) starts with the text the stall notice and
    # chapter 4 explain by SQLSTATE, and the next try backs off. The code is read first.
    source = " ".join(_SINK_TASK.read_text(encoding="utf-8").split())
    assert (
        '"DSQL apply failed (transient sqlstate={}); the sink tries the change held on table {} '
        'at "' in source
    )
    assert "long retryIn = holdWaitNanos(unansweredTries);" in source
    for lang in LANGS:
        assert _has(lang, _page(lang, _PAGE["04"]), "`DSQL apply failed (transient sqlstate=…)`")


# -- Round 3: the PostgreSQL and UI changes, where the manual covers them --------------------

_FROM_ONLY_6 = {  # §6.1 (the `MAX(pk)` check and `FROM ONLY` are no longer named: not something a user acts on)
    "en": "Each table is copied with its own rows only",
    "ko": "테이블마다 자신의 행만 복사됩니다",
    "ja": "各テーブルでは、そのテーブル自身の行だけがコピーされます",
}
# (2026-10-28, §6.1 regrouped) The row keeps that Start CDC refuses the snapshot and the
# refusal's header; which Start snapshots (every CDC only Start, a re-snapshot, a Manual start
# point) and that Deploy CDC infrastructure refuses too are the notice's own words in §4.3.
# §6.1: what the refusal means for each migration type. The prerequisite row says so first
# (in every migration type since round 4, pinned in test_g25_docs_r4.py); Start CDC refuses
# the snapshot, and with CDC only the Deploy dialog's own gate does too (the Deploy gate on
# the prerequisites does not read per-table rows).
_SNAPSHOT_REFUSED = {
    "en": (
            'is refused (*CDC cannot snapshot a table that has inheritance child tables*',
            'Untick the parent',
            "CDC starts from the Full Load's snapshot point",
            'PostgreSQL does not inherit one',
        ),
    "ko": (
        "Start CDC가 거부됩니다(*CDC cannot snapshot a table that has inheritance child tables*",
        "부모의 체크를 해제하고",
        "CDC가 Full Load의 스냅샷 지점에서 시작하기",
        "PostgreSQL은 기본 키를 상속하지 않습니다",
    ),
    "ja": (
        "Start CDC は拒否されます (*CDC cannot snapshot a table that has inheritance child tables*",
        "親テーブルの選択を外し",
        "CDC は、Full Load のスナップショットの時点から始まる",
        "PostgreSQL の主キーは継承されません",
    ),
}
# The stale justification (§6.2) and the round-3 one before it: a Start CDC that snapshots
# never goes ahead for such a parent, so it never lets Debezium publish the child tables.
_STALE_CHILDREN_PUBLISHED = {
    "en": (
        "lets Debezium publish the child tables too",
        "a Start that re-snapshots lets Debezium set the publication without it",
        "a publication that adds it without `ONLY`",
    ),
    "ko": (
        "Debezium이 자식 테이블도 publication에 넣음",
        "다시 스냅샷하는 Start에서는 Debezium이 `ONLY` 없이 publication을 설정함",
        "테이블을 `ONLY` 없이 추가한 publication",
    ),
    "ja": (
        "Debezium が子テーブルも publication に加えます",
        "再スナップショットする Start では Debezium が `ONLY` なしで publication を設定します",
        "テーブルを `ONLY` なしで追加した publication",
    ),
}


def _inheritance_blocks() -> tuple:
    """The blocks a Start that snapshots gets for a captured inheritance parent: when its
    children were read, and when that read failed. Read from the code (G25)."""
    from dataclasses import replace

    from dsql_migrator.core import cdc_pg_slot as pg

    objects = pg.PgReplicationObjects(
        publication_name="p", slot_name="s", publication_present=True,
        publication_publishes_all_dml=True, publication_tables=frozenset({"app.par"}),
        slot_present_any_database=True, slot_usable=True,
        inheritance_children=(("app.par", 1, ("app.kid",)),),
    )
    kw = dict(resumes_from_slot=False, connector_autocreates_publication=True)
    refused = pg.pg_replication_objects_blocker(objects, ["app.par"], snapshots=True, **kw)
    assert pg.pg_replication_objects_blocker(objects, ["app.par"], snapshots=False, **kw) is None
    unread = pg.pg_replication_objects_blocker(
        replace(objects, inheritance_children=None), ["app.par"], snapshots=True, **kw
    )
    return refused, unread


@pytest.mark.parametrize("lang", LANGS)
def test_an_inheritance_parent_is_read_as_its_own_rows_and_never_snapshotted(lang):
    # remaining[4] and its review: the Full Load copied an inheritance parent's child rows into
    # its table, where CDC (FOR TABLE ONLY) never captured their changes, so the Full Load,
    # Validation and the CDC monitor's MAX(pk) read such a parent FROM ONLY, decided live per
    # read, and each child is a table of its own. A Start CDC that snapshots -- every CDC only
    # Start, a re-snapshot, a Manual start point -- would copy the children's rows back in, so
    # it is refused (and fails closed when the tool reads the source but not the children; one
    # it cannot read at all is warned about instead, test_g25_docs_r4.py); chapter 6 said such a
    # Start "lets Debezium publish the child tables too". The code is read first.
    from dsql_migrator.core import cdc_pg_slot as pg

    core = ROOT / "src/dsql_migrator/core"
    assert "def pg_reads_own_rows_only(" in (core / "source_dialect/postgres.py").read_text(
        encoding="utf-8"
    )
    exporter = (core / "exporter.py").read_text(encoding="utf-8")
    assert 'f"ONLY {table_sql}" if from_only else table_sql' in exporter
    assert "class _OwnRowsSource" in (core / "validator.py").read_text(encoding="utf-8")
    # Each reader asks the dialect (DP-4); PostgreSQL's answer is the live catalog read.
    import inspect

    from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect

    assert "return pg_reads_own_rows_only(connection, table_name)" in inspect.getsource(
        PostgresSourceDialect.reads_own_rows_only
    )
    assert "dialect.reads_own_rows_only(connection, table)" in _function(
        core / "watermark.py", "max_pk_source"
    )
    refused, unread = _inheritance_blocks()
    assert refused is not None and refused[0] == pg.INHERITANCE_SNAPSHOT_HEADER
    assert "untick app.par" in refused[1] and '"Full load + CDC"' in refused[1]
    assert unread is not None and unread[0] == pg.INHERITANCE_UNREADABLE_HEADER
    # The prerequisite row: a WARN, and a required FAIL when this run's Start CDC snapshots
    # (Full load only lists the same WARN since round 4: test_g25_docs_r4.py).
    from dsql_migrator.core import prerequisites_postgres as pp
    from dsql_migrator.core.models import ColumnDef, PrerequisiteStatus, TableDef

    table = TableDef(name="app.par", columns=[ColumnDef(name="id", mysql_type="integer")],
                     primary_key=["id"])
    facts = pp.PostgresCdcFacts(inheritance_children={"app.par": (1, ("app.kid",))})
    warn = pp.check_inheritance_children(table, facts, snapshots=False)
    fail = pp.check_inheritance_children(table, facts, snapshots=True)
    assert (warn.status, warn.required) == (PrerequisiteStatus.WARN, False)
    assert (fail.status, fail.required) == (PrerequisiteStatus.FAIL, True)
    # With CDC only, the Deploy dialog runs the same publication/slot gate first (its Start
    # snapshots, so the gate reads the children): Deploy is refused before anything billable.
    from types import SimpleNamespace

    from dsql_migrator.ui.data_migration._cdc_ui import pg_objects_required_before_deploy
    from dsql_migrator.ui.data_migration._models import MigrationType

    cdc_only = SimpleNamespace(migration_type=MigrationType.CDC_ONLY)
    assert pg_objects_required_before_deploy(cdc_only, None) is True
    assert "with_inheritance_children(" in _function(_CDC_UI, "_probe_pg_replication_objects")
    limits = _page(lang, _PAGE["06"])
    assert _has(lang, limits, _FROM_ONLY_6[lang]), lang
    for phrase in _SNAPSHOT_REFUSED[lang]:
        assert _has(lang, limits, phrase), (lang, phrase)
    # The refusal is quoted as the UI names it (English in every manual), in ch. 6 and ch. 4.
    # (§4.3, answer-first, quotes the refusal; the unreadable-children block, whose fix is to read
    # again, is shown by the UI and is quoted in chapter 6 only.)
    cdc = _page(lang, _PAGE["04"])
    for text in (limits, cdc):
        assert _has(lang, text, f"*{pg.INHERITANCE_SNAPSHOT_HEADER}*"), lang
    pages = _all_pages(lang)
    stale = [
        (name, phrase)
        for name, text in pages.items()
        for phrase in _STALE_CHILDREN_PUBLISHED[lang]
        if _has(lang, text, phrase)
    ]
    assert not stale, (lang, stale)


# The slot-position block (remaining[5], [7]) is pinned in test_g25_docs_r4.py: round 4
# made it stateless, judged only on a stack's first Start, so the round-3 rule (a Start that
# went ahead exempts later ones) and its way out on a stack started before are gone.


# §4.3 (answer-first) says it in its restart row: a source connector that never completed its
# snapshot snapshots every selected table again (why it did not -- a failed task, or a Stop CDC
# first -- is on the card).


@pytest.mark.parametrize("lang", LANGS)
def test_a_postgres_start_after_a_stop_mid_snapshot_snapshots_again(lang: str) -> None:
    # remaining[10]: the cards promised "streamed before ... no re-load" for a stack that may
    # never have streamed; the UI now says what the start line says, and so does §4.3.
    continues = _function(_CDC_UI, "_pg_resume_continues")
    assert "completed its initial snapshot (its task failed, or CDC was stopped, before then)" in (
        continues
    )
    assert _fact(lang, _section_43(lang), "mid-snapshot"), lang


_KEEP_SOURCE_PK = {
    "06": {
        "en": 'Set it back to **Keep source PK** in Schema Conversion, then reload it. With CDC only, migrate it again with **Start over**',
        "ko": "Schema Conversion에서 **Keep source PK**로 되돌린 뒤 다시 적재하세요. CDC only라면 **Start over**로 다시 마이그레이션하세요",
        "ja": "Schema Conversion で **Keep source PK** に戻してから、テーブルをロードし直してください。CDC only では、**Start over** でもう一度移行します",
    },
    # §4.6 (answer-first) keeps the fact (the red notice names Keep source PK instead of FULL for
    # such a table); that a failed re-read keeps it, and what the notice says after an app restart
    # before the source is read again, are the notice's own bookkeeping (asserted above in code).
    "04": {
        "en": "for a table with a generated column, the notice names **Keep "
        "source PK** instead of FULL",
        "ko": "생성 컬럼이 있는 테이블에는 알림이 FULL 대신 **Keep source PK**를 안내합니다",
        "ja": "**PostgreSQL 18:** 生成列を持つテーブルでは、通知に FULL の代わりに **Keep source PK** が"
        "示されます",
    },
    "13": {
        "en": "On PostgreSQL 18, a re-keyed table with a generated column is refused. Set it "
        "back to **Keep source PK**",
        "ko": "PostgreSQL 18에서는 생성 컬럼이 있는 재키잉된 테이블이 거부됩니다. Schema Conversion에서 "
        "**Keep source PK**로 되돌리세요",
        "ja": "PostgreSQL 18 では、生成列を持つリキーされたテーブルは拒否されます。Schema Conversion で "
        "**Keep source PK** に戻してください",
    },
}
_STALE_KEEP_SOURCE_PK = {  # ch. 6 before: a reload for every migration type
    "en": "names that fix and a reload instead of FULL",
    "ko": "FULL 대신 그 해결 방법과 리로드를 알려 줌",
    "ja": "FULL の代わりにその対処法とリロードを示します",
}


@pytest.mark.parametrize("lang", LANGS)
def test_a_postgresql_18_rekeyed_table_is_told_keep_source_pk_everywhere(lang: str) -> None:
    # remaining[6] and its review: the guard for a table added after the Full Load and the CDC
    # monitor told a PostgreSQL 18 re-keyed table with a generated column to set FULL, which
    # fails its UPDATE/DELETE there; and the monitor's fix then said "reload it" on CDC only,
    # which has no Full Load step to reload from. The code is read first, through its own
    # function: Start over on CDC only, a reload otherwise.
    from dsql_migrator.ui.cdc_replica_identity_gate import keep_source_pk_fix
    from dsql_migrator.ui.data_migration._models import MigrationType

    engine = (ROOT / "src/dsql_migrator/ui/data_migration/_full_load_engine.py").read_text(
        encoding="utf-8"
    )
    assert "PG_REKEYED_FULL_REFUSED.format(" in engine
    slot = (ROOT / "src/dsql_migrator/core/cdc_pg_slot.py").read_text(encoding="utf-8")
    remedy = "_REKEYED_FULL_REFUSED_REMEDY = 'set it back to \"Keep source PK\" in Schema Conversion'"
    assert remedy in slot
    cdc_only = keep_source_pk_fix(MigrationType.CDC_ONLY)
    assert "Start over" in cdc_only and "reload" not in cdc_only
    for mtype in (MigrationType.FULL_LOAD_AND_CDC, MigrationType.FULL_LOAD_ONLY):
        assert keep_source_pk_fix(mtype).endswith("and reload it"), mtype
    # The notice's fix is the last SUCCESSFUL read's (a failed re-read carries it), and after
    # a restart, before any read, the FULL advice adds that fix for such a table.
    gate = (ROOT / "src/dsql_migrator/ui/cdc_replica_identity_gate.py").read_text(
        encoding="utf-8"
    )
    assert "def full_refused_facts(" in gate and "def _carry_full_refused(" in gate
    assert '" Until the tool reads the source again it cannot tell whether FULL is a fix "' in gate
    for chapter, phrases in _KEEP_SOURCE_PK.items():
        assert _has(lang, _page(lang, _PAGE[chapter]), phrases[lang]), (lang, chapter)
    assert not _has(lang, _page(lang, _PAGE["06"]), _STALE_KEEP_SOURCE_PK[lang]), lang


_ACTIVITY_WHOLE = {  # (the "(1/2) …" line splitting is UI plumbing and is no longer described)
    "en": "the activity log records it whole too",
    "ko": "활동 로그도 알림 전체를 기록",
    "ja": "アクティビティログも通知全体を記録",
}


@pytest.mark.parametrize("lang", LANGS)
def test_a_refused_start_is_recorded_whole_in_the_activity_log(lang: str) -> None:
    # remaining[11]: a long refusal's activity record was cut inside its fix; it is now written
    # whole, as consecutive (i/N) lines when it is longer than one log line.
    assert 'return [f"({i}/{len(lines)}) {line}"' in _function(_CDC_UI, "_activity_lines")
    assert "for line in _activity_lines(" in _function(_CDC_UI, "_start_refusal")
    # (6.2 no longer repeats that the activity log records the notice whole: the CDC step shows it)


_KEY_VALUES = {
    "en": "shows a key value only when it is an integer or a UUID. For a table whose key "
    "values it withholds, use Start over",
    "ko": "키 값은 정수나 UUID일 때만 보여 줍니다. 키 값이 표시되지 않는 테이블에는 Start over를 사용하세요",
    "ja": "キーの値が表示されるのは、整数か UUID の場合だけです。キーの値が表示されないテーブルでは、"
    "Start over を使ってください",
}
_STALE_KEY_VALUES = {
    "en": "the dead-letter queue card lists each primary key",
    "ko": "dead letter 큐 카드에 각 기본 키가 나옴",
    "ja": "dead-letter queue のカードに各主キーが表示されます",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_cdc_only_hand_repair_says_which_key_values_the_card_withholds(lang: str) -> None:
    # The sink logs a key value only when it is an integer or a UUID (Property 7), so the
    # CDC-only dead-letter card cannot point at a natural key's rows: the banner and the card
    # send such a table to Start over, and chapter 4 said the card "lists each primary key".
    # The code is read first.
    sink = " ".join(_SINK_TASK.read_text(encoding="utf-8").split())
    assert 'isSurrogate(v) ? String.valueOf(v) : "<withheld>"' in sink
    # The card's key-value text moved with the drift copy to _cdc_drift_fix.py (cdcui-8).
    monitoring = (ROOT / "src/dsql_migrator/ui/data_migration/_cdc_drift_fix.py").read_text(
        encoding="utf-8"
    )
    assert "shows a key value only when it is an integer or a " in monitoring
    cdc = _page(lang, _PAGE["04"])
    assert _has(lang, cdc, _KEY_VALUES[lang]), lang
    assert not _has(lang, cdc, _STALE_KEY_VALUES[lang]), lang


_WAY_FORWARD = {  # §5.5: the CDC-only way forward, as Cut over's runbook gives it
    "en": "shows the key's value only when that is an integer or a UUID. For a table whose key "
    "values the card withholds, use **Start over**",
    "ko": "Aurora DSQL에서 행을 직접 바로잡은 뒤 **Re-check**를 선택하세요. Dead letter 큐 카드에 각 "
    "레코드의 기본 키와 Kafka 오프셋이 나오지만, 키 값은 정수나 UUID일 때만 나옵니다. 카드가 키 값을 "
    "숨기는 테이블에는 **Start over**를 사용하세요",
    "ja": "dead-letter queue のカードには、各レコードの主キーと Kafka オフセットが表示されます。ただし、キーの"
    "値が表示されるのは、整数か UUID の場合だけです。キーの値が表示されないテーブルでは、**Start over** を"
    "使ってください",
}
_STALE_WAY_FORWARD = {
    "en": "(the dead-letter queue card lists each record's primary key and Kafka offset)",
    "ko": "(dead-letter queue 카드에 각 레코드의 기본 키와 Kafka 오프셋이 나옴)",
    "ja": "（dead-letter queue カードに各レコードの主キーと Kafka オフセットが表示されます）",
}


@pytest.mark.parametrize("lang", LANGS)
def test_the_cut_over_way_forward_says_which_key_values_the_card_withholds(lang: str) -> None:
    # §5.5 repeats Cut over's CDC-only hand repair, which said the card "lists each record's
    # primary key and Kafka offset": a natural key's value is shown as <withheld>, so such a
    # table's rows cannot be found from it, and the runbook now sends it to Start over. The
    # code is read first, through the runbook itself.
    from dsql_migrator.ui.cdc_dlq_gate import way_forward_lines
    from tests.test_cdc_dlq_gate import _cdc_only_gate, _entry

    steps = way_forward_lines(
        _cdc_only_gate({"shop.customers": _entry(kinds=["unique-conflict"])}, "shop.customers")
    )
    (repair,) = [s for s in steps if s.startswith("CDC only has no Full Load step")]
    assert "with the key's value when that is an integer or a UUID" in repair
    assert repair.endswith("For a table whose key values the card withholds, use Start over.")
    validation = _page(lang, "05-validation.md")
    assert _has(lang, validation, _WAY_FORWARD[lang]), lang
    assert not _has(lang, validation, _STALE_WAY_FORWARD[lang]), lang
