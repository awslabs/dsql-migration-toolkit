# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.594: a PostgreSQL routine's language and a trigger's TRUNCATE event are read and
graded.

* A PostgreSQL function or procedure written in a language other than SQL or PL/pgSQL
  (PL/Perl, PL/Python, PL/v8, C, ``internal``...) was graded Review needed, effort Medium,
  like a PL/pgSQL one, with advice to re-create it as it is from pg_get_functiondef(),
  though Aurora DSQL refuses ``CREATE FUNCTION`` in any other language (0A000,
  live-verified). The routine collector now reads ``pg_language.lanname`` and marks such a
  routine ``LANGUAGE <lanname> function`` / ``procedure``; ``PROC_PLPGSQL`` grades it
  Unsupported, effort Significant, with advice to rewrite it in PL/pgSQL or move it to the
  application. An aggregate or window function is graded as before (its prokind decides),
  and a routine whose language is unknown keeps the re-create-by-hand advice.
* A PostgreSQL trigger that fires on TRUNCATE (alone or with other events) was graded like
  any other trigger, "re-created as it is", though Aurora DSQL has no TRUNCATE and refuses
  such a trigger (0A000, live-verified). The trigger collector now reads the TRUNCATE bit of
  ``tgtype`` and marks it ``TRUNCATE trigger``; ``TRIGGER_UNSUPPORTED`` keeps it Review
  needed (its logic has an Aurora DSQL form) at effort Medium, with advice to put its logic
  in a statement-level DELETE trigger with the same timing. Schema Conversion's notes and
  the conversion report grade and word both alike, and the readiness score counts the
  other-language routine as Unsupported.

Doubles only: no database, no AWS.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core.assessor import (
    _PLPGSQL_GAPS,
    TRIGGER_TIMING,
    CompatibilityAssessor,
    ProcedureRule,
    TriggerRule,
    routine_finding_parts,
    routine_finding_texts,
    trigger_finding_parts,
    trigger_finding_texts,
    truncate_trigger_finding_texts,
    unsupported_routine_finding_texts,
)
from dsql_migrator.core.converter import (
    _object_reimplementation_notes,
    _object_reimplementation_warnings,
)
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    EffortLevel,
    ObjectRef,
    ObjectType,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.source_dialect.postgres import (
    _pg_collect_routines,
    _pg_collect_triggers,
)
from dsql_migrator.ui.evaluation import compute_migration_score
from tests.test_schema_conversion_report import POSTGRES, _html, _inputs, _json, _pk
from tests.test_source_dialect import _DispatchPgConnection


class _Recorder(_DispatchPgConnection):
    """The dispatch double, also keeping each statement's SQL (whitespace folded)."""

    def __init__(self, handlers: dict) -> None:
        super().__init__(handlers)
        self.seen: list[str] = []

    def execute(self, statement, parameters=None):  # noqa: ANN001, ANN201
        self.seen.append(" ".join(str(statement).split()))
        return super().execute(statement, parameters)


def _routines(rows: list[dict]) -> list[ObjectRef]:
    return _pg_collect_routines(_DispatchPgConnection({"pg_proc": lambda _p: rows}), "app")


def _triggers(rows: list[dict]) -> list[ObjectRef]:
    return _pg_collect_triggers(_DispatchPgConnection({"pg_trigger": lambda _p: rows}), "app")


def _table() -> TableDef:
    return TableDef(
        name="app.orders",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
        primary_key=["id"],
    )


def _pg_items(inventory: SourceInventory) -> dict:
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(inventory)
    return {item.object_name: item for item in report.items}


# ---------------------------------------------------------------------------------------
# (a)-(c) The collectors
# ---------------------------------------------------------------------------------------


def test_the_routine_collector_reads_each_routines_language() -> None:
    """(a) FAILS WITHOUT THE FIX: the query read prokind only."""
    conn = _Recorder({})
    _pg_collect_routines(conn, "app")
    (sql,) = conn.seen
    assert "pg_language" in sql and "l.oid = p.prolang" in sql and "l.lanname" in sql, sql
    # A LEFT JOIN placed before WHERE: a routine whose language row is missing is still
    # listed, and the extension filter and the ordering stay where they were.
    assert "LEFT JOIN pg_language l ON l.oid = p.prolang WHERE" in sql, sql
    assert sql.endswith("ORDER BY p.proname, 1"), sql
    assert "pg_depend" in sql and "deptype = 'e'" in sql and "d.objid = p.oid" in sql, sql


@pytest.mark.parametrize(
    ("kind", "language", "expected", "object_type"),
    [
        ("f", "plperl", "LANGUAGE plperl function", ObjectType.FUNCTION),
        ("p", "plpython3u", "LANGUAGE plpython3u procedure", ObjectType.PROCEDURE),
        ("f", "c", "LANGUAGE c function", ObjectType.FUNCTION),
        ("f", "internal", "LANGUAGE internal function", ObjectType.FUNCTION),
        ("f", "plv8", "LANGUAGE plv8 function", ObjectType.FUNCTION),
        ("f", "sql", None, ObjectType.FUNCTION),
        ("f", "plpgsql", None, ObjectType.FUNCTION),
        ("p", "plpgsql", None, ObjectType.PROCEDURE),
        # The prokind decides first: an aggregate's prolang is internal, a window
        # function's usually c, and each keeps its own label.
        ("a", "internal", "aggregate", ObjectType.FUNCTION),
        ("w", "c", "window function", ObjectType.FUNCTION),
    ],
)
def test_a_routine_in_another_language_is_marked_with_its_language(
    kind: str, language: str, expected: "str | None", object_type: ObjectType
) -> None:
    """(b) FAILS WITHOUT THE FIX for the other-language rows (they came back None)."""
    (ref,) = _routines([{"name": "r()", "kind": kind, "language": language}])
    assert ref.object_type is object_type
    assert ref.unsupported_kind == expected


def test_a_routine_whose_language_is_unknown_is_never_marked() -> None:
    """(b) A missing or NULL language (the LEFT JOIN found no row) keeps the routine
    re-creatable: an unknown is never over-graded."""
    refs = _routines([
        {"name": "f_missing()", "kind": "f"},
        {"name": "f_null()", "kind": "f", "language": None},
        {"name": "p_null()", "kind": "p", "language": None},
    ])
    assert [r.unsupported_kind for r in refs] == [None, None, None]


def test_the_trigger_collector_reads_the_truncate_bit() -> None:
    """(c) FAILS WITHOUT THE FIX: the query read the name only, so a TRUNCATE trigger was
    indistinguishable from any other."""
    conn = _Recorder({"pg_trigger": lambda _p: [
        {"name": "orders.orders_trunc", "on_truncate": True},
        {"name": "orders.audit_ins", "on_truncate": False},
        {"name": "orders.audit_upd"},
    ]})
    refs = _pg_collect_triggers(conn, "app")
    (sql,) = conn.seen
    assert "(t.tgtype::int & 32) <> 0 AS on_truncate" in sql, sql
    assert sql.endswith("ORDER BY c.relname, t.tgname"), sql
    assert {r.name: r.unsupported_kind for r in refs} == {
        "orders.orders_trunc": "TRUNCATE trigger",
        "orders.audit_ins": None,
        "orders.audit_upd": None,
    }
    assert all(r.object_type is ObjectType.TRIGGER for r in refs)


def test_an_object_ref_with_a_new_label_round_trips() -> None:
    """(r) The labels ride the existing field: a marked ref round-trips, and a plain one
    still dumps without the key (so an older build still loads it)."""
    for label in ("TRUNCATE trigger", "LANGUAGE plperl function"):
        ref = ObjectRef(name="x", object_type=ObjectType.TRIGGER, unsupported_kind=label)
        assert ObjectRef.model_validate(ref.model_dump()) == ref
        assert ObjectRef.model_validate_json(ref.model_dump_json()) == ref
    plain = ObjectRef(name="x", object_type=ObjectType.TRIGGER)
    assert "unsupported_kind" not in plain.model_dump()
    assert "unsupported_kind" not in plain.model_dump_json()


# ---------------------------------------------------------------------------------------
# (e)-(i) Evaluation
# ---------------------------------------------------------------------------------------


def test_a_routine_in_another_language_is_unsupported_naming_its_language() -> None:
    """(e) FAILS WITHOUT THE FIX: the PL/Perl function was MANUAL / MEDIUM, "re-created as
    it is" from pg_get_functiondef()."""
    routines = _routines([
        {"name": "audit_perl()", "kind": "f", "language": "plperl"},
        {"name": "sync_py()", "kind": "p", "language": "plpython3u"},
        {"name": "calc_total(integer)", "kind": "f", "language": "plpgsql"},
    ])
    by_name = _pg_items(SourceInventory(routines=routines))
    perl = by_name["audit_perl()"]
    assert perl.rule_id == "PROC_PLPGSQL"
    assert (perl.classification, perl.effort) == (
        Classification.UNSUPPORTED,
        EffortLevel.SIGNIFICANT,
    )
    assert perl.risk.startswith("This LANGUAGE plperl function has no Aurora DSQL form")
    assert "LANGUAGE sql and LANGUAGE plpgsql" in perl.risk
    assert "aggregates or window functions" not in perl.risk
    for absent in ("pg_get_functiondef", "re-created as it is"):
        assert absent not in perl.risk + perl.recommendation
    assert _PLPGSQL_GAPS in perl.recommendation and "PL/pgSQL" in perl.recommendation
    assert "moves to the application" in perl.recommendation
    python = by_name["sync_py()"]
    assert python.kind == "PROCEDURE"
    assert python.classification is Classification.UNSUPPORTED
    assert python.risk.startswith("This LANGUAGE plpython3u procedure has no Aurora DSQL form")
    # A PL/pgSQL one is still re-created by hand, and no longer told about other languages.
    plpgsql = by_name["calc_total(integer)"]
    assert (plpgsql.classification, plpgsql.effort) == (
        Classification.MANUAL,
        EffortLevel.MEDIUM,
    )
    assert "pg_get_functiondef()" in plpgsql.recommendation
    assert "another language" not in plpgsql.recommendation
    assert "PL/Python" not in plpgsql.recommendation


def test_unsupported_routine_texts_keep_the_aggregate_and_window_wording() -> None:
    """(f) The language texts are chosen by the label's prefix only."""
    for kind in ("aggregate", "window function"):
        risk, recommendation = unsupported_routine_finding_texts(kind)
        assert risk == (
            f"This {kind} has no Aurora DSQL form: Aurora DSQL has no user-defined "
            "aggregates or window functions."
        )
        assert "in a query" in recommendation


def test_a_truncate_trigger_is_review_needed_with_delete_trigger_advice() -> None:
    """(g) FAILS WITHOUT THE FIX: it was MANUAL / SIMPLE, "re-created as it is" from
    pg_get_triggerdef(). Still MANUAL (its logic has an Aurora DSQL form), effort MEDIUM,
    and not counted as Unsupported."""
    triggers = _triggers([
        {"name": "orders.orders_trunc", "on_truncate": True},
        {"name": "orders.audit_ins", "on_truncate": False},
    ])
    by_name = _pg_items(SourceInventory(tables=[_table()], triggers=[
        t.model_copy(update={"name": f"app.{t.name}"}) for t in triggers
    ]))
    trunc = by_name["app.orders.orders_trunc"]
    assert trunc.rule_id == "TRIGGER_UNSUPPORTED"
    assert (trunc.classification, trunc.effort) == (Classification.MANUAL, EffortLevel.MEDIUM)
    assert "TRUNCATE" in trunc.risk and "refuses a TRUNCATE trigger" in trunc.risk
    for present in ("statement-level DELETE trigger", "3,000", "OR TRUNCATE", TRIGGER_TIMING):
        assert present in trunc.recommendation, present
    assert "pg_get_triggerdef" not in trunc.risk + trunc.recommendation
    assert "re-created as it is" not in trunc.risk
    plain = by_name["app.orders.audit_ins"]
    assert (plain.classification, plain.effort) == (Classification.MANUAL, EffortLevel.SIMPLE)
    assert "pg_get_triggerdef()" in plain.recommendation
    # The plain trigger's advice: rewrite an Unsupported trigger function first; the old
    # "A TRUNCATE trigger, or one whose function is not PL/pgSQL, ..." sentence is gone.
    assert "rewrite that function in PL/pgSQL first" in plain.recommendation
    assert "TRUNCATE" not in plain.recommendation
    assert "one whose function is not PL/pgSQL" not in plain.recommendation


def test_a_truncate_trigger_is_told_its_delete_trigger_fires_on_every_delete() -> None:
    """Step 16 review follow-up. FAILS WITHOUT THE FIX: the advice named two differences of
    the statement-level DELETE trigger (once per batch; row-level DELETE triggers fire) but
    not the biggest one: it fires on every DELETE, including the application's ordinary
    deletes, which TRUNCATE never covered. A ``BEFORE TRUNCATE`` guard that raises, moved to
    ``BEFORE DELETE``, would refuse every DELETE (Aurora DSQL has no TRUNCATE, so it needs no
    replacement at all). Read by the real collector, graded by the real assessor."""
    (trigger,) = _triggers([{"name": "audit_log.no_wipe", "on_truncate": True}])
    by_name = _pg_items(SourceInventory(tables=[_table()], triggers=[
        trigger.model_copy(update={"name": f"app.{trigger.name}"})
    ]))
    recommendation = by_name["app.audit_log.no_wipe"].recommendation
    assert recommendation.startswith(
        "A trigger that only refuses TRUNCATE needs no replacement: Aurora DSQL has no "
        "TRUNCATE to refuse. Otherwise, "
    )
    assert (
        "The trigger also fires on every other DELETE, not only on the deletes that empty "
        "the table in place of TRUNCATE: make its logic act only on those (an AFTER trigger "
        "can check that the table is now empty), or run that logic from the application "
        "where it empties the table. "
    ) in recommendation
    # TRIGGER_TIMING's "Create it" still follows a sentence about the DELETE trigger.
    assert recommendation.endswith("the table. " + TRIGGER_TIMING)
    # The same words reach Schema Conversion's note on it and the conversion report.
    assert truncate_trigger_finding_texts()[1] == recommendation


def test_a_plain_pg_trigger_covers_a_trigger_function_the_tool_never_lists() -> None:
    """Step 15 review follow-up. FAILS WITHOUT THE FIX: the routine collector leaves out an
    extension's functions (lo_manage, moddatetime...) and reads only the swept schemas, so a
    trigger that EXECUTEs such a function has no graded function beside it, yet was told
    only to re-create itself after its trigger function, "which is listed with the
    functions". The advice now says that an unlisted trigger function does not exist on
    Aurora DSQL either, and what to do -- in Evaluation, and so in Schema Conversion's note
    and the report, which share the texts."""
    (trigger,) = _triggers([{"name": "docs.docs_lo", "on_truncate": False}])
    inventory = SourceInventory(
        tables=[_table()],
        triggers=[trigger.model_copy(update={"name": "app.docs.docs_lo"})],
        extensions=["lo"],
    )
    item = _pg_items(inventory)["app.docs.docs_lo"]
    assert (item.classification, item.effort) == (Classification.MANUAL, EffortLevel.SIMPLE)
    # Final review follow-up: PostgreSQL's built-in trigger functions (pg_catalog, which the
    # collector never reads) exist on Aurora DSQL (live, 2026-12-19:
    # suppress_redundant_updates_trigger and tsvector_update_trigger), so the advice no
    # longer says that every unlisted trigger function is missing there.
    hedge = (
        "PostgreSQL's built-in trigger functions, such as "
        "suppress_redundant_updates_trigger(), exist on Aurora DSQL. Any other that is not "
        "listed (an extension's function, or one in a schema outside this migration) does "
        "not exist there: write it in PL/pgSQL and create it first, or move that logic to "
        "the application."
    )
    assert hedge in item.recommendation
    assert "If it is not listed" not in item.recommendation
    # It follows the Unsupported-language sentence and precedes the timing advice.
    rec = item.recommendation
    assert rec.index("rewrite that function in PL/pgSQL first") < rec.index(hedge)
    assert rec.index(hedge) < rec.index(TRIGGER_TIMING)
    # Schema Conversion's note carries the same advice.
    notes = {
        name: (classification, why, action)
        for name, classification, why, action in _object_reimplementation_notes(
            inventory, is_postgres=True
        )
    }
    assert hedge in notes["app.docs.docs_lo"][2]
    # A MySQL trigger's advice is untouched, and a TRUNCATE trigger keeps its own texts.
    assert "is not listed" not in " ".join(trigger_finding_texts(is_postgres=False))
    assert "is not listed" not in " ".join(truncate_trigger_finding_texts())


def test_trigger_finding_parts_pick_the_texts_by_the_mark() -> None:
    marked = ObjectRef(name="t.x", object_type=ObjectType.TRIGGER,
                       unsupported_kind="TRUNCATE trigger")
    plain = ObjectRef(name="t.y", object_type=ObjectType.TRIGGER)
    assert trigger_finding_parts(marked, is_postgres=True) == (
        Classification.MANUAL, *truncate_trigger_finding_texts(),
    )
    for is_postgres in (True, False):
        assert trigger_finding_parts(plain, is_postgres=is_postgres) == (
            Classification.MANUAL, *trigger_finding_texts(is_postgres=is_postgres),
        )


def test_mysql_trigger_and_routine_findings_are_unchanged() -> None:
    """(h) The MySQL collectors set no label, and the MySQL texts and grades stay."""
    inventory = SourceInventory(
        triggers=[ObjectRef(name="shop.trg", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="shop.sp", object_type=ObjectType.PROCEDURE)],
    )
    (trigger,) = TriggerRule(is_postgres=False).evaluate(inventory)
    assert (trigger.classification, trigger.effort) == (Classification.MANUAL, EffortLevel.MEDIUM)
    assert (trigger.risk, trigger.recommendation) == trigger_finding_texts(is_postgres=False)
    assert "TRUNCATE" not in trigger.risk + trigger.recommendation
    assert "Rewrite its body as a PL/pgSQL function that RETURNS trigger" in trigger.recommendation
    (routine,) = ProcedureRule(is_postgres=False).evaluate(inventory)
    assert (routine.classification, routine.effort) == (
        Classification.MANUAL,
        EffortLevel.SIGNIFICANT,
    )
    assert (routine.risk, routine.recommendation) == routine_finding_texts(
        "stored procedure", is_postgres=False
    )
    assert "written in MySQL's procedural SQL" in routine.risk


def test_the_readiness_score_counts_a_routine_in_another_language_as_unsupported() -> None:
    """(i) FAILS WITHOUT THE FIX: the PL/Python function was MANUAL / MEDIUM, so a
    one-table database read "Low effort" (79) with nothing Unsupported."""
    routines = _routines([{"name": "score(integer)", "kind": "f", "language": "plpython3u"}])
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[_table()], routines=routines)
    )
    score = compute_migration_score(report)
    assert score is not None
    assert (score.unsupported, score.manual, score.auto) == (1, 0, 1)
    assert score.score == 50


# ---------------------------------------------------------------------------------------
# (j)-(k) Schema Conversion's notes and the conversion report
# ---------------------------------------------------------------------------------------


def _marked_inventory() -> SourceInventory:
    return SourceInventory(
        tables=[TableDef(name="app.t", columns=[_pk()], primary_key=["id"])],
        triggers=[ObjectRef(name="app.t.t_trunc", object_type=ObjectType.TRIGGER,
                            unsupported_kind="TRUNCATE trigger")],
        routines=[ObjectRef(name="app.audit_perl()", object_type=ObjectType.FUNCTION,
                            unsupported_kind="LANGUAGE plperl function")],
    )


def test_schema_conversion_notes_grade_and_word_them_as_evaluation() -> None:
    """(j) FAILS WITHOUT THE FIX: the note on a TRUNCATE trigger said "re-create it as it
    is" while Evaluation (with the fix) told it to become a DELETE trigger."""
    inventory = _marked_inventory()
    by_name = _pg_items(inventory)
    notes = {n[0]: n[1:] for n in _object_reimplementation_notes(inventory, is_postgres=True)}
    warnings = {
        w.object_name: w
        for w in _object_reimplementation_warnings(inventory, is_postgres=True)
    }
    for name, grade in (("app.t.t_trunc", Classification.MANUAL),
                        ("app.audit_perl()", Classification.UNSUPPORTED)):
        item = by_name[name]
        assert item.classification is grade
        assert notes[name] == (grade, item.risk, item.recommendation)
        assert warnings[name].classification is grade
        assert warnings[name].message == f"{item.risk} {item.recommendation}"
    assert notes["app.t.t_trunc"][1:] == truncate_trigger_finding_texts()
    assert notes["app.audit_perl()"][1:] == unsupported_routine_finding_texts(
        "LANGUAGE plperl function"
    )


def test_the_conversion_report_grades_them_and_only_the_routine_blocks() -> None:
    """(k) FAILS WITHOUT THE FIX: both records were MANUAL with the re-create advice, so the
    other-language routine did not block. The TRUNCATE trigger is Review needed (amber), the
    routine Unsupported (red)."""
    inventory = _marked_inventory()
    report = _json(_inputs(inventory, POSTGRES, scope=[]))
    by_name = {i["name"]: i for i in report["not_migrated"]}
    trigger, routine = by_name["app.t.t_trunc"], by_name["app.audit_perl()"]
    assert trigger["classification"] == "MANUAL"
    assert (trigger["reason"], trigger["action"]) == truncate_trigger_finding_texts()
    assert routine["classification"] == "UNSUPPORTED"
    assert (routine["reason"], routine["action"]) == unsupported_routine_finding_texts(
        "LANGUAGE plperl function"
    )
    tile = re.compile(r'<div class="tile tile-(\w+)"><b>([\d,]+)</b>objects needing attention')
    trigger_only = SourceInventory(tables=inventory.tables, triggers=inventory.triggers)
    (only,) = tile.findall(_html(_inputs(trigger_only, POSTGRES)))
    assert only == ("warn", "1")
    (both,) = tile.findall(_html(_inputs(inventory, POSTGRES)))
    assert both == ("bad", "2")


def test_routine_finding_parts_grade_a_language_label_unsupported() -> None:
    ref = ObjectRef(name="f()", object_type=ObjectType.FUNCTION,
                    unsupported_kind="LANGUAGE c function")
    assert routine_finding_parts(ref, is_postgres=True) == (
        Classification.UNSUPPORTED, *unsupported_routine_finding_texts("LANGUAGE c function"),
    )


# ---------------------------------------------------------------------------------------
# The manual (en, ko, ja): chapter 2 section 2.4, chapter 6 section 6.1 (FAQ Q20 is pinned
# in test_manual_trigger_timing_followup)
# ---------------------------------------------------------------------------------------

_LANGUAGES = ("en", "ko", "ja")
_MANUAL = Path(__file__).resolve().parents[1] / "docs" / "manual"
_POSTGRES_ONLY = {"en": "#### PostgreSQL only", "ko": "#### PostgreSQL 전용",
                  "ja": "#### PostgreSQL のみ"}
# Chapter 2's PostgreSQL Blocks row, which names the other-language routine.
_LANGUAGE_ROW = {
    "en": "| A routine in a language other than SQL or PL/pgSQL (`PROC_PLPGSQL`) |",
    "ko": "| SQL이나 PL/pgSQL이 아닌 언어로 작성한 루틴(`PROC_PLPGSQL`) |",
    "ja": "| SQL と PL/pgSQL 以外の言語で書かれたルーチン (`PROC_PLPGSQL`) |",
}
# Chapter 2's PostgreSQL row for a TRUNCATE trigger (Review needed, as Evaluation grades it).
_OWN_SECTION = {"en": "#### Triggers and routines", "ko": "#### 트리거와 루틴",
                "ja": "#### トリガーとルーチン"}
_TRUNCATE_ROW = {
    "en": "**A PostgreSQL trigger that fires on `TRUNCATE`.**",
    "ko": "**`TRUNCATE` 때 실행되는 PostgreSQL 트리거.**",
    "ja": "**`TRUNCATE` で起動する PostgreSQL のトリガー。**",
}
_CUT_OVER = {"en": "at cut over for a CDC migration", "ko": "cut over 시점에",
             "ja": "CDC を使う移行では切り替え時"}
# The TRUNCATE trigger row's caveats (step 16 review follow-up): a DELETE trigger fires on
# every DELETE, so it acts only on the deletes that empty the table; a trigger that only
# refuses TRUNCATE needs no replacement.
_EVERY_DELETE = {
    "en": "The trigger fires on every other `DELETE` too. Make its logic act only on the "
    "deletes that empty the table",
    "ko": "이 트리거는 다른 모든 `DELETE`에서도 실행됩니다. 테이블을 비우는 삭제에서만 로직이 "
    "동작하게 하세요.",
    "ja": "トリガーは、ほかのすべての `DELETE` でも起動します。テーブルを空にする削除のときだけ"
    "ロジックが動くようにしてください。",
}
_ONLY_REFUSES = {
    "en": "If the trigger only refuses `TRUNCATE`, it needs no replacement.",
    "ko": "트리거가 `TRUNCATE`를 막기만 한다면 대신할 것이 필요 없습니다.",
    "ja": "`TRUNCATE` を拒否するだけのトリガーは、作り直す必要はありません。",
}
# Chapter 6's sentence on a TRUNCATE trigger, in the Review needed triggers row.
_LIMITS_EVERY_DELETE = {
    "en": 'A `DELETE` trigger fires on every `DELETE`',
    "ko": "`DELETE` 트리거는 모든 `DELETE`에서 실행되므로, 테이블을 비우는 삭제에서만 동작하게 하세요",
    "ja": "`DELETE` トリガーはすべての `DELETE` で起動します。そのため、テーブルを空にする削除のときだけ処理を行うように",
}
# Chapter 6's Blocks row, first cell.
_LIMITS_LANGUAGE = {
    "en": 'no functions or procedures in a language other than SQL or PL/pgSQL',
    "ko": "SQL이나 PL/pgSQL이 아닌 언어로 작성한 함수와 프로시저도 없습니다",
    "ja": "SQL と PL/pgSQL 以外の言語で書かれた関数とプロシージャも使えない",
}


def _manual_chapter(language: str, name: str) -> str:
    return " ".join((_MANUAL / language / name).read_text(encoding="utf-8").split())


def _under(section: str, unsupported: str, review: str) -> tuple[str, str]:
    """``section``'s text under its Unsupported label, and under its Review needed one."""
    after = section.split(unsupported, 1)[1]
    return after.split(review, 1)[0], after.split(review, 1)[1]


def test_the_grades_the_manual_rows_follow() -> None:
    """The facts the rows below are pinned to: Aurora DSQL's routine languages, an
    other-language routine Unsupported, a TRUNCATE trigger Review needed."""
    from dsql_migrator.core.source_dialect.postgres import _DSQL_ROUTINE_LANGUAGES

    assert _DSQL_ROUTINE_LANGUAGES == frozenset({"sql", "plpgsql"})
    (routine,) = _routines([{"name": "f()", "kind": "f", "language": "plperl"}])
    assert routine_finding_parts(routine, is_postgres=True)[0] is Classification.UNSUPPORTED
    (trigger,) = _triggers([{"name": "t.x", "on_truncate": True}])
    classification, _risk, recommendation = trigger_finding_parts(trigger, is_postgres=True)
    assert classification is Classification.MANUAL
    assert "statement-level DELETE trigger" in recommendation


@pytest.mark.parametrize("language", _LANGUAGES)
def test_the_findings_reference_names_both(language: str) -> None:
    """FAILS WITHOUT THE FIX: section 2.4 named only an aggregate or window function under
    PROC_PLPGSQL, and had no row for a TRUNCATE trigger. The TRUNCATE trigger's row sits
    under Review needed, not Blocks the migration, as Evaluation grades it."""
    from dsql_migrator.core.batched_import import MAX_BATCH_ROWS

    chapter = _manual_chapter(language, "02-evaluation-and-schema-conversion.md")
    postgres = chapter.split("## 2.4", 1)[1].split(_POSTGRES_ONLY[language], 1)[1]
    postgres = postgres.split("#### ", 1)[0]
    blocks, review = _under(postgres, "(Unsupported)", "(Review needed)")
    assert _LANGUAGE_ROW[language] in blocks, language
    assert "PL/Perl" in blocks and "PL/Python" in blocks, language
    assert "TRUNCATE" not in blocks, language
    if language in _OWN_SECTION:  # its own section, after the tables
        review = chapter.split(_OWN_SECTION[language], 1)[1].split("#### ", 1)[0]
    assert _TRUNCATE_ROW[language] in review, language
    row = review.split(_TRUNCATE_ROW[language], 1)[1].split(" | | ", 1)[0]
    for present in ("`FOR EACH STATEMENT`", "`OR TRUNCATE`", f"{MAX_BATCH_ROWS:,}",
                    _CUT_OVER[language]):
        assert present in row, (language, present)


@pytest.mark.parametrize("language", _LANGUAGES)
def test_the_truncate_trigger_row_says_a_delete_trigger_fires_on_every_delete(
    language: str,
) -> None:
    """Step 16 review follow-up. FAILS WITHOUT THE FIX: section 2.4's TRUNCATE trigger row
    named only two differences of the DELETE trigger (once per batch; row-level DELETE
    triggers fire), not that it fires on every DELETE, and never said a trigger that only
    refuses TRUNCATE needs no replacement. Section 6.1's sentence names the first too."""
    chapter = _manual_chapter(language, "02-evaluation-and-schema-conversion.md")
    postgres = chapter.split("## 2.4", 1)[1].split(_POSTGRES_ONLY[language], 1)[1]
    _blocks, review = _under(postgres.split("#### ", 1)[0], "(Unsupported)",
                             "(Review needed)")
    if language in _OWN_SECTION:
        review = chapter.split(_OWN_SECTION[language], 1)[1].split("#### ", 1)[0]
    row = review.split(_TRUNCATE_ROW[language], 1)[1].split(" | | ", 1)[0]
    assert _EVERY_DELETE[language] in row, language
    assert _ONLY_REFUSES[language] in row, language
    # Evaluation's own words carry both (the facts the row is pinned to).
    recommendation = truncate_trigger_finding_texts()[1]
    assert "fires on every other DELETE" in recommendation
    assert "A trigger that only refuses TRUNCATE needs no replacement" in recommendation

    limits = _manual_chapter(language, "06-limitations.md")
    limits = limits.split("## 6.1", 1)[1].split("## 6.2", 1)[0]
    _blocks, review = _under(limits, "(**Unsupported**)", "(**Review needed**)")
    (triggers,) = [r for r in review.split(" | | ") if "`TRIGGER_UNSUPPORTED`" in r]
    assert _LIMITS_EVERY_DELETE[language] in limits, language


@pytest.mark.parametrize("language", _LANGUAGES)
def test_the_feature_limits_name_both(language: str) -> None:
    """FAILS WITHOUT THE FIX: section 6.1 named no other-language routine and no TRUNCATE
    trigger. The routine joins the Blocks row with PROC_PLPGSQL; the TRUNCATE trigger is a
    sentence of the Review needed triggers row."""
    limits = _manual_chapter(language, "06-limitations.md")
    limits = limits.split("## 6.1", 1)[1].split("## 6.2", 1)[0]
    blocks, review = _under(limits, "(**Unsupported**)", "(**Review needed**)")
    (row,) = [r for r in blocks.split(" | | ") if "`PROC_PLPGSQL`" in r]
    assert _LIMITS_LANGUAGE[language] in row, language
    assert "TRUNCATE" not in blocks, language
    (triggers,) = [r for r in review.split(" | | ") if "`TRIGGER_UNSUPPORTED`" in r]
    assert "`TRUNCATE`" in triggers and "`DELETE`" in triggers, language
