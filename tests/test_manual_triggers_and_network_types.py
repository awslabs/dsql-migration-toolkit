# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The manual (en, ko, ja) says what 0.1.592 changed about triggers, routines and network
types, as the code decides it.

* Aurora DSQL supports triggers and PL/pgSQL functions and procedures, so Evaluation grades
  ``TRIGGER_UNSUPPORTED`` and ``PROC_PLPGSQL`` Review needed (the tool still does not migrate
  them), while ``EVENT_UNSUPPORTED`` and a PostgreSQL aggregate or window function stay
  Unsupported. The manual's findings reference (chapter 2, section 2.4) and its feature
  limits (chapter 6, section 6.1) listed all three under Blocks the migration, and told the
  reader to move the logic into the application.
* A trigger on the target while Full Load or CDC writes does again what the copied rows
  already hold, so chapter 4's table of what the sink does gains a row that says when to
  re-create one; it is created by hand and a Drop & reload drops it.
* Schema Conversion keeps inet, cidr, macaddr and macaddr8 as themselves, and only a sink
  plugin of at least ``NETWORK_TYPE_MIN_PLUGIN_VERSION`` streams them: chapters 4 and 6 say
  so, quoting the header the Start CDC section shows. The stand-in lists in chapters 0, 6,
  8, 11 and the manual's index no longer send network types to ``text``.

Fact pins: the grades come from the rules themselves, the version, the type names and the
header from the CDC gate, and the row limit from the batched loader.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core.assessor import EventRule, ProcedureRule, TriggerRule
from dsql_migrator.core.models import (
    Classification,
    ObjectRef,
    ObjectType,
    SourceInventory,
)

LANGUAGES = ("en", "ko", "ja")
_MANUAL = Path(__file__).resolve().parents[1] / "docs" / "manual"

# Chapter 2's per-engine blocks of the findings reference, by language.
_BOTH_ENGINES = {"en": "#### Both engines", "ko": "#### 두 엔진 공통", "ja": "#### 両方のエンジン"}
_POSTGRES_ONLY = {
    "en": "#### PostgreSQL only",
    "ko": "#### PostgreSQL 전용",
    "ja": "#### PostgreSQL のみ",
}
# Chapter 6's PostgreSQL bullets, by language.
_PG_SPECIFICS = {
    "en": "### PostgreSQL specifics",
    "ko": "### PostgreSQL 관련 사항",
    "ja": "### PostgreSQL 固有の事項",
}
# The word each language uses for the network types, which used to sit in the stand-in
# lists ("geometric, network, enum -> text").
_NETWORK_WORD = {"en": "network", "ko": "네트워크", "ja": "ネットワーク"}


def _flat(text: str) -> str:
    """``text`` with its line wrapping undone, so a phrase can be found across lines."""
    return " ".join(text.split())


def _chapter(language: str, name: str) -> str:
    return _flat((_MANUAL / language / name).read_text(encoding="utf-8"))


def _grades() -> dict[str, set[Classification]]:
    """Each rule id's classification on both engines, from the rules themselves."""
    inventory = SourceInventory(
        triggers=[ObjectRef(name="trg", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="fn", object_type=ObjectType.FUNCTION)],
        events=[ObjectRef(name="ev", object_type=ObjectType.EVENT)],
    )
    grades: dict[str, set[Classification]] = {}
    rules = [EventRule()]
    for is_postgres in (False, True):
        rules += [TriggerRule(is_postgres=is_postgres), ProcedureRule(is_postgres=is_postgres)]
    for rule in rules:
        for finding in rule.evaluate(inventory):
            grades.setdefault(finding.rule_id, set()).add(finding.classification)
    return grades


def _aggregate_grade() -> Classification:
    inventory = SourceInventory(
        routines=[
            ObjectRef(
                name="app.agg(integer)",
                object_type=ObjectType.FUNCTION,
                unsupported_kind="aggregate",
            )
        ]
    )
    (finding,) = ProcedureRule(is_postgres=True).evaluate(inventory)
    assert finding.rule_id == "PROC_PLPGSQL"
    return finding.classification


def _blocks_and_review(section: str, unsupported: str, review: str) -> tuple[str, str]:
    """The text of ``section`` under its Unsupported label, and under its Review needed one."""
    assert unsupported in section and review in section
    after = section.split(unsupported, 1)[1]
    return after.split(review, 1)[0], after.split(review, 1)[1]


def test_the_rules_grade_triggers_and_routines_review_needed_and_events_unsupported() -> None:
    """The facts the manual is pinned to below."""
    grades = _grades()
    assert grades["TRIGGER_UNSUPPORTED"] == {Classification.MANUAL}
    assert grades["PROC_PLPGSQL"] == {Classification.MANUAL}
    assert grades["EVENT_UNSUPPORTED"] == {Classification.UNSUPPORTED}
    assert _aggregate_grade() is Classification.UNSUPPORTED


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_findings_reference_files_triggers_and_routines_under_review_needed(
    language: str,
) -> None:
    grades = _grades()
    chapter = _chapter(language, "02-evaluation-and-schema-conversion.md")
    reference = chapter.split("## 2.4", 1)[1]
    both = reference.split(_BOTH_ENGINES[language], 1)[1].split("#### ", 1)[0]
    blocks, review = _blocks_and_review(both, "(Unsupported)", "(Review needed)")
    for rule_id, classes in grades.items():
        (grade,) = classes
        listed = blocks if grade is Classification.UNSUPPORTED else review
        other = review if grade is Classification.UNSUPPORTED else blocks
        assert f"`{rule_id}`" in listed, (language, rule_id)
        assert f"`{rule_id}`" not in other, (language, rule_id)
    # A PostgreSQL aggregate or window function is the one routine still Unsupported.
    assert _aggregate_grade() is Classification.UNSUPPORTED
    postgres = reference.split(_POSTGRES_ONLY[language], 1)[1].split("#### ", 1)[0]
    pg_blocks, _ = _blocks_and_review(postgres, "(Unsupported)", "(Review needed)")
    assert "(`PROC_PLPGSQL`)" in pg_blocks, language
    # Evaluation's class table and "How to use the report" no longer call a trigger or a
    # routine Unsupported: step 1 (Unsupported) is about events, step 2 (Review needed)
    # says to re-create triggers and routines.
    classes_table = chapter.split("| **Unsupported** (`UNSUPPORTED`) |", 1)[1].split(" |", 1)[0]
    trigger_word = {"en": "trigger", "ko": "트리거", "ja": "トリガー"}[language]
    assert trigger_word not in classes_table.lower(), (language, classes_table)
    heading = {
        "en": "### How to use the report",
        "ko": "### 리포트 활용법",
        "ja": "### レポートの活用方法",
    }[language]
    steps = chapter.split(heading, 1)[1].split(" > ", 1)[0]
    step1 = steps.split(" 1. ", 1)[1].split(" 2. ", 1)[0]
    step2 = steps.split(" 2. ", 1)[1].split(" 3. ", 1)[0]
    assert "UNSUPPORTED" in step1 and "MANUAL" in step2, (language, steps)
    assert trigger_word not in step1.lower(), (language, step1)
    assert trigger_word in step2.lower(), (language, step2)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_feature_limits_file_triggers_and_routines_under_review_needed(
    language: str,
) -> None:
    grades = _grades()
    limits = _chapter(language, "06-limitations.md").split("## 6.1", 1)[1].split("## 6.2", 1)[0]
    blocks, review = _blocks_and_review(limits, "(**Unsupported**)", "(**Review needed**)")
    for rule_id, classes in grades.items():
        (grade,) = classes
        listed = blocks if grade is Classification.UNSUPPORTED else review
        assert f"`{rule_id}`" in listed, (language, rule_id)
    assert "`TRIGGER_UNSUPPORTED`" not in blocks, language
    assert "`EVENT_UNSUPPORTED`" not in review, language
    # PROC_PLPGSQL sits under Blocks only for the routines that stay Unsupported: a
    # PostgreSQL aggregate or window function.
    assert _aggregate_grade() is Classification.UNSUPPORTED
    aggregate = {"en": "aggregate", "ko": "집계", "ja": "集約"}[language]
    rows = [row for row in blocks.split(" | | ") if "`PROC_PLPGSQL`" in row]
    assert rows and all(aggregate in row for row in rows), (language, rows)


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_sink_table_says_when_to_re_create_a_trigger(language: str) -> None:
    from dsql_migrator.core.batched_import import MAX_BATCH_ROWS

    sink = _chapter(language, "04-cdc-and-dsql-constraints.md").split("## 4.4", 1)[1]
    sink = sink.split("## 4.5", 1)[0]
    (row,) = [r for r in sink.split(" | **")[1:] if "DISABLE TRIGGER" in r]
    assert "ENABLE TRIGGER" in row, (language, row)
    assert "**Drop & reload**" in row and "Replace" in row, (language, row)
    assert f"{MAX_BATCH_ROWS:,}" in row, (language, row)


@pytest.mark.parametrize("language", LANGUAGES)
def test_chapters_4_and_6_say_which_cdc_infrastructure_streams_network_columns(
    language: str,
) -> None:
    from dsql_migrator.core.cdc import NETWORK_COLUMN_TYPES, NETWORK_TYPE_MIN_PLUGIN_VERSION
    from dsql_migrator.ui.data_migration._models import CDC_NETWORK_TYPE_HEADER

    sink = _chapter(language, "04-cdc-and-dsql-constraints.md").split("## 4.4", 1)[1]
    sink = sink.split("## 4.5", 1)[0]
    pg = _chapter(language, "06-limitations.md").split(_PG_SPECIFICS[language], 1)[1]
    pg = pg.split("## 6.3", 1)[0]
    (bullet,) = [b for b in pg.split("- **")[1:] if "`macaddr8`" in b]
    for text in (sink, bullet):
        for type_name in sorted(NETWORK_COLUMN_TYPES):
            assert f"`{type_name}`" in text, (language, type_name)
        assert f"plugin {NETWORK_TYPE_MIN_PLUGIN_VERSION}" in text or (
            f"플러그인 {NETWORK_TYPE_MIN_PLUGIN_VERSION}" in text
            or f"プラグイン {NETWORK_TYPE_MIN_PLUGIN_VERSION}" in text
        ), (language, text[:200])
        assert f"*{CDC_NETWORK_TYPE_HEADER}*" in text, language
        assert "Start CDC" in text and "Retry CDC" in text, language


@pytest.mark.parametrize("language", LANGUAGES)
def test_no_stand_in_list_sends_network_types_to_text(language: str) -> None:
    """Schema Conversion keeps the network types as themselves (chapter 2's type-map row is
    pinned to the converter by test_manual_type_maps); the shorter stand-in lists elsewhere
    ("geometric, network, enum and the rest -> text", "`inet` / `enum` -> `text`") and the
    index's list of PostgreSQL types Aurora DSQL lacks still named them."""
    from dsql_migrator.core.converter_postgres import _DSQL_SUPPORTED_PG_BASE_TYPES

    assert {"inet", "cidr", "macaddr", "macaddr8"} <= _DSQL_SUPPORTED_PG_BASE_TYPES
    # ko and ja once wrote the English word in such a list ("geometric·network·enum").
    words = {"network", _NETWORK_WORD[language], "`inet`"}
    for path in sorted((_MANUAL / language).glob("*.md")):
        flat = _flat(path.read_text(encoding="utf-8"))
        for match in re.finditer(r"→ `text`", flat):
            # The clause that ends at this arrow: back to the end of the sentence or the
            # colon before it.
            window = flat[max(0, match.start() - 240) : match.start()]
            window = window[max(window.rfind(cut) for cut in (". ", "。", ": ")) + 1 :]
            assert not any(w in window.lower() for w in words), (path.name, window)
    marker = {"en": "PG types —", "ko": "PG 타입 —", "ja": "PG 型 —"}[language]
    index = _flat((_MANUAL / language / "README.md").read_text(encoding="utf-8"))
    listing = index.split(marker, 1)[1].split(" —", 1)[0]
    assert "xml" in listing and "pgvector" in listing, (language, listing)
    assert not any(w in listing.lower() for w in words), (language, listing)
