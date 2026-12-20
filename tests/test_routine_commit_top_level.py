# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.592 release follow-up of the routine advice "A procedure that writes more than
3,000 rows must COMMIT in batches".

An Aurora DSQL procedure can COMMIT (or ROLLBACK) only when it is CALLed at the top level; a
CALL inside an explicit transaction block (BEGIN ... CALL ... COMMIT) cannot, so the batching
advice holds only for a top-level CALL. Every place that gives the advice says so: the
Evaluation / Schema Conversion routine finding (MySQL and PostgreSQL source) and the AI DBA's
re-create chat prompt. The v0.1.592 CHANGELOG entry (all three languages) leaves the advice
to the finding, so it must not give it without the qualifier.

Pure text: no source, no Aurora DSQL, no AI service.
"""

from __future__ import annotations

import pathlib

import pytest

_ROOT = pathlib.Path(__file__).resolve().parent.parent
_TOP_LEVEL = "CALLed at the top level, not inside an explicit transaction block"


@pytest.mark.parametrize("is_postgres", [False, True], ids=["mysql", "postgres"])
def test_the_routine_finding_says_batched_commits_need_a_top_level_call(is_postgres) -> None:
    # FAILS WITHOUT THE FIX: the advice stopped at "must COMMIT in batches.".
    from dsql_migrator.core.assessor import routine_finding_texts

    _risk, recommendation = routine_finding_texts("procedure", is_postgres=is_postgres)
    assert (
        "A procedure that writes more than 3,000 rows must COMMIT in batches, which it can "
        f"do only when it is {_TOP_LEVEL}."
    ) in recommendation
    assert "must COMMIT in batches." not in recommendation


@pytest.mark.parametrize("engine", ["MySQL", "PostgreSQL"])
def test_the_reimplementation_prompt_says_batched_commits_need_a_top_level_call(engine) -> None:
    # FAILS WITHOUT THE FIX: both prompts said only "must COMMIT in batches".
    from dsql_migrator.core.ai_prompts import build_reimplementation_chat_system

    system = build_reimplementation_chat_system(source_engine=engine)
    assert system.count("COMMIT in batches") == 1
    assert f"must COMMIT in batches, which it can do only when it is {_TOP_LEVEL}" in system


@pytest.mark.parametrize("name", ["CHANGELOG.md", "CHANGELOG.ko.md", "CHANGELOG.ja.md"])
def test_the_changelog_entry_does_not_give_the_advice_without_the_qualifier(name) -> None:
    # The entry once stopped at the batching sentence; it now leaves the advice to the
    # finding (pinned above), so it must not mention COMMIT at all.
    # The v0.1.592 entry by its heading, not by position: a later release sits above it.
    text = (_ROOT / name).read_text(encoding="utf-8")
    entry = text.split("\n## v0.1.592\n", 1)[1].split("\n## v0.1.591\n", 1)[0]
    assert "COMMIT" not in entry
