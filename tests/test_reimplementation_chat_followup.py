# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The v0.1.592 release follow-up of the AI DBA's "re-create the objects not migrated" chat.

- The PostgreSQL prompt said a trigger's function "is listed with the routines"; no screen has
  a Routines list (Evaluation and Schema Conversion list them under Functions), and the
  trigger finding itself says "listed with the functions". The prompt now says the same.
- Every chat prompt printed "Aurora DSQL constraints:" twice: its own heading, then
  ``DSQL_CONSTRAINTS``, which began with the same words. It is printed once.
- The banner's "Ask AI DBA how to re-create these" opener is driven end to end: the seed
  question and the system prompt the chat is grounded on fit the source's engine (a
  PostgreSQL source is not asked about events, and its prompt never names MySQL).

Doubles only: no AI service, no source, no Aurora DSQL.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import SourceType

_HEADING = "Aurora DSQL constraints:"


def test_the_postgres_prompt_lists_a_trigger_function_with_the_functions() -> None:
    # FAILS WITHOUT THE FIX: "listed with the routines".
    from dsql_migrator.core.ai_prompts import build_reimplementation_chat_system
    from dsql_migrator.core.assessor import trigger_finding_texts

    system = build_reimplementation_chat_system(source_engine="PostgreSQL")
    assert "after its trigger function, which is listed with the functions" in system
    assert "listed with the routines" not in system
    # The trigger finding on the same object says it the same way.
    assert "function, which is listed with the functions." in trigger_finding_texts(
        is_postgres=True)[1]


def test_the_constraints_heading_is_printed_once() -> None:
    # FAILS WITHOUT THE FIX: "Aurora DSQL constraints:\nAurora DSQL constraints: foreign ...".
    from dsql_migrator.core.ai_prompts import (
        DSQL_CONSTRAINTS,
        build_conversion_chat_system,
        build_reimplementation_chat_system,
    )

    assert _HEADING not in DSQL_CONSTRAINTS
    assert DSQL_CONSTRAINTS.startswith("Foreign keys ARE supported and enforced")
    for engine in ("MySQL", "PostgreSQL"):
        for system in (
            build_conversion_chat_system("app.t", "SRC", "DDL", source_engine=engine),
            build_reimplementation_chat_system(source_engine=engine),
        ):
            assert system.count(_HEADING) == 1, engine
            assert f"{_HEADING}\n{DSQL_CONSTRAINTS}" in system


def test_every_prompt_embeds_the_constraints_under_its_heading() -> None:
    # The other prompts printed it twice the same way; each embeds it right under the heading.
    import inspect

    from dsql_migrator.core import ai_prompts

    embedding = [
        name
        for name, fn in inspect.getmembers(ai_prompts, inspect.isfunction)
        if fn.__module__ == ai_prompts.__name__ and "{DSQL_CONSTRAINTS}" in inspect.getsource(fn)
    ]
    assert len(embedding) >= 8, embedding
    for name in embedding:
        source = inspect.getsource(getattr(ai_prompts, name))
        assert source.count("{DSQL_CONSTRAINTS}") == source.count(
            'Aurora DSQL constraints:\\n{DSQL_CONSTRAINTS}'), name


def _open_reimplementation_chat(monkeypatch, source_type):
    """Build the Schema Conversion screen for a session of ``source_type`` with a fake
    ``open_ai_scope`` and a fake strategist, click the banner's "Ask AI DBA how to re-create
    these", and send the seed: ``(opened scope kwargs, system prompt the chat sent)``."""
    from dsql_migrator.core.job_manager import JobManager
    from dsql_migrator.ui import schema_conversion as sc
    from dsql_migrator.ui.evaluation import EvaluationStore
    from dsql_migrator.ui.session import SessionStore

    from tests.test_rr_int_restored_engine import _fake_nicegui, _pg_evaluation, _restored_pg

    _fake_nicegui(monkeypatch)
    store, eval_store, conv_store = SessionStore(), EvaluationStore(), sc.SchemaConversionStore()
    session = _restored_pg(store)
    session.set_restored_source_type(source_type)
    _pg_evaluation(eval_store, source_type=source_type)
    browser: dict = {}
    real_browser = sc._render_browser_and_preview
    monkeypatch.setattr(sc, "_render_browser_and_preview",
                        lambda *a, **k: browser.update(k) or real_browser(*a, **k))
    sent: list = []

    class _Strategist:
        def __init__(self, *_a, **_k) -> None:
            pass

        def tool_chat(self, system, messages, on_delta, **_k):
            sent.append(system)
            return ""

        def stream_chat(self, system, messages, on_delta):
            sent.append(system)
            return ""

    monkeypatch.setattr(sc, "AssessmentStrategist", _Strategist)
    opened: list = []
    content, _runner = sc.build_schema_conversion_screen(
        store, "s1", job_manager=JobManager(), eval_store=eval_store, conv_store=conv_store,
        open_ai_scope=lambda **kw: opened.append(kw))
    content(lambda: None)
    browser["on_reimplement_chat"]()
    (scope,) = opened
    scope["streamer"]([{"role": "user", "content": scope["seed_question"]}], lambda _d: None)
    (system,) = sent
    return scope, system


@pytest.mark.parametrize("source_type", [SourceType.POSTGRES, SourceType.MYSQL])
def test_the_re_create_chat_is_seeded_and_grounded_for_the_sources_engine(
    monkeypatch, source_type,
) -> None:
    scope, system = _open_reimplementation_chat(monkeypatch, source_type)
    assert scope["scope_id"] == "schema_conversion:reimplement"
    seed = scope["seed_question"]
    if source_type is SourceType.POSTGRES:
        assert "event" not in seed.lower()
        assert seed.startswith("List every trigger and routine in my source")
        assert "MySQL" not in system
        assert "pg_get_triggerdef()" in system
    else:
        assert "scheduled event" in seed
        assert "Scheduled EVENT" in system
        assert "MySQL's row-based binlog" in system
