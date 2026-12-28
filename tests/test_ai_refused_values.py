"""A model never gets the value Aurora DSQL refused, though the screen shows it.

A PostgreSQL-compatible server quotes the value it refuses in the message itself ("invalid
input syntax for type uuid: "..."), so the message alone is row data. The screen and the
error log keep it, because it is what finds the row at the source. Every text that goes to
Amazon Bedrock loses it. The model client is a double that records each request.
"""

from __future__ import annotations

import json
import sys
import types

import pytest

from dsql_migrator.core.models import ChunkState, MigrationJob, TableValidationResult
from dsql_migrator.ui.ai_tools import ai_safe_error_text

EMAIL = "jane.roe@example.com"


@pytest.mark.parametrize(
    ("text", "value", "kept"),
    [
        (f'invalid input syntax for type uuid: "{EMAIL}"', EMAIL, "type uuid"),
        ('invalid input syntax for type json: "{"card": "4111"}"', "4111", "type json"),
        ('invalid input syntax for type integer: "say "hi" 42"', "hi", "type integer"),
        ('invalid input value for enum mood: "secret"', "secret", "enum mood"),
        ('date/time field value out of range: "1987-02-31"', "1987", "out of range"),
        ('value "99887766554" is out of range for type integer', "99887766554", "type integer"),
        ('"1e400" is out of range for type double precision', "1e400", "double precision"),
        ('malformed array literal: "{secret"', "secret", "malformed array literal"),
        ('invalid cidr value: "10.9.8.7/8"', "10.9.8.7", "invalid cidr value"),
        # Cut short, so the closing quote is missing, and a value that holds a line break.
        ('invalid input syntax for type uuid: "' + "7" * 260 + "...", "777", "type uuid"),
        ('invalid input syntax for type uuid: "first', "first", "type uuid"),
        ('invalid input syntax for type uuid: "first\nsecond" pk[id=14]', "second", "type uuid"),
        ("duplicate key value pk[id=8841]", "8841", "duplicate key value"),
        (f"duplicate key value\nDETAIL:  Key (email)=({EMAIL}) already exists.", EMAIL, "duplicate"),
        ("can't parse date '20987-01-01'", "20987", "can't parse date"),
        ("date too large (after year 10K): '20987-01-01'", "20987", "after year 10K"),
        ('invalid byte sequence for encoding "UTF8": 0xe9 0x74', "0xe9", "UTF8"),
        ('time zone "Jane/Secret" not recognized', "Secret", "not recognized"),
        ('time zone "Jane/Sec', "Sec", "time zone"),
        ('"7" is not a valid binary digit', "7", "is not a valid binary digit"),
        ('"z" is not a valid hexadecimal digit', "z", "is not a valid hexadecimal digit"),
    ],
)
def test_the_value_goes_and_the_reason_stays(text: str, value: str, kept: str) -> None:
    safe = ai_safe_error_text(text)
    assert value not in safe
    assert kept in safe


@pytest.mark.parametrize(
    "text",
    [
        'integer out of range [column: "qty" integer]',
        'value too long for type character varying(3) [column: "note" character varying(3)]',
        'null value in column "email" of relation "users" violates not-null constraint',
        'duplicate key value violates unique constraint "users_email_key"',
        "duplicate key value violates unique constraint [unique index: users_email_key]",
        'relation "app.users" does not exist',
        'column "qty" of relation "orders" does not exist',
        "datatype limit greater than 1048576 bytes",
        'certificate verify failed for host "c.dsql.us-east-1.on.aws"',
        "",
    ],
)
def test_a_message_that_quotes_only_names_is_unchanged(text: str) -> None:
    assert ai_safe_error_text(text) == text


@pytest.fixture
def requests_sent(monkeypatch) -> list:
    """Every request body sent to the model."""
    from dsql_migrator.core import assessment_strategist as strategist

    bodies: list = []

    class _Client:
        def invoke_model(self, **kwargs):
            bodies.append(str(kwargs["body"]))
            reply = {"content": [{"type": "text", "text": "ok"}], "stop_reason": "end_turn"}
            return {"body": types.SimpleNamespace(read=lambda: json.dumps(reply).encode())}

        def invoke_model_with_response_stream(self, **kwargs):
            bodies.append(str(kwargs["body"]))
            return {"body": []}

    monkeypatch.setattr(
        strategist, "build_bedrock_runtime_client", lambda *_a, **_k: _Client()
    )
    return bodies


@pytest.mark.parametrize("topic", ["failure", "quarantine"])
def test_the_full_load_chat_sends_the_reason_without_the_value(
    monkeypatch, requests_sent, topic
) -> None:
    from tests.test_rr_a2_restored_engine import CHILD, _full_load_fk_card

    message = f'InvalidTextRepresentation: invalid input syntax for type uuid: "{EMAIL}"'
    scopes: list = []
    card, _built, _texts = _full_load_fk_card(
        monkeypatch, open_ai_scope=lambda **kw: scopes.append(kw)
    )
    seed = f'Rows in {CHILD} were quarantined: "{message}". Why?' if topic == "quarantine" else None
    card["ai_error_opener"](CHILD, message, topic=topic, seed=seed)
    (scope,) = scopes
    scope["streamer"]([{"role": "user", "text": scope["seed_question"]}], lambda _d: None)
    assert requests_sent
    sent = " ".join(requests_sent)
    assert EMAIL not in sent
    assert "invalid input syntax for type uuid" in sent


def test_the_failed_tables_lookup_returns_the_reason_without_the_value() -> None:
    from tests.test_rr_fl3_quarantine_codec import _log_with

    from dsql_migrator.ui.ai_tools import build_ai_tool_executor

    log = _log_with([f'invalid input syntax for type uuid: "{EMAIL}"'])
    job = MigrationJob(
        job_id="j", status="FAILED", chunks=[ChunkState(chunk_id="app.t0", status="FAILED")]
    )

    def _store(obj):
        return types.SimpleNamespace(get_or_create=lambda _sid: obj, get=lambda _sid: None)

    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_store(types.SimpleNamespace(target_config=None, target_verified=False)),
        evaluation_store=_store(None),
        schema_conversion_store=_store(
            types.SimpleNamespace(generated_node_ids=[], apply_results=[])
        ),
        validation_store=_store(types.SimpleNamespace(result=None)),
        data_migration_store=_store(types.SimpleNamespace(job_id="j", error_log=log)),
        job_manager=types.SimpleNamespace(get_status=lambda _jid: job),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    payload = json.loads(execute("list_failed_full_load_tables", {}))
    (failed,) = payload["failed"]
    assert failed["error"] == 'invalid input syntax for type uuid: "..."'


def test_the_validation_chat_gets_the_error_without_the_value() -> None:
    from dsql_migrator.ui.validation import _validation_table_facts

    facts = _validation_table_facts(
        TableValidationResult(
            table="app.t", source_row_count=1, target_row_count=1, row_count_match=True,
            matched=False, error=f'invalid input syntax for type uuid: "{EMAIL}"',
            orphan_check_error=f'invalid input syntax for type uuid: "{EMAIL}"',
        )
    )
    assert EMAIL not in facts
    assert facts.count("invalid input syntax for type uuid") == 2


def test_the_query_chats_get_the_target_error_without_the_value(monkeypatch) -> None:
    """The test runs EXPLAIN ANALYZE, so the error can quote a value of a row."""
    from dsql_migrator.core.models import Classification
    from dsql_migrator.core.query_converter import QueryConversionResult, StatementKind
    from dsql_migrator.core.query_playground import ExecutionProbe, ProbeMode, ProbeOutcome
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.ai_assist import build_ai_assist_config
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    probe = ExecutionProbe(
        outcome=ProbeOutcome.FAILED, mode=ProbeMode.EXPLAIN,
        detail=f'invalid input syntax for type integer: "{EMAIL}"', error_code="22P02",
    )
    retest = qp._build_retest_turn(probe, None, "SELECT 1")
    assert EMAIL not in retest and "type integer" in retest and "22P02" in retest

    systems: list = []
    monkeypatch.setattr(
        qp, "build_query_chat_system",
        lambda *_a, **kw: systems.append(kw["target_error"]) or "system",
    )
    store = SessionStore()
    store.get_or_create("s").set_ai_assist(build_ai_assist_config(enabled=True, model_id="m"))
    playground = qp.PlaygroundStore()
    state = playground.get_or_create("s")
    state.result = QueryConversionResult(
        original_sql="SELECT 1", converted_sql="SELECT 1",
        classification=Classification.AUTO, statement_kind=StatementKind.SELECT,
    )
    state.set_probe(probe)
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    qp.build_query_playground_screen(
        store, "s", playground_store=playground, open_ai_scope=lambda **_kw: None
    )(lambda: None)
    ui.find_button("Fix with AI DBA").click()
    assert systems == ['invalid input syntax for type integer: "..." (SQLSTATE 22P02)']
