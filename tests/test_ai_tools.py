# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the extracted AI-DBA tools module (ui/ai_tools.py).

The tool schemas are a pure data list, and the executor is now a FACTORY
(``build_ai_tool_executor``) rather than a closure buried in ``build_page`` -- so
both are testable here without the whole app. These cover the schema contract and
the executor's store-driven "not_run / none / unknown" branches with tiny fakes
(no DB, no AWS, no NiceGUI).
"""
from __future__ import annotations

import json

from dsql_migrator.ui.ai_tools import (
    AI_TOOL_SCHEMAS,
    AI_TOOLS_SYSTEM_HINT,
    build_ai_tool_executor,
    unsupported_objects_note,
)


class _Obj:
    """Attribute bag."""

    def __init__(self, **kw) -> None:
        self.__dict__.update(kw)


class _Store:
    """Fake per-session store: get()/get_or_create() return a fixed object."""

    def __init__(self, obj=None, *, get_returns=None) -> None:  # noqa: ANN001
        self._obj = obj
        self._get = get_returns

    def get_or_create(self, _sid):  # noqa: ANN001
        return self._obj

    def get(self, _sid):  # noqa: ANN001
        return self._get


def _executor():
    """An executor wired to fakes whose result/ids are all empty (not_run/none)."""
    return build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),  # .get(sid) -> None => not_run
        schema_conversion_store=_Store(
            _Obj(generated_node_ids=[], apply_results=[])
        ),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(
            _Obj(job_id=None, get_prereq_report=lambda _m: None)
        ),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )


# ---------------------------------------------------------------------------
# Schema contract
# ---------------------------------------------------------------------------


def test_schemas_are_wellformed_and_names_unique() -> None:
    assert len(AI_TOOL_SCHEMAS) >= 15
    names = [t["name"] for t in AI_TOOL_SCHEMAS]
    assert len(names) == len(set(names)), "tool names must be unique"
    for t in AI_TOOL_SCHEMAS:
        assert t["name"] and isinstance(t["name"], str)
        assert t["description"] and isinstance(t["description"], str)
        assert t["input_schema"]["type"] == "object"
        assert isinstance(t["input_schema"].get("properties", {}), dict)


def test_system_hint_mentions_tools() -> None:
    assert "tools" in AI_TOOLS_SYSTEM_HINT.lower()


# ---------------------------------------------------------------------------
# Executor factory
# ---------------------------------------------------------------------------


def test_factory_returns_callable() -> None:
    assert callable(_executor())


def test_unknown_tool_returns_error_json_never_raises() -> None:
    out = json.loads(_executor()("no_such_tool", {}))
    assert out["status"] == "error" and "unknown tool" in out["message"]


def test_every_schema_tool_has_an_executor_branch() -> None:
    # A tool the model can be told about but the executor can't run would silently
    # fail; assert each schema name resolves to a non-"unknown tool" result.
    ex = _executor()
    for t in AI_TOOL_SCHEMAS:
        out = json.loads(ex(t["name"], {}))
        assert out.get("message", "") != f"unknown tool {t['name']}", t["name"]
        assert out.get("status") in {
            "ok", "none", "not_run", "not_found", "not_connected", "error"
        }


def test_not_run_and_none_branches() -> None:
    ex = _executor()
    assert json.loads(ex("list_converted_tables", {}))["status"] == "none"
    assert json.loads(ex("get_schema_apply_result", {}))["status"] == "not_run"
    assert json.loads(ex("list_objects_by_status", {}))["status"] == "not_run"
    assert json.loads(ex("get_validation_summary", {}))["status"] == "not_run"
    # A target read with no verified target degrades to not_connected (no AWS call).
    assert json.loads(ex("list_target_tables", {}))["status"] == "not_connected"


def test_prerequisite_verdicts_reports_not_run_per_mode() -> None:
    # No checks run yet (get_prereq_report -> None) => both modes report not_run.
    out = json.loads(_executor()("get_prerequisite_verdicts", {}))
    assert out["status"] == "ok"
    assert out["reports"]["FULL_LOAD"]["status"] == "not_run"
    assert out["reports"]["CDC"]["status"] == "not_run"
    # A mode filter limits the report to that one mode.
    one = json.loads(_executor()("get_prerequisite_verdicts", {"mode": "CDC"}))
    assert set(one["reports"]) == {"CDC"}


def test_new_diagnostic_tools_are_registered() -> None:
    names = {t["name"] for t in AI_TOOL_SCHEMAS}
    assert {
        "get_cdc_pipeline_diagnostics",
        "get_prerequisite_verdicts",
        "list_cdc_dlq_samples",
    } <= names


def test_cdc_diagnostics_serialises_against_the_REAL_state_object() -> None:
    """The CDC diagnostic must answer "ok" when driven by the real DataMigrationState.

    WHY the real object and not an attribute bag: the payload read `_dm.cdc_start_mode`
    WITHOUT calling it. On the real state that name is a METHOD, so `json.dumps` raised
    "Object of type method is not JSON serializable" -- and this tool's catch-all turned
    that into `{"status": "error", "message": "tool lookup failed"}` for EVERY session, on
    every invocation. The whole CDC diagnostic was dead and no test noticed, because every
    fake here is an `_Obj` bag on which the missing attribute simply resolves to None.

    So this drives the REAL state: a fake can only reproduce the bug by mirroring the real
    API exactly, which is the thing a hand-written double keeps getting wrong. Asserting
    `status == "ok"` (rather than a field) is deliberate -- any future unserialisable value
    added to this payload fails here instead of silently disabling the tool in production.
    """
    import json

    from dsql_migrator.ui.data_migration._state import DataMigrationState

    real_state = DataMigrationState()
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(real_state),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    payload = json.loads(execute("get_cdc_pipeline_diagnostics", {}))
    assert payload["status"] == "ok", payload
    # And the value is the MODE, not a repr of the bound method.
    assert payload["resume_mode"] == real_state.cdc_start_mode() == "auto"


def test_object_detail_finds_a_pg_routine_by_its_friendly_name() -> None:
    """R-9: v0.1.493 put the identity ARGUMENTS into a PostgreSQL routine's inventory name so
    overloads are distinguishable, and the lookup only accepted the full name or the last
    dot-segment -- so the name an operator or the model actually says ('order_count', or
    'app.order_count') matched nothing and the tool answered not_found for an object
    Evaluation had just listed."""
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory

    inventory = SourceInventory(
        routines=[
            ObjectRef(name="app.order_count()", object_type=ObjectType.FUNCTION),
            ObjectRef(name="app.ovl(a integer)", object_type=ObjectType.FUNCTION),
            ObjectRef(name="app.ovl(a text)", object_type=ObjectType.FUNCTION),
        ]
    )
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False,
                                  source_config=None, source_password=None)),
        evaluation_store=_Store(get_returns=_Obj(result=_Obj(inventory=inventory))),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(_Obj(job_id=None, get_prereq_report=lambda _m: None)),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )

    def _name_for(asked: str):
        payload = json.loads(
            execute("get_source_object_detail", {"object_name": asked})
        )
        return payload.get("object_name"), payload.get("status")

    # The friendly forms now resolve (to the first match).
    assert _name_for("order_count") == ("app.order_count()", "ok")
    assert _name_for("app.order_count") == ("app.order_count()", "ok")
    assert _name_for("app.order_count()") == ("app.order_count()", "ok")
    # A SIGNATURE asked for exactly still wins its own overload -- never a sibling.
    assert _name_for("app.ovl(a text)") == ("app.ovl(a text)", "ok")
    assert _name_for("app.ovl(a integer)") == ("app.ovl(a integer)", "ok")
    # A genuinely absent object is still not_found.
    assert _name_for("nope")[1] == "not_found"


def test_a_schema_qualified_argument_type_does_not_cross_match_an_overload() -> None:
    """The bare-last-segment arm was computed on the WHOLE name, so the tail of
    `app.f(b geo.point)` is `point)` -- which also ends `app.f(a geo.point)`. Asking for one
    overload therefore returned the other, before the exact-signature guard could apply, and
    the changelog's claim that "a supplied signature still matches exactly" was false here."""
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory

    inventory = SourceInventory(
        routines=[
            ObjectRef(name="app.f(a geo.point)", object_type=ObjectType.FUNCTION),
            ObjectRef(name="app.f(b geo.point)", object_type=ObjectType.FUNCTION),
        ]
    )
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False,
                                  source_config=None, source_password=None)),
        evaluation_store=_Store(get_returns=_Obj(result=_Obj(inventory=inventory))),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(_Obj(job_id=None, get_prereq_report=lambda _m: None)),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )

    def _resolved(asked: str):
        return json.loads(
            execute("get_source_object_detail", {"object_name": asked})
        ).get("object_name")

    # Each signature resolves to ITS OWN overload.
    assert _resolved("app.f(b geo.point)") == "app.f(b geo.point)"
    assert _resolved("app.f(a geo.point)") == "app.f(a geo.point)"
    # The friendly name still resolves (to the first).
    assert _resolved("f") == "app.f(a geo.point)"
    assert _resolved("app.f") == "app.f(a geo.point)"


def test_get_cdc_status_exposes_the_source_schema_re_check() -> None:
    """G4: a source DDL change no dead letter reveals is grounded too -- bounded, open first,
    names and kind codes only."""
    import json
    from datetime import datetime, timedelta, timezone

    from dsql_migrator.core.models import CdcCatalogDriftFinding
    from dsql_migrator.ui.data_migration._state import DataMigrationState

    state = DataMigrationState()
    now = datetime.now(timezone.utc)
    findings = {
        f"app.t{i:02d}": CdcCatalogDriftFinding(
            kinds=["drop-column"], first_seen_at=now,
            resolved_at=now + timedelta(minutes=1) if i % 2 else None,
            resolved_by="matched" if i % 2 else None,
        )
        for i in range(25)
    }
    state.cdc_catalog_drift_findings = findings
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(state),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    payload = json.loads(execute("get_cdc_status", {}))
    assert payload["status"] == "ok", payload
    rows = payload["source_schema_changes"]
    assert len(rows) == 20 and payload["source_schema_changes_total"] == 25
    assert all(r["open"] for r in rows[:13]) and not rows[13]["open"]
    assert rows[0] == {"table": "app.t00", "kinds": ["drop-column"], "open": True}
    assert "re-read of the source catalog" in payload["note"]


def test_get_cdc_pipeline_diagnostics_names_connector_failure_causes() -> None:
    """G7: the assistant learns WHY a stopped connector stopped -- the headline only."""
    import json

    from dsql_migrator.core.cdc_deployer import diagnose_connector_log
    from dsql_migrator.ui.data_migration._state import DataMigrationState

    def _execute(state):
        return json.loads(
            build_ai_tool_executor(
                session_id="s1",
                session_store=_Store(_Obj(target_config=None, target_verified=False)),
                evaluation_store=_Store(get_returns=None),
                schema_conversion_store=_Store(
                    _Obj(generated_node_ids=[], apply_results=[])
                ),
                validation_store=_Store(_Obj(result=None)),
                data_migration_store=_Store(state),
                job_manager=_Obj(),
                full_load_rate_eta=lambda *_a, **_k: (None, None),
            )("get_cdc_pipeline_diagnostics", {})
        )

    empty = _execute(DataMigrationState())
    assert empty["status"] == "ok" and empty["connector_failure_causes"] == {}
    state = DataMigrationState()
    src = "dsql-cdc-x-debezium-source"
    diagnosis = diagnose_connector_log(
        src,
        "ParsingException: DDL statement couldn't be parsed. Please open a Jira issue "
        "with the statement 'CREATE USER 'u'@'%' IDENTIFIED BY 'pw''",
        episode_only=True,
    )
    epoch = state.claim_cdc_diagnosis_read(src, now=0.0, interval=60.0)
    state.record_cdc_connector_diagnosis(src, diagnosis, epoch=epoch)
    payload = _execute(state)
    assert payload["status"] == "ok", payload
    assert payload["connector_failure_causes"] == {src: diagnosis.headline}
    assert "CREATE USER" not in json.dumps(payload)  # the headline, never the statement
    assert "connector_failure_causes names why a stopped connector stopped" in payload["note"]


def test_get_cdc_status_names_every_classified_sqlstate() -> None:
    """G9: the note grounded 23502 as a "dropped column" only and knew no 42P10 / 23514."""
    import json

    from dsql_migrator.ui.data_migration._state import DataMigrationState

    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(DataMigrationState()),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    note = json.loads(execute("get_cdc_status", {}))["note"]
    for needle in ("42P10", "23514", "22003", "DROP NOT NULL", "NOT VALID"):
        assert needle in note, needle


def test_get_cdc_status_names_a_check_groups_constraint_not_a_column(monkeypatch) -> None:
    import json

    from dsql_migrator.core.models import SchemaDriftSummary
    from dsql_migrator.ui.data_migration import _cdc_status
    from dsql_migrator.ui.data_migration._state import DataMigrationState

    groups = [
        SchemaDriftSummary(table="app.o", kind="check-violation", count=2,
                           columns=["o_status_check"], codes=["23514"]),
        SchemaDriftSummary(table="app.o", kind="nullability-change", count=1,
                           columns=["note"], codes=["23502"]),
        SchemaDriftSummary(table="app.c", kind="unique-conflict", count=1,
                           columns=["uk_email"], codes=["23505"]),
    ]
    monkeypatch.setattr(_cdc_status, "cdc_schema_drift_summary", lambda *_a: groups)
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False)),
        evaluation_store=_Store(get_returns=None),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(DataMigrationState()),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    drift = json.loads(execute("get_cdc_status", {}))["schema_drift"]
    assert drift[0] == {"table": "app.o", "kind": "check-violation", "count": 2,
                        "constraints": ["o_status_check"], "codes": ["23514"]}
    assert drift[1]["columns"] == ["note"] and "constraints" not in drift[1]
    # A unique-conflict's index is a constraint name, never a column.
    assert drift[2] == {"table": "app.c", "kind": "unique-conflict", "count": 1,
                        "constraints": ["uk_email"], "codes": ["23505"]}


def test_dlq_samples_sent_to_the_model_carry_no_row_values() -> None:
    """The tool said the failing row's key VALUE was excluded, but the message it sent kept
    ' | pk: id=14' and the server's echo of the value (Key (email)=(a@b.c))."""
    from dsql_migrator.ui.ai_tools import ai_safe_dlq_message

    text = ai_safe_dlq_message(
        'DLQ offset=5: duplicate key value violates unique constraint "ux_email" '
        "Detail: Key (email)=(a@b.c) already exists. | pk: id=14 | op: c | sql: INSERT INTO x VALUES (?)"
    )
    assert "a@b.c" not in text and "id=14" not in text and "INSERT" not in text
    assert 'violates unique constraint "ux_email"' in text and "| op: c" in text
    assert "secret" not in ai_safe_dlq_message("violates check constraint \"c\" Failing row contains (1, secret).")


def _unsupported_objects_payload(inventory, session) -> dict:  # noqa: ANN001
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(session),
        evaluation_store=_Store(get_returns=_Obj(result=_Obj(inventory=inventory))),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(_Obj(job_id=None, get_prereq_report=lambda _m: None)),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )
    return json.loads(execute("list_unsupported_objects", {}))


def test_list_unsupported_objects_says_re_create_by_hand_in_the_engines_words() -> None:
    """The tool told the model "Aurora DSQL supports none of these; reimplement each one's
    logic in the application". Aurora DSQL supports triggers and SQL / PL/pgSQL routines:
    the note now says the tool does not migrate them and they are re-created by hand (a
    trigger only after the data load), in the source engine's words -- a PostgreSQL note
    never names MySQL -- and a PostgreSQL aggregate or window function is listed apart, as
    having no Aurora DSQL form."""
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory, SourceType

    mysql_inv = SourceInventory(
        triggers=[ObjectRef(name="trg_audit", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="recalc", object_type=ObjectType.PROCEDURE)],
        events=[ObjectRef(name="nightly", object_type=ObjectType.EVENT)],
    )
    mysql = _unsupported_objects_payload(
        mysql_inv, _Obj(source_config=None, restored_source_type=None)
    )
    assert mysql["status"] == "ok"
    assert mysql["triggers"] == ["trg_audit"] and mysql["routines"] == ["recalc"]
    assert mysql["events"] == ["nightly"] and mysql["routines_without_dsql_form"] == []
    assert mysql["triggers_without_dsql_form"] == []
    note = mysql["note"]
    assert "supports none of these" not in note and "in the application" not in note
    assert "rewrite each MySQL trigger and routine in PL/pgSQL" in note
    assert "Create a trigger only after the data load" in note
    assert "EventBridge Scheduler" in note

    pg_inv = SourceInventory(
        triggers=[ObjectRef(name="app.trg on app.t", object_type=ObjectType.TRIGGER)],
        routines=[
            ObjectRef(name="app.f()", object_type=ObjectType.FUNCTION),
            ObjectRef(name="app.agg(integer)", object_type=ObjectType.FUNCTION,
                      unsupported_kind="aggregate"),
        ],
    )
    pg = _unsupported_objects_payload(
        pg_inv, _Obj(source_config=None, restored_source_type=SourceType.POSTGRES)
    )
    assert pg["routines"] == ["app.f()", "app.agg(integer)"]
    assert pg["routines_without_dsql_form"] == ["app.agg(integer)"]
    assert "MySQL" not in pg["note"] and "event" not in pg["note"].lower()
    assert "pg_get_triggerdef()" in pg["note"]
    assert "Create a trigger only after the data load" in pg["note"]
    assert "has no Aurora DSQL form" in pg["note"]


def test_list_unsupported_objects_names_truncate_triggers_and_other_language_routines() -> None:
    """v0.1.594 (p). FAILS WITHOUT THE FIX: the payload had no triggers_without_dsql_form,
    and its note sent a TRUNCATE trigger and a PL/Perl function to be re-created from
    their definitions, which Aurora DSQL refuses. The inventory is read by the real
    collectors (doubles only), so the label contract is pinned end to end."""
    from dsql_migrator.core.models import SourceInventory, SourceType
    from dsql_migrator.core.source_dialect.postgres import (
        _pg_collect_routines,
        _pg_collect_triggers,
    )

    from tests.test_source_dialect import _DispatchPgConnection

    triggers = _pg_collect_triggers(_DispatchPgConnection({"pg_trigger": lambda _p: [
        {"name": "orders.audit_ins", "on_truncate": False},
        {"name": "orders.orders_trunc", "on_truncate": True},
    ]}), "app")
    routines = _pg_collect_routines(_DispatchPgConnection({"pg_proc": lambda _p: [
        {"name": "audit_perl()", "kind": "f", "language": "plperl"},
        {"name": "calc()", "kind": "f", "language": "plpgsql"},
    ]}), "app")
    inventory = SourceInventory(
        triggers=[t.model_copy(update={"name": f"app.{t.name}"}) for t in triggers],
        routines=[r.model_copy(update={"name": f"app.{r.name}"}) for r in routines],
    )
    pg = _unsupported_objects_payload(
        inventory, _Obj(source_config=None, restored_source_type=SourceType.POSTGRES)
    )
    # Both triggers stay listed; the TRUNCATE one is listed apart too (additive).
    assert pg["triggers"] == ["app.orders.audit_ins", "app.orders.orders_trunc"]
    assert pg["triggers_without_dsql_form"] == ["app.orders.orders_trunc"]
    assert pg["routines_without_dsql_form"] == ["app.audit_perl()"]
    note = pg["note"]
    assert (
        "A trigger in triggers_without_dsql_form fires on TRUNCATE, which Aurora DSQL "
        "lacks: put its logic in a statement-level DELETE trigger with the same timing"
    ) in note
    assert "at most 3,000 rows" in note
    # Step 16 review follow-up. FAILS WITHOUT THE FIX: the note never said the DELETE
    # trigger fires on every DELETE (so its logic must act only on the deletes that empty
    # the table), nor what to do with one that also fires on INSERT, UPDATE or DELETE, or
    # with one that only refuses TRUNCATE. Worded without "event", so the PostgreSQL note
    # still never reads like a MySQL scheduled event.
    assert (
        "It also fires on every other DELETE, so make it act only on the deletes that "
        "empty the table (an AFTER trigger can check that the table is now empty), or run "
        "that logic from the application where it empties the table."
    ) in note
    assert (
        "Such a trigger that also fires on INSERT, UPDATE or DELETE is re-created for "
        "those without OR TRUNCATE; one that only refuses TRUNCATE needs no replacement."
    ) in note
    assert "event" not in note.lower()
    assert (
        "rewrite a function or procedure in a language other than SQL or PL/pgSQL in "
        "PL/pgSQL, or move its logic to the application"
    ) in note
    assert "MySQL" not in note
    # A MySQL note never names the PostgreSQL-only lists.
    assert "_without_dsql_form" not in unsupported_objects_note(is_postgres=False)


def test_object_detail_says_why_a_routine_or_trigger_has_no_dsql_form() -> None:
    """v0.1.594: the re-create chat is told get_source_object_detail shows which kind a
    routine in routines_without_dsql_form is. Without the live body (source not connected)
    nothing said so: the detail now carries the collector's label, and a plain object's
    detail has no such key."""
    from dsql_migrator.core.models import ObjectRef, ObjectType, SourceInventory

    inventory = SourceInventory(
        triggers=[ObjectRef(name="app.t.t_trunc", object_type=ObjectType.TRIGGER,
                            unsupported_kind="TRUNCATE trigger")],
        routines=[
            ObjectRef(name="app.audit_perl()", object_type=ObjectType.FUNCTION,
                      unsupported_kind="LANGUAGE plperl function"),
            ObjectRef(name="app.calc()", object_type=ObjectType.FUNCTION),
        ],
    )
    execute = build_ai_tool_executor(
        session_id="s1",
        session_store=_Store(_Obj(target_config=None, target_verified=False,
                                  source_config=None, source_password=None)),
        evaluation_store=_Store(get_returns=_Obj(result=_Obj(inventory=inventory))),
        schema_conversion_store=_Store(_Obj(generated_node_ids=[], apply_results=[])),
        validation_store=_Store(_Obj(result=None)),
        data_migration_store=_Store(_Obj(job_id=None, get_prereq_report=lambda _m: None)),
        job_manager=_Obj(),
        full_load_rate_eta=lambda *_a, **_k: (None, None),
    )

    def _detail(name: str) -> dict:
        return json.loads(execute("get_source_object_detail", {"object_name": name}))

    assert _detail("app.audit_perl()")["unsupported_kind"] == "LANGUAGE plperl function"
    assert _detail("app.t.t_trunc")["unsupported_kind"] == "TRUNCATE trigger"
    plain = _detail("app.calc()")
    assert plain["status"] == "ok" and "unsupported_kind" not in plain


def test_list_unsupported_objects_description_no_longer_says_cannot_convert() -> None:
    schema = next(t for t in AI_TOOL_SCHEMAS if t["name"] == "list_unsupported_objects")
    assert "this tool does not migrate" in schema["description"]
    assert "cannot convert" not in schema["description"]
    assert "re-created on the target by hand" in schema["description"]
    # v0.1.594: it names both PostgreSQL lists and what each holds.
    assert "triggers_without_dsql_form (a PostgreSQL trigger that fires on TRUNCATE" in (
        schema["description"]
    )
    assert (
        "a function or procedure in a language other than SQL or PL/pgSQL) has no Aurora "
        "DSQL form" in schema["description"]
    )
    detail = next(t for t in AI_TOOL_SCHEMAS if t["name"] == "get_source_object_detail")
    assert "PL/pgSQL rewrite" in detail["description"]
