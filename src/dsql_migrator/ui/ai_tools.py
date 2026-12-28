# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only AI-DBA tool definitions + executor (extracted from ``ui/app.py``).

The persistent AI DBA panel can call these local, read-only "tools" (Anthropic
tool-schema shape) to ground its answers in the migration's REAL, current data --
converted DDL, the assessment, validation results, load status, failure diagnosis
(why CDC is not streaming, prerequisite verdicts, DLQ error text), and a few LIVE
target Aurora DSQL catalog reads. This is NOT an MCP server: they are ordinary
in-process functions the model is told about.

Property 7: a tool only ever returns schema (DDL) / names / counts / verdicts /
credential-free English messages -- NEVER a row value or a credential. A tool must
never raise into the chat; any failure degrades to an error JSON.

The executor is built by :func:`build_ai_tool_executor`, a FACTORY that takes the
app's per-session id, the UI stores, the job manager, and the Full Load rate/ETA
helper, and returns the ``execute(name, args) -> str`` callable the panel calls.
Keeping it a factory (rather than importing the app's module-level stores here)
avoids a circular import with ``ui/app.py`` while leaving the tool bodies unchanged.
"""

from __future__ import annotations

import re
from typing import Callable

# Imported at module level (as in app.py) so the tool bodies reference them as bare
# names. ``data_migration`` is a leaf relative to app.py, so there is no import cycle.
from dsql_migrator.ui.data_migration import cdc_streaming_started, session_source_type

# The AI DBA's read-only tool schemas. Each name maps to a branch in the executor
# returned by build_ai_tool_executor. Anthropic tool-schema shape.
AI_TOOL_SCHEMAS: list[dict] = [
    {
        "name": "list_converted_tables",
        "description": (
            "List the source object names whose schema has been converted to Aurora "
            "DSQL DDL in this session (Schema Conversion). No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_converted_ddl",
        "description": (
            "Get the source DDL (MySQL or PostgreSQL) and the converted Aurora DSQL "
            "DDL for one table "
            "or view, by name."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "object_name": {"type": "string", "description": "Table or view name."}
            },
            "required": ["object_name"],
        },
    },
    {
        "name": "list_objects_by_status",
        "description": (
            "List assessed source objects, optionally filtered by migration "
            "classification (AUTO, MANUAL, or UNSUPPORTED). A long list comes in pages: "
            "when 'next_offset' is set, call again with that offset for the rest."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "classification": {
                    "type": "string",
                    "enum": ["AUTO", "MANUAL", "UNSUPPORTED"],
                },
                "offset": {"type": "integer", "minimum": 0},
            },
        },
    },
    {
        "name": "get_assessment",
        "description": (
            "Get the compatibility assessment (classification, effort, risk, "
            "recommendation) for one source object by name."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"object_name": {"type": "string"}},
            "required": ["object_name"],
        },
    },
    {
        "name": "get_source_object_detail",
        "description": (
            "Get the real STRUCTURE of one SOURCE table (or view) by name: columns "
            "(name/type/nullable/default/collation/generated), primary key, indexes "
            "(incl. prefix lengths + type), foreign keys (incl. on_delete/on_update "
            "cascade), CHECK constraints, and the partitioned flag. For a VIEW it "
            "returns the definition; for a stored PROCEDURE / FUNCTION / TRIGGER / "
            "EVENT it fetches the actual CREATE body from the live source (read-only), "
            "so you can propose a concrete PL/pgSQL rewrite (or an application-side one) "
            "instead of guessing. Schema/definition only, never any row data. Use it to "
            "name the EXACT offending column/key/FK, or to read a routine's real code."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"object_name": {"type": "string"}},
            "required": ["object_name"],
        },
    },
    {
        "name": "list_unsupported_objects",
        "description": (
            "List the SOURCE objects this tool does not migrate — triggers, stored "
            "procedures/functions (routines), and scheduled events — BY NAME. Aurora "
            "DSQL supports triggers and SQL / PL/pgSQL functions and procedures, so "
            "those are re-created on the target by hand (a trigger only after the data "
            "load); a trigger in triggers_without_dsql_form (a PostgreSQL trigger that "
            "fires on TRUNCATE, which Aurora DSQL lacks) becomes a statement-level "
            "DELETE trigger; one in triggers_off_on_source (disabled or replica-only on "
            "the source) is left out; a routine in routines_without_dsql_form (a PostgreSQL "
            "aggregate or window function, or a function or procedure in a language "
            "other than SQL or PL/pgSQL) has no Aurora DSQL form, and an event moves to "
            "an external scheduler such as Amazon EventBridge Scheduler. Use this to "
            "name the objects and advise how to re-create each. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_validation_summary",
        "description": (
            "Get the latest data-validation result: match verdict, matched/total "
            "tables, and missing/extra row counts. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_validation_mismatches",
        "description": (
            "List the tables that did NOT match in the last data validation — each "
            "with source/target row counts, missing/extra counts, row-count & checksum "
            "match flags, quarantined rows, and any error. Use it to NAME the specific "
            "mismatched tables and reason lag-vs-standing-gap. Counts/verdicts only, "
            "never row data. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_schema_apply_result",
        "description": (
            "List the per-object results of the last Schema Conversion Apply: each "
            "object's status (CREATED / SKIPPED / FAILED) and, for a failure, its error "
            "detail. Use it to NAME the objects whose apply FAILED and why. Names / "
            "statuses / messages only. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_full_load_status",
        "description": (
            "Get Full Load progress (tables done/total/failed, rows loaded) and "
            "whether CDC is streaming. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_failed_full_load_tables",
        "description": (
            "List the Full Load tables that FAILED (each with its latest error message) "
            "and the tables that had rows QUARANTINED (permanently dropped, e.g. a value "
            "over DSQL's ~1 MiB per-value limit). Use it to NAME the specific tables "
            "blocking the migration and to reason about the standing-gap-before-CDC risk. "
            "Names + messages only, never row data. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_cdc_status",
        "description": (
            "Get live CDC (change-data-capture) health: whether the stream is running, "
            "worst replication lag, dead-letter-queue (DLQ) depth with the top poison "
            "tables and their SQLSTATEs, and any detected source SCHEMA DRIFT (kind + "
            "tables). Use it to diagnose CDC silent-data-loss risk (rising DLQ, drift, "
            "stalled sink) and what to fix before cut over. Counts / table names / "
            "SQLSTATEs only, never row data. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_cdc_pipeline_diagnostics",
        "description": (
            "Diagnose WHY CDC is not streaming (or failed to start): the CDC "
            "CloudFormation stack phase + raw status, per-connector state "
            "(RUNNING/FAILED) and, for a stopped connector, the cause matched from its "
            "worker log, a confirmed sink stall (connector RUNNING but applying "
            "nothing), the last CDC deploy action + any FAILED deploy stage, the tail "
            "of the deploy log (already-diagnosed, human-actionable failure text — e.g. "
            "partition-quota exhaustion, missing IAM JAAS, bad source creds), and the "
            "Full Load -> CDC watermark handoff (MySQL binlog file:pos / GTID, or "
            "PostgreSQL WAL LSN; snapshot time, resume mode). Use it when CDC shows "
            "not-streaming or a "
            "deploy failed. All CACHED/local state — states/phases/log text only, never "
            "row data or credentials. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_prerequisite_verdicts",
        "description": (
            "Get the latest prerequisite-check verdicts for Full Load and/or CDC — each "
            "check's status (PASS/FAIL/WARN/INFO/SKIP), whether it is required, and its "
            "detail + remediation. The checks depend on the SOURCE engine: MySQL CDC "
            "needs binlog ROW format / GTID; PostgreSQL CDC needs wal_level=logical, a "
            "replication role/slots, and REPLICA IDENTITY. Common checks: MSK / MSK "
            "Connect availability, target IAM auth, source reachability, replication "
            "grants, primary keys. Plus can_proceed (blocked only by a required FAIL). "
            "Use it "
            "to explain WHY a mode cannot start and exactly how to fix it. Cached from "
            "the last checks the operator ran (empty if none run yet). Verdicts + "
            "English remediation only, never credentials."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["FULL_LOAD", "CDC"],
                    "description": "Limit to one mode; omit for both.",
                }
            },
        },
    },
    {
        "name": "list_cdc_dlq_samples",
        "description": (
            "List a small SAMPLE of the actual CDC dead-letter-queue (DLQ) error "
            "messages — one per distinct (table, SQLSTATE) — with the error code, the "
            "English error text, and when it occurred. Turns 'SQLSTATE 23505 x5' from "
            "get_cdc_status into the concrete reason + how to fix it. The failing row's "
            "primary-key VALUE is deliberately EXCLUDED (Property 7). Names / SQLSTATEs "
            "/ error text only, never row data. No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_target_tables",
        "description": (
            "List the tables and views that currently EXIST on the target Aurora DSQL "
            "cluster (a live, read-only catalog read). No arguments."
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_target_schema",
        "description": (
            "Get the columns (name, type, nullable) and indexes of one table or view "
            "AS IT EXISTS on the target Aurora DSQL cluster, by name (live catalog "
            "read)."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"object_name": {"type": "string"}},
            "required": ["object_name"],
        },
    },
    {
        "name": "count_target_rows",
        "description": (
            "Count the rows currently in one table on the target Aurora DSQL cluster, "
            "by name (a live SELECT COUNT(*); returns only the number, never row data)."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"object_name": {"type": "string"}},
            "required": ["object_name"],
        },
    },
]

# Appended to the general chat's system prompt so the model knows it HAS the tools
# and should call them for specifics + present results visually (Markdown table / SQL).
AI_TOOLS_SYSTEM_HINT = (
    "\n\nYou have read-only tools to look up this migration's REAL, current data "
    "(converted DDL, the assessment, validation results, load status), to DIAGNOSE "
    "failures (why CDC is not streaming / a deploy failed, prerequisite verdicts, Full "
    "Load failed/quarantined tables, actual DLQ error messages), plus a few that "
    "read the LIVE target Aurora DSQL cluster (its existing tables, a table's schema, a "
    "table's row count). When the user asks about specific objects or results, CALL the "
    "tools and answer from the actual values -- never guess or answer generically.\n"
    "Present the result visually: a Markdown table for a list/breakdown, a fenced "
    "```sql block for DDL."
)


def unsupported_objects_note(*, is_postgres: bool) -> str:
    """The ``note`` of ``list_unsupported_objects``: what to do with the triggers,
    routines and events this tool does not migrate, in the source engine's words (the
    gist of Evaluation's ``TRIGGER_UNSUPPORTED`` / ``PROC_PLPGSQL`` / ``EVENT_UNSUPPORTED``
    findings). A PostgreSQL source has no events, and its note never names MySQL."""
    timing = (
        " Create a trigger only after the data load (at cut over for a CDC migration, "
        "after the final drain): the copied rows already hold what the source trigger "
        "did, so a trigger that exists while the tool writes applies it again."
    )
    if is_postgres:
        return (
            "This tool does not migrate these. Aurora DSQL supports triggers and SQL / "
            "PL/pgSQL functions and procedures, so re-create each trigger and routine by "
            "hand from its definition (pg_get_triggerdef(), pg_get_functiondef()), a "
            "trigger after its function." + timing + " A trigger in "
            "triggers_without_dsql_form fires on TRUNCATE, which Aurora DSQL lacks: put "
            "its logic in a statement-level DELETE trigger with the same timing (BEFORE "
            "or AFTER): the application deletes in transactions of at most 3,000 rows, "
            "so it fires once per batch. It also fires on every other DELETE, so make it "
            "act only on the deletes that empty the table (an AFTER trigger can check "
            "that the table is now empty), or run that logic from the application where "
            "it empties the table. Such a trigger that also fires on INSERT, UPDATE or "
            "DELETE is re-created for those without OR TRUNCATE; one that only refuses "
            "TRUNCATE needs no replacement. A trigger in triggers_off_on_source is disabled "
            "or replica-only on the source, so it does not fire for the application there: "
            "leave it out. To keep a disabled one, run ALTER TABLE ... DISABLE TRIGGER right "
            "after creating it. A routine in routines_without_dsql_form "
            "has no Aurora DSQL form: compute an aggregate or window function in a query "
            "or the application, and rewrite a function or procedure in a language other "
            "than SQL or PL/pgSQL in PL/pgSQL, or move its logic to the application."
        )
    return (
        "This tool does not migrate these. Aurora DSQL supports triggers and SQL / "
        "PL/pgSQL functions and procedures, so rewrite each MySQL trigger and routine in "
        "PL/pgSQL and create it by hand." + timing + " Aurora DSQL has no event "
        "scheduler: an event moves to an external scheduler such as Amazon EventBridge "
        "Scheduler (invoking a Lambda function that runs its SQL, or that CALLs a "
        "procedure re-created from its body)."
    )


# The most objects one list tool returns; the count stays exact.
_MAX_LISTED_OBJECTS = 200
# A listing page stays below the tool-result bound (assessment_strategist's 12,000).
_MAX_LISTED_CHARS = 11000

# get_converted_ddl's one-entry memo: the conversion of the current inventory (by identity),
# foreign-key choice and engine -- a lookup used to re-convert the whole schema.
_DDL_TOOL_MEMO: dict = {}

# A value as an error message quotes it: up to the LAST quote of the text, because the value may
# hold quotes that the message does not escape, or to the end when the closing quote is missing
# (a message cut short, a value with a line break).
_QUOTED_VALUE = r'"(?:.*"|.*)'

# What an error's text may carry that is row DATA, not the reason, and what is left of it.
_ROW_VALUES_IN_ERRORS: tuple[tuple[re.Pattern, str], ...] = (
    # The CDC sink's " | pk: id=14" and " | sql: ..." sections, and the "pk[id=14]" that names
    # a row Full Load set aside.
    (re.compile(r"\s*\|\s*pk:[^|]*"), ""),
    (re.compile(r"\s*\|\s*sql:.*", re.DOTALL), ""),
    (re.compile(r"\bpk\[[^\]]*\]"), "pk[...]"),
    # The server's own echo of a row: "Key (email)=(a@b.c) already exists", "Failing row
    # contains (...)" and the lines after the message.
    (re.compile(r"Key \((?P<cols>[^)]*)\)=\([^)]*\)"), r"Key (\g<cols>)=(...)"),
    (re.compile(r"Failing row contains \(.*?\)(?=\.|$)", re.DOTALL), ""),
    (re.compile(r"\s*(?:Detail|DETAIL|Where|CONTEXT):[^\n|]*"), ""),
    # A message that quotes the value it refuses: the value goes, its own words stay.
    # 22P02, 22007, 22008: invalid input syntax for type uuid: "...", date/time field value
    # out of range: "...", malformed array literal: "...".
    (
        re.compile(
            r"(?P<lead>(?:out of range|(?:invalid|malformed|syntax error in)[^\n\[]*?): )"
            + _QUOTED_VALUE,
            re.DOTALL,
        ),
        r'\g<lead>"..."',
    ),
    # 22003: value "..." is out of range for type integer, "1e400" is out of range for type
    # double precision. Such a value is a number, so it holds no quote.
    (
        re.compile(r'(?P<lead>value |: |^)"[^"]*(?:"(?= is out of range)|\Z)'),
        r'\g<lead>"..."',
    ),
    # 22023, text in a timestamptz column: time zone "..." not recognized. 22P02, in a bit one:
    # "z" is not a valid binary digit.
    (
        re.compile(r'(?P<lead>time zone )"[^"]*(?:"(?= not recognized)|\Z)'),
        r'\g<lead>"..."',
    ),
    (re.compile(r'"[^"]*"(?= is not a valid (?:binary|hexadecimal) digit)'), '"..."'),
    (
        re.compile(r"(?P<lead>invalid byte sequence for encoding \S+: )(?:0x[0-9a-fA-F]{2}\s*)+"),
        r'\g<lead>"..."',
    ),
    # psycopg, reading a source value Python has no form for: can't parse date '...',
    # date too large (after year 10K): '...'.
    (
        re.compile(r"(?P<lead>can't parse \w+:? |too (?:large|small) \([^)]*\): )'[^']*(?:'|\Z)"),
        r"\g<lead>'...'",
    ),
)


def ai_safe_error_text(text: str) -> str:
    """``text``, an error's, with every row value removed, for a model (Property 7).

    The failing row's key, the server's echo of a value (its DETAIL, and a message that quotes
    the value it refused) and the statement go; the reason stays. The screen and the error log
    keep the refused value: it is what finds the row at the source. So every error text about
    a row goes through this where it is handed to a model, which also covers a log written by
    an earlier version. Pure."""
    out = text or ""
    for pattern, kept in _ROW_VALUES_IN_ERRORS:
        out = pattern.sub(kept, out)
    return re.sub(r"\s*\|\s*", " | ", re.sub(r"\s+\.$", ".", out)).strip()


def build_ai_tool_executor(
    *,
    session_id: str,
    session_store: object,
    evaluation_store: object,
    schema_conversion_store: object,
    data_migration_store: object,
    validation_store: object,
    job_manager: object,
    full_load_rate_eta: Callable[..., tuple],
) -> Callable[[str, dict], str]:
    """Return the AI DBA's ``execute(name, args) -> str`` tool callable.

    The app wires this once per page from its module-level stores + the Full Load
    rate/ETA helper. The bindings below re-expose those dependencies under the exact
    names the tool bodies use, so the tool logic is identical to when it lived inline
    in ``build_page`` (behavior-preserving extraction).
    """
    # Bind to the names the tool bodies use (identical to app.py's globals), so the
    # executor body is a verbatim move.
    SESSION_STORE = session_store
    EVALUATION_STORE = evaluation_store
    SCHEMA_CONVERSION_STORE = schema_conversion_store
    DATA_MIGRATION_STORE = data_migration_store
    VALIDATION_STORE = validation_store
    JOB_MANAGER = job_manager
    _full_load_rate_eta = full_load_rate_eta

    def _ai_tool_execute(name: str, args: dict) -> str:
        # Run ONE read-only, credential-free AI tool over the UI stores and return a
        # compact JSON string the model can read. Only schema (DDL) / names / counts /
        # verdicts are ever returned -- NEVER row values or credentials (Property 7).
        # A tool must never raise into the chat; any failure degrades to an error JSON.
        import json as _json

        args = args if isinstance(args, dict) else {}
        try:
            if name == "list_converted_tables":
                from dsql_migrator.ui.schema_conversion import selected_object_names

                _ids = SCHEMA_CONVERSION_STORE.get_or_create(
                    session_id
                ).generated_node_ids
                _names = sorted(selected_object_names(_ids)) if _ids else []
                return _json.dumps(
                    {"status": "ok" if _names else "none",
                     "converted": _names, "count": len(_names)}
                )
            if name == "get_converted_ddl":
                from dsql_migrator.core.converter import (
                    SchemaConverter,
                    SchemaConvertOptions,
                )
                from dsql_migrator.core.models import Classification
                from dsql_migrator.ui.schema_conversion import (
                    TABLE_PREFIX,
                    VIEW_PREFIX,
                    generate_previews,
                )

                _obj = str(args.get("object_name", "")).strip()
                if not _obj:
                    return _json.dumps({"status": "error", "message": "object_name required"})
                _ev = EVALUATION_STORE.get_or_create(session_id).result
                _inv = getattr(_ev, "inventory", None) if _ev is not None else None
                if _inv is None:
                    return _json.dumps(
                        {"status": "not_run",
                         "message": "Run Evaluation (Step 1) first to read the source schema."}
                    )
                # Convert with the migration's SOURCE engine so a PostgreSQL source
                # previews with PG (not MySQL) semantics. Through session_source_type, the
                # screen's own rule: a session restored from a snapshot without the source
                # address has no source_config but still knows it is PostgreSQL, and a
                # source_config read with a MySQL fallback converted it as MySQL.
                _stype = session_source_type(SESSION_STORE.get_or_create(session_id))
                # The DDL Schema Conversion shows and applies: its foreign-key choice, and the
                # operator's edit (a primary-key strategy is stored as one) when there is
                # one. Converted once per inventory, not on every lookup.
                _cs = SCHEMA_CONVERSION_STORE.get_or_create(session_id)
                _pfk = bool(getattr(_cs, "preserve_foreign_keys", True))
                # One tuple, swapped whole: sessions on other threads never see half of it.
                _entry = _DDL_TOOL_MEMO.get("entry")
                if _entry and _entry[0] is _inv and _entry[1] == _pfk and _entry[2] is _stype:
                    _res = _entry[3]
                else:
                    _res = SchemaConverter(source_type=_stype).convert(
                        _inv, SchemaConvertOptions(preserve_foreign_keys=_pfk)
                    )
                    _DDL_TOOL_MEMO["entry"] = (_inv, _pfk, _stype, _res)
                _pv = generate_previews(
                    [f"{TABLE_PREFIX}{_obj}", f"{VIEW_PREFIX}{_obj}"],
                    _inv, _res, existence_checker=None, source_type=_stype,
                )
                _p = next((p for p in _pv if p.object_name == _obj), None)
                if _p is None:
                    return _json.dumps({"status": "not_found", "object_name": _obj})
                _edited_of = getattr(_cs, "get_edited_target_ddl", None)
                _edited = _edited_of(_p.object_name) if callable(_edited_of) else None
                _view = next(
                    (v for v in getattr(_res, "views", ()) or () if v.view == _p.object_name),
                    None,
                )
                if _view is not None and not _view.auto_converted:
                    # No apply path creates a view the conversion could not convert, an
                    # edit stored for it included: never reported as what Apply runs. The
                    # remedy is the conversion's own (its last note says why): a view whose
                    # name collides is not re-created by hand, it is renamed on the source,
                    # and a materialized view or foreign table has no view to re-create.
                    # Every reason it is not created, in order (a materialized view whose
                    # name also collides needs both: renaming alone creates nothing) --
                    # never a note on a part of its body, whose 'rewrite it in the target
                    # DDL' would contradict 'an edit is not applied'.
                    from dsql_migrator.core.converter import (
                        VIEW_NOT_CAPTURED_REASON,
                        VIEW_NOT_CONVERTIBLE_REASON,
                    )

                    _reasons = list(dict.fromkeys(
                        w.message for w in _view.warnings
                        if w.classification is Classification.UNSUPPORTED
                        or w.message in (VIEW_NOT_CAPTURED_REASON, VIEW_NOT_CONVERTIBLE_REASON)
                    ))
                    _why = " ".join(_reasons) or "Reimplement it manually on Aurora DSQL."
                    return _json.dumps(
                        {"status": "ok", "object_name": _p.object_name,
                         "source_ddl": _p.source_ddl, "target_ddl": _p.target_ddl,
                         "edited": False,
                         "note": ("This view is not converted: Schema Apply does not create "
                                  "it (an edited target DDL for it is not applied either). "
                                  + _why)}
                    )
                if _edited:
                    # As Schema Conversion shows and Apply / Full Load run it: the stored
                    # text named a pre-rename index and kept foreign keys the operator had
                    # turned off, and a name-collision placeholder ignores any edit.
                    from dsql_migrator.core.converter import (
                        is_name_collision_placeholder,
                        rename_index_script,
                    )
                    from dsql_migrator.ui.schema_conversion_apply import (
                        split_target_ddl_fk_sections,
                    )

                    if is_name_collision_placeholder(_p.target_ddl):
                        _edited = None
                    else:
                        _renames = (getattr(_res, "index_renames", None) or {}).get(_p.object_name)
                        if _renames:
                            _edited = rename_index_script(_edited, _renames)
                        if not _pfk:
                            _edited = split_target_ddl_fk_sections(_edited)[0]
                return _json.dumps(
                    {"status": "ok", "object_name": _p.object_name,
                     "source_ddl": _p.source_ddl,
                     "target_ddl": _edited or _p.target_ddl,
                     "edited": bool(_edited)}
                )
            if name == "list_objects_by_status":
                _ev = EVALUATION_STORE.get(session_id)
                _r = _ev.result if _ev else None
                if _r is None:
                    return _json.dumps({"status": "not_run", "objects": []})
                # The objects the screen counts: never the report's own markers.
                _items = _r.assessment.assessed_items
                _want = str(args.get("classification", "")).strip().upper()
                if _want:
                    _items = [it for it in _items if it.classification.value == _want]
                # Paged to fit the tool-result bound: the count is exact, a page stops at
                # the cap or before the bound would cut it (200 entries outgrew it and the
                # model got ~140 of them, cut mid-entry, under "listed: 200"), and the next
                # offset says where the rest starts.
                try:
                    _offset = max(0, int(args.get("offset") or 0))
                except (TypeError, ValueError):
                    _offset = 0
                _page: list = []
                _size = 200  # the envelope
                for it in _items[_offset:_offset + _MAX_LISTED_OBJECTS]:
                    _entry = {"object_name": it.object_name, "kind": it.kind,
                              "classification": it.classification.value}
                    _size += len(_json.dumps(_entry)) + 2
                    if _size > _MAX_LISTED_CHARS:
                        break
                    _page.append(_entry)
                _next = _offset + len(_page)
                return _json.dumps(
                    {"status": "ok", "count": len(_items), "offset": _offset,
                     "listed": len(_page),
                     "next_offset": _next if _next < len(_items) else None,
                     "truncated": _next < len(_items),
                     "objects": _page}
                )
            if name == "get_assessment":
                _ev = EVALUATION_STORE.get(session_id)
                _r = _ev.result if _ev else None
                if _r is None:
                    return _json.dumps({"status": "not_run"})
                _obj = str(args.get("object_name", "")).strip().lower()
                _m = next(
                    (it for it in _r.assessment.items if it.object_name.lower() == _obj),
                    None,
                )
                if _m is None:
                    return _json.dumps(
                        {"status": "not_found", "object_name": args.get("object_name")}
                    )
                return _json.dumps(
                    {"status": "ok", "object_name": _m.object_name, "kind": _m.kind,
                     "classification": _m.classification.value,
                     "effort": _m.effort.value if _m.effort else None,
                     "risk": _m.risk, "recommendation": _m.recommendation}
                )
            if name == "get_source_object_detail":
                # Real STRUCTURE of one source table/view (schema only, never rows):
                # columns/types/nullability/defaults/collation, PK, indexes (incl.
                # prefix lengths + type), FKs (incl. cascade actions), CHECKs. Lets a
                # chat name the EXACT offending column/key instead of parsing DDL text.
                _obj = str(args.get("object_name", "")).strip()
                if not _obj:
                    return _json.dumps({"status": "error", "message": "object_name required"})
                _ev = EVALUATION_STORE.get(session_id)
                _r = _ev.result if _ev else None
                _inv = getattr(_r, "inventory", None) if _r is not None else None
                if _inv is None:
                    return _json.dumps(
                        {"status": "not_run",
                         "message": "Run Evaluation (Step 1) first to read the source schema."}
                    )
                _key = _obj.lower()
                # Compared on the name with any SIGNATURE stripped from BOTH sides. A
                # PostgreSQL routine's inventory name now carries its identity arguments
                # (``app.fn(a integer)``), so the friendly name an operator or the model says
                # -- ``fn``, or ``app.fn`` -- has to resolve. Taking the last dot-segment of
                # the WHOLE string instead made a schema-qualified argument type
                # cross-match: the tail of ``app.f(b geo.point)`` is ``point)``, which also
                # ends ``app.f(a geo.point)``, so asking for one overload returned the other.
                _key_base = _key.split("(", 1)[0]
                _tail_base = _key_base.rsplit(".", 1)[-1]

                def _matches(_n: str) -> bool:
                    _nl = _n.lower()
                    if _nl == _key:
                        return True
                    # A SIGNATURE was supplied: match it exactly, so asking for one overload
                    # never resolves to another.
                    if _key != _key_base:
                        return False
                    _n_base = _nl.split("(", 1)[0]
                    return _n_base == _key_base or _n_base.rsplit(".", 1)[-1] == _tail_base

                _t = next((t for t in _inv.tables if _matches(t.name)), None)
                if _t is None:
                    _v = next((v for v in _inv.views if _matches(v.name)), None)
                    if _v is not None:
                        return _json.dumps(
                            {"status": "ok", "object_name": _v.name, "kind": "view",
                             "definition": (_v.definition or "")[:4000]}
                        )
                    # Not a table/view: a stored procedure / function / trigger / event
                    # has no body in the inventory (only its name+kind). Fetch the real
                    # CREATE body from the LIVE source (read-only SHOW CREATE) using the
                    # session's in-memory credentials, so the chat can reason over the
                    # actual code (e.g. propose a PL/pgSQL rewrite of a MySQL procedure).
                    # On-demand + best-effort: if the source is
                    # not connected in this session, fall back to name/kind only.
                    for _pool in (_inv.routines, _inv.triggers, _inv.events):
                        _o = next((o for o in _pool if _matches(o.name)), None)
                        if _o is None:
                            continue
                        _st = SESSION_STORE.get_or_create(session_id)
                        _sc = getattr(_st, "source_config", None)
                        _body = None
                        if _sc is not None:
                            try:
                                from dsql_migrator.core.introspector import (
                                    SourceIntrospector,
                                )
                                from dsql_migrator.ui.connect import (
                                    make_source_engine_factory,
                                )

                                _body = SourceIntrospector(
                                    engine_factory=make_source_engine_factory(
                                        _st.source_password
                                    )
                                ).fetch_object_definition(_sc, _o.name, _o.object_type)
                            except Exception:  # noqa: BLE001 - best-effort live fetch
                                _body = None
                        _out = {
                            "status": "ok", "object_name": _o.name,
                            "kind": _o.object_type.value.lower(),
                            # Why a PostgreSQL routine or trigger has no Aurora DSQL form
                            # as it is ("LANGUAGE plperl function", "aggregate",
                            # "TRUNCATE trigger"), known without the live body.
                            **(
                                {"unsupported_kind": _o.unsupported_kind}
                                if getattr(_o, "unsupported_kind", None)
                                else {}
                            ),
                            # "disabled" or "replica only": the application's writes do
                            # not fire it on the source.
                            **(
                                {"source_state": _o.source_state}
                                if getattr(_o, "source_state", None)
                                else {}
                            ),
                            "definition": (_body or "")[:8000],
                        }
                        if not _body:
                            _out["note"] = (
                                "Source body unavailable (reconnect on Connect so the "
                                "source credentials are in memory, or the object may be "
                                "gone / lack privilege). Reason from name and kind only."
                            )
                        return _json.dumps(_out)
                    return _json.dumps({"status": "not_found", "object_name": _obj})
                return _json.dumps(
                    {"status": "ok", "object_name": _t.name, "kind": "table",
                     "primary_key": list(_t.primary_key),
                     "auto_increment_column": _t.auto_increment_column,
                     "partitioned": _t.partitioned,
                     "columns": [
                         {"name": c.name, "type": c.mysql_type, "nullable": c.nullable,
                          "default": c.default, "collation": c.collation,
                          "generated": c.generated,
                          "auto_update_timestamp": c.auto_update_timestamp,
                          # PostgreSQL 18, named when set (G167): NOT NULL ... NOT VALID.
                          **({"not_null_not_valid": True} if c.not_null_not_valid else {})}
                         for c in _t.columns
                     ],
                     "indexes": [
                         {"name": i.name, "columns": list(i.columns), "unique": i.unique,
                          "index_type": i.index_type,
                          "prefix_lengths": dict(i.prefix_lengths),
                          # PostgreSQL 15+, named when set: kept on the target (G151).
                          **({"nulls_not_distinct": True} if i.nulls_not_distinct else {})}
                         for i in _t.indexes
                     ],
                     "foreign_keys": [
                         {"name": f.name, "columns": list(f.columns),
                          "referenced_table": f.referenced_table,
                          "referenced_columns": list(f.referenced_columns),
                          "on_delete": f.on_delete, "on_update": f.on_update,
                          # PostgreSQL only, named when set (G152): kept on the target,
                          # except NOT ENFORCED, which is not created.
                          **({"deferrable": True} if f.is_deferrable else {}),
                          **({"initially_deferred": True} if f.initially_deferred else {}),
                          **({"match_full": True} if f.match_full else {}),
                          **({"enforced": False} if not f.enforced else {}),
                          **({"period": True} if f.period else {})}
                         for f in _t.foreign_keys
                     ],
                     "check_constraints": [
                         {"name": ck.name, "expression": ck.expression}
                         for ck in _t.check_constraints
                     ],
                     # PostgreSQL rules Aurora DSQL cannot enforce (G151); an exclusion
                     # constraint's index is not under "indexes".
                     "exclusion_constraints": [
                         {"name": x.name, "definition": x.definition}
                         for x in _t.exclusion_constraints
                     ],
                     "temporal_keys": [
                         {"name": k.name, "definition": k.definition, "primary": k.primary}
                         for k in _t.temporal_keys
                     ],
                     # DEFERRABLE keys (G152): created as ordinary, immediate ones.
                     "deferrable_keys": [
                         {"name": k.name, "definition": k.definition, "primary": k.primary}
                         for k in _t.deferrable_keys
                     ],
                     "expression_indexes": list(_t.expression_indexes)}
                )
            if name == "list_unsupported_objects":
                _ev = EVALUATION_STORE.get(session_id)
                _r = _ev.result if _ev else None
                _inv = getattr(_r, "inventory", None) if _r is not None else None
                if _inv is None:
                    return _json.dumps(
                        {"status": "not_run",
                         "message": "Run Evaluation (Step 1) first to read the source."}
                    )
                from dsql_migrator.core.models import SourceType

                # The note in the migration's own engine (a PostgreSQL chat never reads
                # "MySQL"): what Evaluation's findings on these objects say, in brief.
                _pg = (
                    session_source_type(SESSION_STORE.get_or_create(session_id))
                    is SourceType.POSTGRES
                )
                return _json.dumps(
                    {"status": "ok",
                     "triggers": [t.name for t in _inv.triggers],
                     # A PostgreSQL trigger that fires on TRUNCATE: no Aurora DSQL form
                     # as it is (it becomes a statement-level DELETE trigger).
                     "triggers_without_dsql_form": [
                         t.name for t in _inv.triggers
                         if getattr(t, "unsupported_kind", None)
                         and not getattr(t, "source_state", None)
                     ],
                     # A PostgreSQL trigger that does not fire for the application on the
                     # source: left out, whatever it fires on.
                     "triggers_off_on_source": [
                         {"name": t.name, "source_state": t.source_state}
                         for t in _inv.triggers if getattr(t, "source_state", None)
                     ],
                     "routines": [r.name for r in _inv.routines],
                     # A PostgreSQL aggregate or window function, or a function or
                     # procedure in a language other than SQL or PL/pgSQL: no Aurora
                     # DSQL form.
                     "routines_without_dsql_form": [
                         r.name for r in _inv.routines
                         if getattr(r, "unsupported_kind", None)
                     ],
                     "events": [e.name for e in _inv.events],
                     "note": unsupported_objects_note(is_postgres=_pg)}
                )
            if name == "get_validation_summary":
                from dsql_migrator.ui.validation import summarize_validation

                _rep = VALIDATION_STORE.get_or_create(session_id).result
                if _rep is None:
                    return _json.dumps({"status": "not_run"})
                _s = summarize_validation(_rep)
                return _json.dumps(
                    {"status": "ok", "is_match": _s.is_match,
                     "matched_tables": _s.matched_tables, "total_tables": _s.total_tables,
                     "mismatched_tables": _s.mismatched_tables,
                     "missing_on_target": _s.missing_on_target,
                     "extra_on_target": _s.extra_on_target, "mode": _s.mode}
                )
            if name == "list_validation_mismatches":
                _rep = VALIDATION_STORE.get_or_create(session_id).result
                if _rep is None:
                    return _json.dumps({"status": "not_run"})
                _bad: list[dict] = []
                for _it in _rep.items:
                    if getattr(_it, "matched", True):
                        continue
                    _src = getattr(_it, "source_row_count", None)
                    _tgt = getattr(_it, "target_row_count", None)
                    _have = _src is not None and _tgt is not None
                    _bad.append(
                        {"table": _it.table,
                         "source_row_count": _src, "target_row_count": _tgt,
                         "missing_on_target": max(0, _src - _tgt) if _have else None,
                         "extra_on_target": max(0, _tgt - _src) if _have else None,
                         "row_count_match": getattr(_it, "row_count_match", None),
                         "checksum_match": getattr(_it, "checksum_match", None),
                         "rows_quarantined": getattr(_it, "rows_quarantined", None),
                         "error": ai_safe_error_text(
                             str(getattr(_it, "error", "") or "")
                         )[:300] or None,
                         # G140: why a table whose data may match is still not matched.
                         "orphan_check_error": ai_safe_error_text(
                             str(getattr(_it, "orphan_check_error", "") or "")
                         )[:300] or None}
                    )
                return _json.dumps(
                    {"status": "ok", "mismatched_count": len(_bad),
                     "mismatches": _bad[:50]}
                )
            if name == "get_schema_apply_result":
                _res = SCHEMA_CONVERSION_STORE.get_or_create(session_id).apply_results
                if not _res:
                    return _json.dumps(
                        {"status": "not_run", "message": "No schema apply has run yet."}
                    )
                return _json.dumps(
                    {"status": "ok",
                     "objects": [
                         {"object_name": r.object_name, "status": r.status.value,
                          "detail": (str(getattr(r, "detail", "") or "")[:300]) or None}
                         for r in _res
                     ],
                     "failed": [
                         r.object_name for r in _res if r.status.value == "FAILED"
                     ]}
                )
            if name == "get_full_load_status":
                from dsql_migrator.ui.data_migration import (
                    _current_job,
                    summarize_progress,
                )

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _job = _current_job(JOB_MANAGER, _dm.job_id)
                _out: dict = {"status": "ok", "full_load": None}
                if _job is not None and hasattr(_job, "chunks"):
                    _fl = summarize_progress(_job)
                    _fl_running = (_fl.in_progress_tables + _fl.pending_tables) > 0
                    _fl_rate, _fl_eta = _full_load_rate_eta(
                        _job, _fl, running=_fl_running
                    )
                    _chunks = list(getattr(_job, "chunks", []) or [])
                    _out["full_load"] = {
                        "total_tables": _fl.total_tables, "done_tables": _fl.done_tables,
                        "failed_tables": _fl.failed_tables,
                        "in_progress_tables": _fl.in_progress_tables,
                        "pending_tables": _fl.pending_tables,
                        "rows_loaded": _fl.rows_loaded,
                        # Skipped = already-present (ON CONFLICT DO NOTHING); quarantined
                        # = permanently DROPPED (a real data gap CDC won't backfill).
                        "rows_skipped": sum(
                            int(getattr(c, "rows_skipped", 0) or 0) for c in _chunks
                        ),
                        "rows_quarantined": sum(
                            int(getattr(c, "rows_quarantined", 0) or 0) for c in _chunks
                        ),
                        "throttled_tables": len(
                            getattr(_job, "throttled_tables", []) or []
                        ),
                        "progress_pct": round(_fl.progress_pct, 1),
                        "running": _fl_running,
                        "rows_per_sec": round(_fl_rate) if _fl_rate else None,
                        "eta": _fl_eta or None,
                    }
                _out["cdc_streaming"] = bool(cdc_streaming_started(_dm, JOB_MANAGER))
                return _json.dumps(_out)
            if name == "list_failed_full_load_tables":
                from dsql_migrator.ui.data_migration import _current_job
                from dsql_migrator.ui.data_migration._cdc_status import (
                    full_load_latest_messages_for,
                )
                from dsql_migrator.ui.data_migration._models import is_quarantine_message

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _job = _current_job(JOB_MANAGER, _dm.job_id)
                if _job is None or not hasattr(_job, "chunks"):
                    return _json.dumps(
                        {"status": "not_run", "message": "No Full Load has run yet."}
                    )
                try:
                    # The _for variant resolves the retry lineage. With the bare job id
                    # the model was handed "error": "" for exactly the tables the retry
                    # did not re-run -- while the screen beside it showed the reason.
                    _msgs = full_load_latest_messages_for(
                        getattr(_dm, "error_log", None), _job
                    )
                except Exception:  # noqa: BLE001
                    _msgs = {}
                _chunks = list(getattr(_job, "chunks", []) or [])
                # Per-table failure detail: attempts (retries) + what got loaded /
                # skipped / permanently dropped, so the chat can reason lag vs gap.
                _failed = [
                    {"table": c.chunk_id,
                     "error": ai_safe_error_text(str(_msgs.get(c.chunk_id, "")))[:500],
                     "attempts": int(getattr(c, "attempts", 0) or 0),
                     "rows_loaded": int(getattr(c, "rows_loaded", 0) or 0),
                     "rows_skipped": int(getattr(c, "rows_skipped", 0) or 0),
                     "rows_quarantined": int(getattr(c, "rows_quarantined", 0) or 0)}
                    for c in _chunks
                    if getattr(c, "status", "") == "FAILED"
                ]
                # Quarantined tables: union of the per-chunk counter (authoritative) and
                # the legacy message-prefix detection, with the dropped-row count.
                _by_id = {c.chunk_id: c for c in _chunks}
                _quar_names = {
                    t for t, m in _msgs.items() if is_quarantine_message(m)
                }
                _quar_names |= {
                    c.chunk_id for c in _chunks
                    if int(getattr(c, "rows_quarantined", 0) or 0) > 0
                }
                _quarantined = [
                    {"table": t,
                     "rows_quarantined": int(
                         getattr(_by_id.get(t), "rows_quarantined", 0) or 0
                     )}
                    for t in sorted(_quar_names)
                ]
                return _json.dumps(
                    {"status": "ok", "failed": _failed, "failed_count": len(_failed),
                     "quarantined_tables": _quarantined,
                     "note": ("Failed and quarantined tables are STANDING gaps CDC will "
                              "NOT backfill — resolve them (reload after fixing the "
                              "cause, or accept the gap) before starting CDC.")}
                )
            if name == "get_cdc_status":
                # All reads are LOCAL/cached (the DLQ error log + cached lag + streaming
                # state) -- never a fresh AWS metric fetch per question.
                from collections import Counter

                from dsql_migrator.ui.data_migration._cdc_status import (
                    cdc_dlq_dropped_count,
                    cdc_dlq_records,
                    cdc_dlq_summary,
                    cdc_error_log_key,
                    cdc_schema_drift_summary,
                )

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _streaming = bool(cdc_streaming_started(_dm, JOB_MANAGER))
                _key = cdc_error_log_key(_dm)
                try:
                    _dlq = cdc_dlq_summary(_dm, _key)
                    _records = cdc_dlq_records(_dm, _key)
                    _drift = list(cdc_schema_drift_summary(_dm, _key))
                except Exception:  # noqa: BLE001
                    _dlq, _records, _drift = None, [], []
                _by_table = dict(getattr(_dlq, "errors_by_table", {}) or {})
                _poison = sorted(
                    _by_table.items(), key=lambda kv: kv[1], reverse=True
                )[:10]
                _sqlstates = Counter(
                    str(getattr(r, "error_code", "") or "")
                    for r in _records
                    if getattr(r, "error_code", None)
                ).most_common(5)
                _lag = getattr(_dm, "cdc_replication_lag_by_table", {}) or {}
                _max_lag = max((int(v) for v in _lag.values()), default=None)
                # The source-schema re-check's findings (no dead letter needed): open first,
                # bounded. Names and kind codes only (value-free).
                _schema = getattr(_dm, "cdc_catalog_drift_findings", None) or {}
                _schema_rows = sorted(
                    (
                        {"table": t, "kinds": list(getattr(f, "kinds", None) or ()),
                         "open": getattr(f, "resolved_at", None) is None}
                        for t, f in _schema.items()
                    ),
                    key=lambda r: (not r["open"], r["table"]),
                )
                # The dead-lettered tables the CDC step calls verified by CHECKSUM (the
                # cut-over dead-letter rule, whatever else holds them), so the assistant never
                # advises reloading one again for a target-side dead letter (or deleting a
                # TRUNCATE's rows); the note keeps any other kind's own fix, as the banner's
                # per-group rule does, and still_held_by names an open REPLICA IDENTITY /
                # source schema finding that still holds one at Cut over, as the banner's
                # Verified notice does. Best effort: unknown -> none.
                try:
                    from dsql_migrator.ui.cdc_dlq_gate import (
                        cdc_dlq_open_finding_holds,
                        cdc_dlq_proven_tables,
                    )

                    _verified = cdc_dlq_proven_tables(
                        _dm, VALIDATION_STORE.get_or_create(session_id)
                    )
                    _still_held = cdc_dlq_open_finding_holds(_dm, _verified)
                    _resolved_rows = [
                        {"table": t, "checksum_compared_from": s.isoformat(),
                         **({"still_held_by": list(_still_held[t])}
                            if t in _still_held else {})}
                        for t, s in sorted(_verified.items())
                    ]
                except Exception:  # noqa: BLE001
                    _resolved_rows = []
                return _json.dumps(
                    {"status": "ok", "streaming": _streaming,
                     "dlq_depth": int(getattr(_dlq, "total_errors", 0) or 0),
                     "poison_tables": [
                         {"table": t, "count": c} for t, c in _poison
                     ],
                     "top_sqlstates": [
                         {"sqlstate": s, "count": c} for s, c in _sqlstates
                     ],
                     # The records behind them are the newest of a larger depth.
                     **({"top_sqlstates_cover_newest": len(_records)}
                        if cdc_dlq_dropped_count(_records) else {}),
                     "schema_drift": [
                         {"table": d.table, "kind": d.kind, "count": d.count,
                          # The value-free names the group's reasons give (never a value):
                          # a check-violation's CHECK constraint or a unique-conflict's unique
                          # index (constraints), otherwise columns (a value-fit
                          # "<column> <type>", a 23502's column).
                          **({("constraints"
                               if d.kind in ("check-violation", "unique-conflict")
                               else "columns"):
                              list(d.columns)}
                             if getattr(d, "columns", None) else {}),
                          **({"codes": list(d.codes)} if getattr(d, "codes", None) else {})}
                         for d in _drift
                     ],
                     "max_replication_lag_ms": _max_lag,
                     "replication_lag_read_failed": bool(
                         getattr(_dm, "cdc_lag_read_failed", False)
                     ),
                     "source_schema_changes": _schema_rows[:20],
                     "source_schema_changes_total": len(_schema_rows),
                     "resolved_tables": _resolved_rows[:20],
                     "resolved_tables_total": len(_resolved_rows),
                     "note": ("DLQ poison rows + detected schema drift are silent "
                              "data-loss risks — resolve before cut over, except "
                              "resolved_tables: each matched by CHECKSUM in a Validation "
                              "comparison started after its last dead letter, so Cut "
                              "over's dead-letter check no longer holds it, and its "
                              "unique-conflict, missing-table, unbindable-value or "
                              "source-truncate dead letters need no repair (do not advise a "
                              "reload or a delete for them; any other kind listed for it "
                              "keeps its own fix; one with still_held_by is still held at "
                              "Cut over by its open REPLICA IDENTITY or source schema "
                              "finding, which keeps its own fix). SQLSTATEs: "
                              "42703 = column added/renamed at the source; 23502 = a "
                              "NOT NULL column got no value (dropped or excluded "
                              "column) or got NULL (source now allows NULL: ALTER "
                              "COLUMN ... DROP NOT NULL); 42804/42883 = type changed "
                              "at the source, or chosen in Schema Conversion where the "
                              "deployed sink plugin is older than v61 (recreate the table; "
                              "there is no ALTER COLUMN TYPE; for a chosen type, set it back "
                              "to varchar or text, or redeploy CDC infrastructure); "
                              "42P10 = the records' key no longer matches the primary "
                              "key (every insert/update lost; restore the key or "
                              "recreate); 428C9 = a GENERATED target column was sent a "
                              "value (not a source change; ALTER COLUMN ... DROP "
                              "EXPRESSION); 23514 = a CHECK (the tool's ENUM port) "
                              "rejected a value (DROP CONSTRAINT, then ADD CONSTRAINT "
                              "... CHECK (...) NOT VALID); 22001/22003 = too long / out "
                              "of range for the Aurora DSQL type (recreate with a type "
                              "that holds it); 22P02 = malformed value; 23505 = "
                              "duplicate key (a change that reached Aurora DSQL before the "
                              "one freeing the value, a replayed row, or the source dropped "
                              "or relaxed a UNIQUE index Aurora DSQL still has: drop it there "
                              "too). "
                              "source_schema_changes come from the tool's re-read of the "
                              "source catalog (no dead letter needed); an open one holds "
                              "Cut over. A null max_replication_lag_ms is NOT zero lag: the "
                              "sink reports lag only while it applies changes (nothing "
                              "waiting, or a stopped sink), or the read failed.")}
                )
            if name == "get_cdc_pipeline_diagnostics":
                # Why CDC is not streaming / a deploy failed. All CACHED/local state:
                # connector states, sink-stall flag, CFN stack phase, the failed deploy
                # stage + deploy-log tail, and the Full Load -> CDC watermark handoff.
                from dsql_migrator.ui.data_migration import _current_job
                from dsql_migrator.ui.data_migration._cdc_status import (
                    cdc_stack_has_streamed,
                )

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _streaming = bool(cdc_streaming_started(_dm, JOB_MANAGER))
                _view = getattr(_dm, "cdc_status_view", None)
                _conn_states = dict(getattr(_view, "connector_states", {}) or {})
                _act = getattr(_dm, "cdc_activity", None)
                _deploy_job = _current_job(
                    JOB_MANAGER, getattr(_dm, "cdc_deploy_job_id", None)
                )
                _failed_stage = None
                if _deploy_job is not None and hasattr(_deploy_job, "chunks"):
                    _failed_stage = next(
                        (c.chunk_id for c in _deploy_job.chunks
                         if getattr(c, "status", "") == "FAILED"),
                        None,
                    )
                try:
                    _log = _dm.get_cdc_deploy_log()
                except Exception:  # noqa: BLE001
                    _log = []
                _log_lines = [str(m) for _ts, m in _log]
                _err_lines = [ln for ln in _log_lines if "ERROR" in ln.upper()]
                _log_tail = (_err_lines or _log_lines)[-8:]
                _fl_job = _current_job(JOB_MANAGER, getattr(_dm, "job_id", None))
                _wm = getattr(_fl_job, "watermark", None) if _fl_job is not None else None
                _handoff = None
                if _wm is not None:
                    _snap = getattr(_wm, "snapshot_timestamp", None)
                    _handoff = {
                        # MySQL source watermark fields...
                        "binlog_file": getattr(_wm, "binlog_file", None),
                        "binlog_position": getattr(_wm, "binlog_position", None),
                        "has_gtid": bool(getattr(_wm, "gtid_executed", None)),
                        # ...and the PostgreSQL source watermark (WAL LSN). Both are
                        # always present so the tool works for either source engine;
                        # the one that does not apply is null.
                        "wal_lsn": getattr(_wm, "wal_lsn", None),
                        "snapshot_timestamp": _snap.isoformat() if _snap else None,
                    }
                try:
                    # CALL it. `cdc_start_mode` is a method, so binding it without the
                    # parentheses put a bound method in the payload and `json.dumps` below
                    # raised "Object of type method is not JSON serializable" -- for EVERY
                    # session, on every invocation, swallowed by this tool's catch-all into
                    # a bare "tool lookup failed". The whole CDC diagnostic was dead, which
                    # is invisible in tests because nothing asserts the tool's happy path
                    # serialises.
                    _resume_mode = _dm.cdc_start_mode()
                except Exception:  # noqa: BLE001
                    _resume_mode = None
                return _json.dumps(
                    {"status": "ok", "streaming": _streaming,
                     "stack_phase": getattr(_dm, "cdc_stack_phase", None),
                     "stack_status": getattr(_dm, "cdc_stack_phase_status", None),
                     "connector_states": _conn_states,
                     # Why a stopped connector stopped, from its worker log: the short
                     # headline only (value-free), never the runbook or the log.
                     "connector_failure_causes": {
                         str(n): str(getattr(d, "headline", "") or "")
                         for n, d in (
                             getattr(_dm, "cdc_connector_diagnoses", None) or {}
                         ).items()
                     },
                     "sink_stall_confirmed": bool(
                         getattr(_act, "sink_stall_confirmed", False)
                     ),
                     "sink_stall_unresolved": bool(
                         getattr(_act, "sink_stall_unresolved", False)
                     ),
                     "deploy_action": getattr(_dm, "cdc_action_kind", None),
                     "failed_deploy_stage": _failed_stage,
                     "deploy_log_tail": _log_tail,
                     "watermark_handoff": _handoff,
                     # G25: on a stack that has streamed (or rolled back a Start), Start
                     # CDC continues from its committed position, not the watermark.
                     "stack_has_streamed": bool(cdc_stack_has_streamed(_dm)),
                     "resume_mode": _resume_mode,
                     "note": ("If streaming is false: check stack_phase (deployed?), "
                              "connector_states (any FAILED?), failed_deploy_stage + "
                              "deploy_log_tail (why the deploy stopped). "
                              "sink_stall_confirmed = connector RUNNING but nothing "
                              "applied (silent data loss). sink_stall_unresolved = that "
                              "stall is no longer measured (the source went quiet or a "
                              "rate is unknown) but nothing shows that the sink resumed: "
                              "changes may still be waiting. watermark_handoff is the start "
                              "point a first Start CDC seeds; on a stack that has streamed "
                              "(stack_has_streamed) Start CDC continues from its committed "
                              "position instead, and refuses a newer start point until the "
                              "CDC infrastructure is deleted and deployed again. "
                              "connector_failure_causes names why a stopped connector "
                              "stopped; the CDC step shows the steps to take.")}
                )
            if name == "get_prerequisite_verdicts":
                from dsql_migrator.core.models import MigrationMode

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _want = str(args.get("mode", "") or "").upper()
                _modes = (
                    [MigrationMode(_want)]
                    if _want in ("FULL_LOAD", "CDC")
                    else [MigrationMode.FULL_LOAD, MigrationMode.CDC]
                )
                _reports: dict = {}
                for _m in _modes:
                    _rep = _dm.get_prereq_report(_m)
                    if _rep is None:
                        _reports[_m.value] = {"status": "not_run"}
                        continue
                    _reports[_m.value] = {
                        "status": "ok",
                        "can_proceed": bool(_rep.can_proceed),
                        "checks": [
                            {"check_id": str(getattr(r.check_id, "value", r.check_id)),
                             "title": r.title,
                             "status": str(getattr(r.status, "value", r.status)),
                             "required": bool(r.required),
                             "target": r.target,
                             "detail": str(r.detail or "")[:400],
                             "remediation": str(r.remediation or "")[:400]}
                            for r in _rep.results
                        ],
                    }
                return _json.dumps(
                    {"status": "ok", "reports": _reports,
                     "note": ("can_proceed is false only when a REQUIRED check FAILED. "
                              "INFO = expected/no-action (e.g. GTID off, MSK created at "
                              "deploy time). Use remediation for the fix. 'not_run' "
                              "means the operator hasn't run checks for that mode yet.")}
                )
            if name == "list_cdc_dlq_samples":
                from dsql_migrator.ui.data_migration._cdc_status import (
                    cdc_dlq_records,
                    cdc_dlq_shown_message,
                    cdc_error_log_key,
                )

                _dm = DATA_MIGRATION_STORE.get_or_create(session_id)
                _key = cdc_error_log_key(_dm)
                try:
                    _records = list(cdc_dlq_records(_dm, _key))
                except Exception:  # noqa: BLE001
                    _records = []
                _seen: set = set()
                _samples: list[dict] = []
                for r in _records:
                    _code = str(getattr(r, "error_code", "") or "")
                    _tbl = str(getattr(r, "table", "") or "")
                    if (_tbl, _code) in _seen:
                        continue
                    _seen.add((_tbl, _code))
                    _occ = getattr(r, "occurred_at", None)
                    # NB: the failing row's primary-key VALUE (r.pk) is intentionally
                    # NOT included -- error text + code only (Property 7). The text is the
                    # record list's (no source TRUNCATE "reload ... on the Full Load step").
                    _samples.append(
                        {"table": _tbl, "sqlstate": _code,
                         "message": ai_safe_error_text(cdc_dlq_shown_message(r))[:400],
                         "occurred_at": _occ.isoformat() if _occ else None}
                    )
                    if len(_samples) >= 20:
                        break
                return _json.dumps(
                    {"status": "ok" if _samples else "none",
                     "sample_count": len(_samples), "samples": _samples,
                     "note": ("One sample per (table, SQLSTATE). Dead-lettered rows are "
                              "NOT applied to the target; fix the cause (source data / "
                              "schema drift), then re-load the affected rows if needed.")}
                )
            # --- LIVE target Aurora DSQL reads (read-only; schema/counts only) ------
            if name in ("list_target_tables", "get_target_schema", "count_target_rows"):
                _st = SESSION_STORE.get_or_create(session_id)
                _tc = getattr(_st, "target_config", None)
                if _tc is None or not getattr(_st, "target_verified", False):
                    return _json.dumps(
                        {"status": "not_connected",
                         "message": "Connect and verify the target on Connect first."}
                    )
                from dsql_migrator.ui.evaluation import _default_target_browser_factory

                _profile = getattr(_st, "aws_profile", None)
                _inv = _default_target_browser_factory(_profile).browse(_tc)
                _rels = [
                    r
                    for sch in _inv.schemas
                    for r in (list(sch.tables) + list(sch.views))
                ]
                if name == "list_target_tables":
                    _shown_rels = _rels[:_MAX_LISTED_OBJECTS]
                    return _json.dumps(
                        {"status": "ok", "count": len(_rels),
                         "listed": len(_shown_rels), "truncated": len(_rels) > len(_shown_rels),
                         "objects": [
                             {"name": r.qualified_name, "kind": r.kind.value}
                             for r in _shown_rels
                         ]}
                    )
                _obj = str(args.get("object_name", "")).strip().lower()
                _rel = next(
                    (r for r in _rels
                     if r.name.lower() == _obj or r.qualified_name.lower() == _obj),
                    None,
                )
                if _rel is None:
                    return _json.dumps(
                        {"status": "not_found", "object_name": args.get("object_name"),
                         "message": "No such table/view exists on the target yet."}
                    )
                if name == "get_target_schema":
                    return _json.dumps(
                        {"status": "ok", "name": _rel.qualified_name,
                         "kind": _rel.kind.value,
                         "columns": [
                             {"name": c.name, "type": c.data_type, "nullable": c.nullable}
                             for c in _rel.columns
                         ],
                         "indexes": [
                             {"name": i.name, "unique": i.unique} for i in _rel.indexes
                         ]}
                    )
                # count_target_rows: a live COUNT(*) with catalog-resolved, quoted
                # identifiers (injection-safe) -- returns only the number, no row data.
                from psycopg import sql as _sql

                from dsql_migrator.core.target_connection import DsqlConnector

                _conn = DsqlConnector(_tc, aws_profile=_profile).connect()
                try:
                    with _conn.cursor() as _cur:
                        _cur.execute(
                            _sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                                _sql.Identifier(_rel.schema_name),
                                _sql.Identifier(_rel.name),
                            )
                        )
                        _row = _cur.fetchone()
                finally:
                    try:
                        _conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                return _json.dumps(
                    {"status": "ok", "name": _rel.qualified_name,
                     "row_count": int(_row[0]) if _row else 0}
                )
            return _json.dumps({"status": "error", "message": f"unknown tool {name}"})
        except Exception:  # noqa: BLE001 - a tool must never break the chat
            return _json.dumps({"status": "error", "message": "tool lookup failed"})

    return _ai_tool_execute
