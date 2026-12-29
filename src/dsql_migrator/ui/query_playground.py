# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Query Converter screen (Optional tools): convert + test a MySQL query on DSQL.

Named "Query Converter" in the UI. The module/identifiers keep the older
"query_playground" name (renaming the files is a wider, purely mechanical change), so
expect that spelling throughout the code -- they are the same screen. The user-facing
name deliberately avoids "validation": that is Step 4's own name for comparing MIGRATED
DATA (COUNT(*)/checksum/PK reconciliation), and reusing it made this optional tool read
as a repeat of a workflow step. Conversion is also the screen's only always-available
action, and it pairs with Step 2's "Schema Conversion".

A standalone, optional tool (not part of the four-step migration) where a user
pastes a real MySQL statement and sees:

1. how it converts to Aurora DSQL (PostgreSQL) -- the original and converted SQL
   side by side, plus any conversion warnings (row-lock notes, unconvertible
   idioms) -- via :class:`~dsql_migrator.core.query_converter.QueryConverter`, and
2. (optionally) whether the converted statement actually runs on the target,
   probed non-destructively by
   :func:`~dsql_migrator.core.query_playground.probe_statement`: a ``SELECT`` is
   ``EXPLAIN``-validated read-only, ``DDL`` is executed as a rolled-back dry run,
   and ``DML`` is never executed against the (production) target.

It is a *playground*: nothing it does mutates the source (it never touches the
source at all) or persists to the target. The conversion is pure and always
available; the "Test on target" action requires a verified target connection.

As with the workflow step screens, the run orchestration and presentation
helpers here are independent of NiceGUI so they can be unit tested directly; only
:func:`build_query_playground_screen` touches NiceGUI widgets.
"""

from __future__ import annotations

import re
import threading
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Callable, Mapping, Optional, Sequence

from dsql_migrator.core.assessment_strategist import (
    build_query_chat_system,
    build_query_optimize_system,
    source_engine_word,
)
from dsql_migrator.core.models import (
    Classification,
    TargetConnectionConfig,
)
from dsql_migrator.core.query_converter import (
    QueryConversionResult,
    QueryConverter,
    StatementKind,
    _PostgresQueryDialect,
    _without_async_index,
    table_column_names,
)
from dsql_migrator.core.query_playground import (
    ExecutionProbe,
    ProbeOutcome,
    TargetConnectionFactory,
    list_target_schemas,
    probe_statement,
)
from dsql_migrator.core.target_connection import DsqlConnector
from dsql_migrator.ui.ai_assist import AI_OFF, ai_availability, ai_is_usable
from dsql_migrator.ui.design import (
    badge_classes,
    fenced_code,
    render_code,
    render_notice,
    section_header,
)
from dsql_migrator.ui.session import SessionStore

# ---------------------------------------------------------------------------
# Presentation helpers (NiceGUI-agnostic)
# ---------------------------------------------------------------------------

# Classification -> (notice tone, short label) for the conversion verdict.
_CLASSIFICATION_TONE: dict[Classification, tuple[str, str]] = {
    Classification.AUTO: ("success", "Auto-converted"),
    Classification.MANUAL: ("warning", "Manual review"),
    Classification.UNSUPPORTED: ("error", "Unsupported"),
}

# StatementKind -> (chip tone, label, what test-run does) for the kind banner.
_KIND_META: dict[StatementKind, tuple[str, str, str]] = {
    StatementKind.SELECT: (
        "active",
        "SELECT",
        "Testable read-only with EXPLAIN (plans the query; returns no data).",
    ),
    StatementKind.DDL: (
        "active",
        "DDL",
        "Testable as a dry run (executed inside a transaction that is rolled back; "
        "nothing is persisted).",
    ),
    StatementKind.DML: (
        "neutral",
        "DML",
        "Not test-run: the playground never executes INSERT/UPDATE/DELETE against "
        "the target.",
    ),
    StatementKind.OTHER: (
        "neutral",
        "Other",
        "Not test-run: only SELECT (EXPLAIN) and DDL (dry run) are probed.",
    ),
}

# Query Converter warning code -> its notice's header: a short, sentence-case title of what
# the note says. The code itself in title case read *Row Lock Occ*, *Mysql Only Dml*. Every
# code the converter exports has an entry (pinned by a test); an unknown one falls back to
# that title case (:func:`warning_header`).
_WARNING_HEADERS: dict[str, str] = {
    "PARSE_ERROR": "Could not read the statement",
    "RENDER_ERROR": "Could not write the converted statement",
    "ON_DUPLICATE_KEY_UPDATE": "ON DUPLICATE KEY UPDATE written as ON CONFLICT",
    "ROW_LOCK_OCC": "Row lock checked at commit",
    "ROW_LOCK_REWRITTEN": "Row lock written as FOR UPDATE",
    "SKIP_LOCKED": "SKIP LOCKED skips nothing",
    "ROW_LOCK_REFUSED": "Row lock refused as written",
    "TABLE_LOCK": "No table locks on Aurora DSQL",
    "ADVISORY_LOCK": "No advisory locks on Aurora DSQL",
    "DECLARE_CURSOR": "No server-side cursors on Aurora DSQL",
    "JSON_UNQUOTE_UNSUPPORTED": "JSON_UNQUOTE left as written",
    "MIXED_CASE_NAME": "Unquoted name with upper-case letters",
    "MIXED_CASE_LABEL": "Result column name changes case",
    "QUOTE_MISMATCH": "Name quoted in one place only",
    "CASE_ONLY_ALIASES": "Aliases that differ only by case",
    "SHADOWED_ALIAS": "Column read from an outer alias",
    "NATURAL_JOIN_CASE": "NATURAL JOIN may join other columns",
    "MULTI_TABLE_DML": "Multi-table UPDATE or DELETE",
    "MYSQL_ONLY_DML": "MySQL-only UPDATE / DELETE / INSERT clause",
    "MYSQL_ONLY_SELECT": "MySQL-only SELECT clause",
    "OPTIMIZER_HINT": "Optimizer hint left out",
    "WITH_ROLLUP": "WITH ROLLUP written as ROLLUP",
    "USER_VARIABLE": "MySQL user variable",
    "EXPLAIN_STATEMENT": "MySQL EXPLAIN / DESCRIBE",
    "TIME_ZONE": "Time zone setting to review",
    "SESSION_SETTING": "Session setting to review",
    "CONNECTION_RELEASE": "RELEASE left out",
    "COLLATION_LEFT_OUT": "COLLATE left out",
    "COLLATION_REFUSED": "Collation Aurora DSQL does not have",
    "UNTRANSLATED_CALL": "Function call left as written",
    "UNMAPPED_DATE_FORMAT": "Date format with no Aurora DSQL pattern",
    "MYSQL_SEMANTICS": "MySQL behaviour that differs on Aurora DSQL",
    "BIT_STRING": "No bit type on Aurora DSQL",
    "COLUMN_TYPE": "Column type to review",
    "MYSQL_ONLY_DDL": "MySQL-only DDL",
    "ALTER_COLUMN": "Column change with no Aurora DSQL form",
    "ADD_CONSTRAINT": "Constraint Aurora DSQL adds another way",
    "MERGE": "No MERGE on Aurora DSQL",
    "TRUNCATE": "No TRUNCATE on Aurora DSQL",
    "TEMPORARY_TABLE": "No temporary tables on Aurora DSQL",
    "SEQUENCE_CACHE": "Sequence CACHE Aurora DSQL refuses",
    "CREATE_TABLE_AS": "No CREATE TABLE AS on Aurora DSQL",
    "MATERIALIZED_VIEW": "No materialized views on Aurora DSQL",
    "STORED_PROGRAM": "Stored program to rewrite for Aurora DSQL",
    "TEST_AS_WRITTEN": "Testable on the target as written",
    "INDEX_ASYNC": "Index written as CREATE INDEX ASYNC",
    "INDEX_FORM": "Index to review",
    "PARAMETER_ORDER": "Parameters to bind in another order",
    "REWRITE_DIFFERENCE": "Statement changed beyond the notes",
}


def warning_header(code: str) -> str:
    """The notice header for a Query Converter warning ``code``: its entry in
    ``_WARNING_HEADERS``, else the code in title case (``FOO_BAR`` -> ``Foo Bar``)."""
    return _WARNING_HEADERS.get(code) or code.replace("_", " ").title()


def classification_tone(classification: Classification) -> tuple[str, str]:
    """Return the ``(tone, label)`` notice styling for a conversion classification."""
    return _CLASSIFICATION_TONE.get(classification, ("info", classification.value))


def kind_meta(kind: StatementKind) -> tuple[str, str, str]:
    """Return the ``(badge_tone, label, test_run_explanation)`` for a statement kind."""
    return _KIND_META.get(kind, _KIND_META[StatementKind.OTHER])


def is_testable(result: QueryConversionResult) -> bool:
    """Return whether the converted statement can be probed on the target.

    Only a successfully converted ``SELECT`` (EXPLAIN) or ``DDL`` (dry run) is
    test-run; DML and OTHER are never executed, and a statement that did not
    convert has nothing to test -- unless it is a PostgreSQL source's one SELECT or
    one DDL the converter marked ``test_as_written``, which is sent as written.
    """
    testable_kind = result.statement_kind in (StatementKind.SELECT, StatementKind.DDL)
    if result.converted_sql is None:
        return result.test_as_written and testable_kind
    return testable_kind


def resolve_test_schema(
    override: Optional[str],
    inferred: Optional[str],
    target_schemas: Optional[list[str]],
) -> Optional[str]:
    """Pick the schema a target Test resolves UNQUALIFIED names in (search_path).

    ``override`` (the user's "Test against schema" pick) always wins. Otherwise the
    ``inferred`` schema (the connected source DB, which maps to a same-named PG
    schema) is used when the target actually HAS it; failing that, the sole user
    schema on the target; failing that, the inferred name as a best guess (which may
    be ``None``). ``target_schemas`` is the target's user schemas (``None`` = not yet
    fetched, ``[]`` = fetched, none found). Pure, so the resolution is unit-tested
    without a live session/target.
    """
    if override:
        return override
    if target_schemas:
        if inferred and inferred in target_schemas:
            return inferred
        if len(target_schemas) == 1:
            return target_schemas[0]
    return inferred


_SQL_FENCE_RE = re.compile(r"```(?:sql)?\s*\n?(.*?)```", re.IGNORECASE | re.DOTALL)
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)


def _strip_sql_comments(sql: str) -> str:
    """Remove SQL comments so a rewrite runs cleanly under an EXPLAIN wrapper.

    Drops ``/* ... */`` block comments and any ``-- ...`` line comment (to end of
    line). Critically, a leading ``--`` comment inside the reply would otherwise
    comment out the ``EXPLAIN`` we prepend (turning the whole probe into a
    comment) and cause a syntax error. Keeps string literals intact for the common
    case (comment markers inside quotes are rare in a rewrite and not worth a full
    tokenizer here).
    """
    sql = _BLOCK_COMMENT_RE.sub(" ", sql)
    lines = []
    for line in sql.splitlines():
        idx = line.find("--")
        lines.append(line[:idx] if idx != -1 else line)
    return "\n".join(lines)


def _is_pure_select(sql: str) -> bool:
    """True only if ``sql`` is a read-only SELECT with NO data-modifying statement
    anywhere -- including inside a CTE (``WITH x AS (DELETE ... RETURNING ...) SELECT
    ...`` is valid PostgreSQL/DSQL and WOULD run under EXPLAIN ANALYZE).

    This is the safety gate for the re-test probe, which runs ``EXPLAIN ANALYZE`` and
    therefore EXECUTES the statement against the target. Conservative by design:
    anything unparseable or containing an INSERT/UPDATE/DELETE/MERGE node returns
    ``False`` so the playground never auto-executes a write it could not prove is a
    pure read (the user can still copy such SQL and run it themselves). Pure/testable.
    """
    text = (sql or "").strip().rstrip(";")
    if not text:
        return False
    try:
        import sqlglot
        from sqlglot import expressions as exp

        parsed = sqlglot.parse_one(text, read="postgres")
    except Exception:  # noqa: BLE001 - unparseable -> refuse (cannot prove read-only)
        return False
    if parsed is None:
        return False
    dml_types = tuple(
        t
        for t in (
            getattr(exp, "Insert", None),
            getattr(exp, "Update", None),
            getattr(exp, "Delete", None),
            getattr(exp, "Merge", None),
        )
        if t is not None
    )
    # A data-modifying node ANYWHERE (top-level or nested in a CTE/subquery) is unsafe.
    if dml_types and next(parsed.find_all(*dml_types), None) is not None:
        return False
    return True


def _last_testable_statement(sql: str) -> Optional[str]:
    """Return the last EXPLAIN-testable statement (a PURE SELECT/WITH) from ``sql``.

    An AI rewrite reply can contain MORE than the query — e.g. a suggested
    ``CREATE INDEX ASYNC ...;`` followed by the ``SELECT``. Passing the whole
    thing to ``EXPLAIN`` is a syntax error, and the playground can't run DDL here
    anyway. Split on statement boundaries (``;``) and return the LAST statement
    that starts with SELECT or WITH AND is a PURE read (:func:`_is_pure_select` --
    a data-modifying CTE would otherwise EXECUTE under the re-test's EXPLAIN ANALYZE).
    Returns ``None`` when no such statement exists. Pure/testable.
    """
    # Split on semicolons (naive but sufficient: rewrites rarely embed ';' in a
    # string literal; if they do, the target simply rejects it and we surface it).
    parts = [p.strip() for p in sql.split(";")]
    for part in reversed(parts):
        if not part:
            continue
        head = part.lstrip("(").lstrip().upper()
        if (
            (head.startswith("SELECT") or head.startswith("WITH"))
            and _is_pure_select(part)
        ):
            return part
    return None


def extract_sql_from_reply(markdown: str) -> Optional[str]:
    """Extract the runnable rewritten query from an AI reply, or ``None``.

    Pulls the LAST fenced ```sql block (the model's final proposal — it may show a
    'before' block first), strips SQL comments, and returns only the last
    EXPLAIN-testable statement (SELECT / WITH). This deliberately ISOLATES the
    exact query text so it runs cleanly under the ``EXPLAIN`` wrapper: it drops
    accompanying DDL (e.g. a suggested ``CREATE INDEX``, which the read-only
    playground can't run) and inline comments (a leading ``--`` would otherwise
    comment out the EXPLAIN and cause a syntax error). Returns ``None`` when no
    fenced block or no testable statement is present, and for a reply cut inside its last
    fence: that block is the proposal, and an earlier one is often the 'before'. Pure/testable.
    """
    from dsql_migrator.ui.ai_chat_drawer import ends_in_open_fence

    if not markdown or ends_in_open_fence(markdown):
        return None
    blocks = _SQL_FENCE_RE.findall(markdown)
    for block in reversed(blocks):
        cleaned = _strip_sql_comments(block).strip()
        if not cleaned:
            continue
        stmt = _last_testable_statement(cleaned)
        if stmt:
            return stmt
    return None


def _query_scope_key(result: QueryConversionResult) -> str:
    """A short, stable key of the query an AI chat is about (its source and converted
    text): a chat per query, so a second one is never asked in the first one's thread."""
    import hashlib

    digest = hashlib.sha256(
        f"{result.original_sql}\0{result.converted_sql or ''}".encode("utf-8")
    ).hexdigest()
    return digest[:12]


def _pretty_sql(sql: str) -> str:
    """Pretty-print a SQL statement for readable display, best-effort.

    The re-test turn is shown verbatim in the chat drawer, so a one-line rewritten
    query reads much better multi-lined. Uses ``sqlglot`` (already a dependency)
    with the Query Converter's PostgreSQL dialect (DSQL is PG-wire), which keeps an
    escape string (``E'...'``) or a Unicode escape string (``U&'...'``) as written (also
    after ``ESCAPE`` and when continued on the next line), so the turn shows the query as
    it ran. Falls back to the original text
    if parsing fails — never raises, since this is display polish, not correctness.
    """
    text = (sql or "").strip().rstrip(";")
    if not text:
        return text
    if _without_async_index(text, _PostgresQueryDialect)[1]:
        return text  # sqlglot reads CREATE INDEX ASYNC's ASYNC as the index's name
    try:
        import sqlglot
        from sqlglot import exp

        trees = [tree for tree in sqlglot.parse(text, read=_PostgresQueryDialect) if tree]
        if not trees or isinstance(trees[0], exp.TruncateTable):
            return text  # sqlglot pads a pretty TRUNCATE's table list with spaces
        return trees[0].sql(dialect=_PostgresQueryDialect, pretty=True)
    except Exception:  # noqa: BLE001 - display only; keep the original on any error
        return text


def _sql_block(sql: str) -> str:
    """Wrap SQL in a fenced ```sql block (pretty-printed) for the chat markdown."""
    return fenced_code(_pretty_sql(sql), "sql")


def _plan_block(plan: Optional[str]) -> str:
    """Wrap an EXPLAIN plan in a plain fenced block, trimmed for the chat."""
    return fenced_code((plan or "").strip()[:2000])


def _build_retest_turn(
    probe: ExecutionProbe,
    baseline_dpu: Optional[float],
    rewrite_sql: Optional[str] = None,
    *,
    index_dropped: bool = False,
) -> str:
    """Compose the follow-up chat turn that reports a rewrite's re-test result.

    The operator clicked "Test rewrite on target": we re-ran the AI's proposed
    SQL on DSQL and captured a fresh probe. Rather than print raw numbers, we feed
    the deterministic outcome (did it run, its DPU, and the measured before/after
    delta vs the original's ``baseline_dpu``) back to the SAME assistant as a user
    turn, so the AI reports — in the drawer, in its own words — whether and by how
    much the rewrite actually improved. The tested query and the plan are rendered
    in fenced (pretty-printed) code blocks so the drawer bubble is readable.
    Pure/testable: builds only the text.
    """
    tested = f"\n\nThe query I actually ran:\n{_sql_block(rewrite_sql)}" if rewrite_sql else ""
    # Trust caveats appended to any turn that reports a successful measurement: the
    # re-test proves the rewrite RUNS + its cost, never that it returns the same rows;
    # and a suggested index/DDL was NOT created (this measures the current schema).
    caveat = (
        "\n\n(Note: this re-test proves the rewrite RUNS on DSQL and its measured "
        "cost — it does NOT verify it returns the SAME rows as the original, so "
        "confirm result equivalence before adopting it."
        + (
            " Also, any index / DDL you suggested was NOT created; this measures the "
            "rewrite against the CURRENT schema, so if your gain depends on that "
            "index, say so."
            if index_dropped
            else ""
        )
        + ")"
    )
    if probe.outcome is ProbeOutcome.FAILED and not probe.connected:
        # Nothing was sent: there is no failure of the rewrite to explain or fix.
        return (
            f"I could not re-test your rewritten query: {probe.detail}{tested}\n\nThe "
            "rewrite was not run, so there is no result to report yet; I will test it "
            "again once the target connection works."
        )
    if probe.outcome is ProbeOutcome.FAILED:
        from dsql_migrator.ui.ai_tools import ai_safe_error_text

        # EXPLAIN ANALYZE runs the query, so its error can quote a value from a row.
        detail = ai_safe_error_text(probe.detail) + (
            f" (SQLSTATE {probe.error_code})" if probe.error_code else ""
        )
        return (
            "I re-tested your rewritten query on the Aurora DSQL target and it was "
            f"REJECTED: {detail}{tested}\n\nExplain briefly why it failed and give a "
            "corrected rewrite that still returns the same results."
        )
    new_dpu = probe.dpu.total if probe.dpu is not None else None
    if new_dpu is None:
        return (
            "I re-tested your rewritten query on the target and it ran, but no DPU "
            "cost estimate was captured (the plan was EXPLAIN-only)."
            f"{tested}\n\nHere is its query plan:\n\n{_plan_block(probe.plan)}\n\n"
            "Briefly, does this plan confirm your rewrite is more efficient (scan "
            "type / filter layer), and is there anything more to improve?"
            f"{caveat}"
        )
    if baseline_dpu is None:
        return (
            "I re-tested your rewritten query on the target with EXPLAIN ANALYZE. "
            f"Its measured cost is {new_dpu:.5f} DPU total. The original query was "
            "not measured with ANALYZE, so I don't have a baseline. Based on this "
            "plan and DPU, is the rewrite efficient, and what else could improve it?"
            f"{tested}\n\nPlan:\n{_plan_block(probe.plan)}{caveat}"
        )
    delta = baseline_dpu - new_dpu
    pct = (delta / baseline_dpu * 100.0) if baseline_dpu else 0.0
    direction = (
        "CHEAPER" if delta > 0 else "MORE EXPENSIVE" if delta < 0 else "about the same"
    )
    return (
        "I re-tested your rewritten query on the Aurora DSQL target with EXPLAIN "
        f"ANALYZE. Measured cost: original ≈ {baseline_dpu:.5f} DPU vs rewrite ≈ "
        f"{new_dpu:.5f} DPU — the rewrite is {direction} "
        f"({abs(delta):.5f} DPU, {abs(pct):.1f}%).{tested}\n\n"
        "Explain to me what this means: did your rewrite actually improve things, "
        "by how much, and why (point to the change in scan type / filter layer / "
        f"bytes moved)? If it did NOT improve, say so honestly and suggest the next "
        f"step. Rewrite's plan:\n{_plan_block(probe.plan)}{caveat}"
    )


def probe_outcome_tone(outcome: ProbeOutcome) -> str:
    """Return the notice tone for a probe outcome (success/error/info)."""
    if outcome is ProbeOutcome.PASSED:
        return "success"
    if outcome is ProbeOutcome.FAILED:
        return "error"
    return "info"


# ---------------------------------------------------------------------------
# Per-session playground state
# ---------------------------------------------------------------------------


class PlaygroundState:
    """Per-session Query Playground inputs/outputs.

    ``sql`` is the editable input; ``result`` is the last conversion, ``result_source_word``
    the source engine it was converted as ("MySQL", "PostgreSQL"), and ``probe`` the last
    target test. ``probe`` is produced by a background worker (the test
    is a network round-trip) and read by the UI poller, so it is guarded by a lock
    for the cross-thread handoff (mirroring the step screens). AI assistance is
    handled by the shared right chat drawer (the same component the Evaluation /
    Schema Conversion screens use), which owns its own conversation state, so none
    is kept here.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.sql: str = ""
        self.result: Optional[QueryConversionResult] = None
        # The engine ``result`` was converted as. Kept with it because the state outlives
        # a change of the session's source (the screen is reachable before a source is
        # connected, when it converts as MySQL): the stored result stays a conversion of
        # that engine's SQL. None = not recorded (fall back to the session's engine).
        self.result_source_word: Optional[str] = None
        self._probe: Optional[ExecutionProbe] = None
        self._probing: bool = False
        # When True, a SELECT target test uses EXPLAIN ANALYZE (actually runs the
        # query for real timings/row counts) instead of plan-only EXPLAIN. Off by
        # default because ANALYZE executes the query; read/written on the UI thread.
        self.analyze: bool = False
        # "Test against schema": the schema a target test resolves UNQUALIFIED table
        # names in (search_path). ``test_schema`` is the user's explicit override
        # (None = use the inferred default: the connected source DB, or the sole
        # target schema). ``target_schemas`` caches the target's user schemas for the
        # picker (None = not fetched yet, [] = fetched, none found). All read/written
        # on the UI thread (the fetch result is applied after its await), so plain
        # attributes -- no lock needed, unlike the probe fields above.
        self.test_schema: Optional[str] = None
        self.target_schemas: Optional[list[str]] = None
        self.schemas_loading: bool = False

    def set_result(
        self, result: QueryConversionResult, *, source_word: Optional[str] = None
    ) -> None:
        """Record the latest conversion, the source engine it was converted as, and clear
        any stale probe verdict."""
        self.result = result
        self.result_source_word = source_word
        with self._lock:
            self._probe = None

    def begin_probe(self) -> None:
        """Mark a target test as in flight (clears the previous verdict)."""
        with self._lock:
            self._probing = True
            self._probe = None

    def set_probe(self, probe: ExecutionProbe) -> None:
        """Record a finished target-test verdict."""
        with self._lock:
            self._probe = probe
            self._probing = False

    @property
    def probe(self) -> Optional[ExecutionProbe]:
        """Return the last target-test verdict, if any."""
        with self._lock:
            return self._probe

    @property
    def probing(self) -> bool:
        """Return whether a target test is currently in flight."""
        with self._lock:
            return self._probing

    def clear(self) -> None:
        """Discard the conversion + probe outputs (keep the typed SQL)."""
        with self._lock:
            self._probe = None
            self._probing = False
        self.result = None
        self.result_source_word = None


@dataclass
class PlaygroundStore:
    """Process-memory map of session id to :class:`PlaygroundState`.

    Mirrors the other per-session stores: each UI session sees only its own
    playground state and nothing is persisted to disk (Property 7).
    """

    _states: dict[str, PlaygroundState] = field(default_factory=dict)

    def get_or_create(self, session_id: str) -> PlaygroundState:
        """Return the state for ``session_id``, creating an empty one if needed."""
        state = self._states.get(session_id)
        if state is None:
            state = PlaygroundState()
            self._states[session_id] = state
        return state

    def get(self, session_id: str) -> Optional[PlaygroundState]:
        """Return the state for ``session_id``, or ``None`` if absent."""
        return self._states.get(session_id)

    def reset_in_place(self, session_id: Optional[str]) -> None:
        """Reset the state WITHOUT replacing the object (no-op if absent)."""
        if session_id is None:
            return
        state = self._states.get(session_id)
        if state is not None:
            state.__init__()  # type: ignore[misc]  # re-run init on the same object


# The MySQL type that holds what a column of an Aurora DSQL type (as _edited_types spells it)
# does: an interval, which is added to a date as a time is, is a time (``time interval``). Any other
# type has none (a uuid, a jsonb: its functions are not a json's) and is read as "other", as text only.
_MYSQL_TYPE_OF: "dict[str, str]" = {
    **{name: name for name in (
        "smallint", "int", "bigint", "decimal", "real", "float", "double precision", "varchar", "char",
        "text", "date", "time", "json",
    )},
    "boolean": "tinyint(1)", "bytea": "blob", "timestamp": "datetime", "timestamptz": "timestamp",
    "interval": "time",
}


def query_column_types(
    tables: "Sequence", edited_target_ddls: "Optional[Mapping[str, str]]" = None
) -> "tuple[tuple[str, tuple[tuple[str, str], ...]], ...]":
    """The column types the Query Converter writes a MySQL statement by: the Evaluation
    inventory's (``table_type_index``), but for a column to which Schema Conversion's edit of
    its table (``edited_target_ddls``, by table name) gave a type of another kind, which is
    typed as that type. ``WHERE flag`` on a ``TINYINT(1)`` -- a boolean on Aurora DSQL -- changed
    to ``smallint`` is then written ``flag <> 0``, and ``CAST(code AS SIGNED)`` of a ``VARCHAR``
    changed to ``bigint`` does not read a text: both were Automatic statements Aurora DSQL
    refuses. A column changed to a type no MySQL type matches (``uuid``) is read as text only. An
    edit whose CREATE TABLE does not parse changes nothing."""
    from dsql_migrator.core.converter import table_type_index

    edits = edited_target_ddls or {}
    typed = []
    for name, columns in table_type_index(tables).values():
        applied = _edited_types(edits.get(name))
        scales = _edited_scales(edits.get(name)) if "decimal" in applied.values() else {}
        typed.append((name, tuple(
            (column, _edited_mysql_type(kind, applied[column], scales.get(column)) if column in applied else kind)
            for column, kind in columns
        )))
    return tuple(typed)


def _edited_mysql_type(mysql_type: str, applied: str, scale: "Optional[int]") -> str:
    """The MySQL type a column of ``mysql_type`` is read by when its edited table gives it the
    type ``applied`` (a ``decimal`` of ``scale`` digits): its own when that is the default type,
    or one of the same kind (an ENUM made ``varchar`` is still an ENUM). Else the new type, and
    after it what MySQL still reads the column as: ``enum`` or ``set``, whose number is a position
    in its list, or ``binary``, the bytes of a type Aurora DSQL reads as text (``uuid binary``: a
    uuid, which holds the same 16 bytes)."""
    from dsql_migrator.core.mysql_view_sql import UUID_BYTES, _mysql_kind

    read_as = _MYSQL_TYPE_OF.get(applied, "other")
    kind = _mysql_kind(read_as)
    interval = applied == "interval"
    if not interval and (kind == _mysql_kind(mysql_type) or applied == _default_target_type(mysql_type)):
        return mysql_type
    if kind == "decimal":
        read_as = f"decimal(38,{scale or 0})"
    # The fractional digits the source's values have, which the edit's type may not name.
    digits = re.match(r"(?:datetime|timestamp|time)(\(\d\))", mysql_type)
    if digits and kind in ("datetime", "timestamp", "time"):
        read_as += digits[1]
    if interval:  # its text can be more than a day, or negative
        read_as += " interval"
    member = re.match(r"(enum|set)\s*\(", mysql_type)
    if member:
        return f"{read_as} {member[1]}"
    if kind == "other" and _mysql_kind(mysql_type) == "binary":
        return f"{read_as}{UUID_BYTES if applied == 'uuid' else ' binary'}"
    return read_as


@lru_cache(maxsize=1024)
def _default_target_type(mysql_type: str) -> "Optional[str]":
    """The type Schema Conversion gives a column of ``mysql_type`` by default, as
    :func:`_edited_types` spells one."""
    from dsql_migrator.core.converter import map_mysql_type

    try:
        return map_mysql_type(mysql_type)[0].split("(", 1)[0].strip().lower()
    except ValueError:
        return None


def _edited_scales(edit: "Optional[str]") -> "dict[str, int]":
    """``{column: scale}`` of an edited table's boolean and number columns, as
    :func:`_edited_types` reads the edit."""
    from dsql_migrator.core.converter import parse_target_value_specs
    from dsql_migrator.core.ddl_text import _first_create_table

    specs = parse_target_value_specs(_first_create_table(edit or ""))
    return {column.lower(): spec.scale for column, spec in specs.items()}


def edited_column_types(
    tables: "Sequence", edited_target_ddls: "Optional[Mapping[str, str]]" = None
) -> "tuple[tuple[str, tuple[tuple[str, str], ...]], ...]":
    """The column types of each Evaluation inventory table Schema Conversion's edit
    (``edited_target_ddls``, by table name) gave its CREATE TABLE, as the edit gives them: the
    Query Converter judges a CREATE INDEX key over one by the type the column has on Aurora
    DSQL (a jsonb column the edit made text can be indexed), not by its source type. A table
    whose edit does not parse is left out."""
    from dsql_migrator.core.converter import table_type_index

    edits = edited_target_ddls or {}
    found = []
    for name, _columns in table_type_index(tables).values():
        applied = _edited_types(edits.get(name))
        if applied:
            found.append((name, tuple(applied.items())))
    return tuple(found)


def query_primary_keys(
    tables: "Sequence",
    views: "Sequence" = (),
    edited_target_ddls: "Optional[Mapping[str, str]]" = None,
) -> "tuple[TableKey, ...]":
    """The primary key each Evaluation inventory table has on Aurora DSQL, by which a MySQL GROUP
    BY is judged (:func:`~dsql_migrator.core.converter.primary_key_index`), but for a table whose
    CREATE TABLE Schema Conversion's edit (``edited_target_ddls``, by table name) changed: the
    edit's key, such as the composite one its key picker writes, and not told where the edit does
    not tell it."""
    from dsql_migrator.core.converter import TableKey, primary_key_index

    keys = primary_key_index(tables, views)
    for table in tables:
        edit = (edited_target_ddls or {}).get(table.name)
        if edit:
            keys[table.name] = TableKey(table.name, _edited_primary_key(edit), _retyped_columns(table, edit))
    return tuple(keys.values())


def _retyped_columns(table: object, edit: str) -> "tuple[tuple[str, str], ...]":
    """The columns to which an edited table's CREATE TABLE gives another type than the source's
    has by default, as ``TableKey.retyped`` holds them: not told where the edit gives the type a
    length."""
    from dsql_migrator.core.converter import target_column_type

    applied = _edited_types(edit)
    retyped = []
    for column in table.columns:  # type: ignore[attr-defined]
        name, default = column.name.lower(), target_column_type((column.mysql_type or "").lower()) or ""
        new, sized = applied.get(name, ""), "(" in default
        if new != default.split("(", 1)[0] or sized and f'"{column.name}" {default.upper()}' not in edit:
            retyped.append((name, "" if sized or new in ("varchar", "char", "decimal") else new))
    return tuple(retyped)


def _edited_primary_key(edit: str) -> "Optional[tuple[str, ...]]":
    """The primary key an edited table's CREATE TABLE declares, ``()`` for none; ``None`` when
    it cannot be told (the edit does not parse, or names a key elsewhere)."""
    from dsql_migrator.core.converter import parse_target_primary_key
    from dsql_migrator.core.ddl_text import _first_create_table
    from dsql_migrator.core.sql_text import _mask_sql_literals

    key = tuple(parse_target_primary_key(_first_create_table(edit), for_exclusion=True))
    if key or _edited_types(edit) and not re.search(r"\bPRIMARY\s+KEY\b", _mask_sql_literals(edit), re.I):
        return key
    return None


def _edited_types(edit: "Optional[str]") -> "dict[str, str]":
    """``{column: type}`` of an edited table's CREATE TABLE (``parse_target_column_types``),
    each column lower-cased, as the inventory's are: the edit is the table's whole script,
    whose CREATE TABLE names a column as the source spells it (quoted when not lower case).
    Empty for no edit, or one that does not parse."""
    from dsql_migrator.core.converter import parse_target_column_types
    from dsql_migrator.core.ddl_text import _first_create_table

    if not edit:
        return {}
    return {
        column.lower(): kind
        for column, kind in parse_target_column_types(_first_create_table(edit)).items()
    }


# ---------------------------------------------------------------------------
# NiceGUI screen
# ---------------------------------------------------------------------------

# How often the screen polls the background target-test (seconds).
_POLL_INTERVAL_SECONDS = 0.4

# A small starter so the empty playground is self-explanatory.
_PLACEHOLDER_SQL = (
    "SELECT * FROM orders WHERE id = 1\n"
    "-- try: INSERT ... ON DUPLICATE KEY UPDATE, SELECT ... FOR UPDATE, CREATE TABLE ..."
)


def _default_target_connection_factory(
    target: TargetConnectionConfig, aws_profile: Optional[str]
) -> TargetConnectionFactory:
    """Build the default IAM-authenticated DSQL connection factory for the probe."""

    def factory() -> object:
        return DsqlConnector(target, aws_profile=aws_profile).connect()

    return factory


def build_query_playground_screen(
    store: SessionStore,
    session_id: str,
    *,
    playground_store: PlaygroundStore,
    converter: Optional[QueryConverter] = None,
    eval_store: Optional[object] = None,
    conversion_store: Optional[object] = None,
    target_connection_factory: Optional[
        Callable[[TargetConnectionConfig, Optional[str]], TargetConnectionFactory]
    ] = None,
    open_ai_scope: Optional[Callable[..., object]] = None,
    ai_post_event: Optional[Callable[..., object]] = None,
    ai_tools: "Optional[Sequence[Mapping[str, object]]]" = None,
    ai_tool_execute: "Optional[Callable[[str, Mapping[str, object]], str]]" = None,
) -> Callable[[Callable[[], None]], None]:
    """Build the Query Playground screen, returning its ``content_builder``.

    ``content_builder(refresh)`` renders the screen: a SQL input, a Convert
    action that shows the original/converted SQL and warnings, and a "Test on
    target" action that non-destructively probes the converted statement against
    the verified target DSQL (``EXPLAIN`` for SELECT, rolled-back dry run for DDL;
    DML is never executed). When AI assist is enabled (Connect screen), an "Ask
    AI to review / fix" action opens the SAME shared right chat drawer used by the
    Evaluation and Schema Conversion screens, grounded on the conversion and any
    target error; the chat is advisory and nothing is auto-applied (Property 13).
    The converter and target connection factory are injectable so the screen can
    be exercised without sqlglot edge cases or a real cluster in tests.
    """
    from nicegui import run, ui

    from dsql_migrator.ui.data_migration._models import session_source_type

    session = store.get_or_create(session_id)
    state = playground_store.get_or_create(session_id)
    make_factory = target_connection_factory or _default_target_connection_factory

    def _engine_word() -> str:
        """The session's CURRENT source engine word, for the intro and a new conversion."""
        return source_engine_word(session_source_type(session))

    def _result_engine_word() -> str:
        """The engine the stored result was converted as, for its card and its AI chats:
        the session's source may have changed since (a MySQL conversion made before a
        PostgreSQL source was connected is still MySQL's)."""
        return state.result_source_word or _engine_word()

    def _query_converter() -> QueryConverter:
        """The converter for the session's CURRENT source engine.

        Resolved at click time, not when the screen is built: this screen is reachable
        from the tools menu before a source is connected, so a converter bound at build
        time would be stuck on the MySQL default for the whole session. An injected
        converter always wins, so tests keep full control. The engine comes from
        ``session_source_type``, as the intro and the AI grounding below: a session
        restored from a host-less snapshot has no ``source_config`` but still knows its
        engine, and reading only the config converted its PostgreSQL SQL as MySQL.
        """
        if converter is not None:
            return converter
        column_types, column_names, server_settings, edited_types, primary_keys = _inventory_inputs()
        return QueryConverter(
            source_type=session_source_type(session),
            column_types=column_types,
            column_names=column_names,
            server_settings=server_settings,
            edited_column_types=edited_types,
            primary_keys=primary_keys,
        )

    def _inventory_inputs() -> "tuple[tuple, tuple, dict, tuple, tuple]":
        """The Evaluation inventory's column types, when Step 1 ran: a MySQL expression
        is then written by what its columns hold, as a view's is (a BLOB's LENGTH its own
        bytes, CONVERT(blob USING ...) its decoded text) -- its columns as the source
        spells them, which a NATURAL JOIN's labels are matched to -- and the server
        settings it read, which tell the zone SET time_zone = SYSTEM / DEFAULT names. A
        column Schema Conversion changed to a type of another kind is typed as that type
        (:func:`query_column_types`), and an index key of a table it changed is judged by the
        edit's types (:func:`edited_column_types`). A GROUP BY is judged by the primary key each
        table gets there (:func:`query_primary_keys`)."""
        if eval_store is None:
            return (), (), {}, (), ()
        try:
            result = eval_store.get_or_create(session_id).result  # type: ignore[attr-defined]
            inventory = getattr(result, "inventory", None) if result is not None else None
            tables = getattr(inventory, "tables", None) or ()
            settings = getattr(inventory, "server_settings", None)
            conversion = (
                conversion_store.get(session_id)  # type: ignore[attr-defined]
                if conversion_store is not None else None
            )
            edits = getattr(conversion, "edited_target_ddls", None)
            return (
                query_column_types(tables, edits),
                table_column_names(tables),
                dict(settings) if isinstance(settings, dict) else {},
                edited_column_types(tables, edits),
                query_primary_keys(tables, getattr(inventory, "views", None) or (), edits),
            )
        except Exception:  # noqa: BLE001 - no inventory: the columns are untyped
            return (), (), {}, (), ()

    def _inferred_source_schema() -> Optional[str]:
        """The schema inferred from the connection: a MySQL DB maps to a same-named
        PG schema, so the connected source database is the natural default."""
        src = getattr(session, "source_config", None)
        return getattr(src, "database", None) or None

    def _effective_test_schema() -> Optional[str]:
        """The schema a Test actually resolves unqualified names in: the user's
        override, else the inferred default (see :func:`resolve_test_schema`)."""
        return resolve_test_schema(
            state.test_schema, _inferred_source_schema(), state.target_schemas
        )

    def content(refresh: Callable[[], None]) -> None:
        # ``ui.code`` renders SQL inside a <pre> whose default ``white-space: pre``
        # (no wrap) lives on the inner element, so Tailwind classes on the wrapper
        # never reach it and a long converted line is clipped into a tiny box.
        # Force the SQL-card code blocks (and their inner <pre>/<code>) to wrap.
        ui.add_css(
            ".qp-sql, .qp-sql pre, .qp-sql code {"
            " white-space: pre-wrap !important;"
            " overflow-wrap: anywhere !important;"
            " word-break: break-word !important; }"
            # The query plan, by contrast, must NOT wrap — wrapped tree lines are
            # unreadable. Keep each plan line intact and scroll horizontally.
            " .qp-plan { overflow-x: auto !important; }"
            " .qp-plan pre, .qp-plan code {"
            " white-space: pre !important;"
            " overflow-wrap: normal !important;"
            " word-break: normal !important; }"
        )
        with ui.column().classes("w-full gap-3"):
            section_header(
                ui, icon="science", title="Query Converter"
            )
            intro = (
                f"Paste a {_engine_word()} "
                "statement to see how it converts to Aurora DSQL "
                "(PostgreSQL) and, for SELECT/DDL, test whether it runs on the "
                "target."
            )
            if ai_is_usable(session):
                intro += (
                    " AI Assist is on: open the AI chat to review the conversion, "
                    "ask follow-ups, or have it fix a statement the target rejected."
                )
            ui.label(intro).classes("text-sm text-gray-500")

            # Prominent, always-visible safety guarantee for customers worried that
            # this could change their data. Kept at the very top, before the input,
            # so the reassurance is the first thing seen (Usability / trust first).
            _render_safety_banner(ui)

            # Per-query AI help (review + DBA tuning) deep-links into the persistent
            # app-wide AI panel; the openers below no-op when it is not wired or AI is
            # off, and the buttons show a disabled/hint state.
            sql_input = ui.textarea(
                # Named for the engine the statement is read as, as the intro above is.
                label=f"{_engine_word()} SQL",
                placeholder=_PLACEHOLDER_SQL,
                value=state.sql,
                on_change=lambda e: setattr(state, "sql", e.value or ""),
            ).props(
                # A tall starting height so a multi-line query is fully visible, and a
                # drag handle in the bottom-right corner so the editor can be resized
                # for a long statement (CSS `resize: vertical` -- the width is bound to
                # the column, so a horizontal drag would just fight the layout).
                #
                # Quasar's `autogrow` is deliberately NOT used: its adjustHeight()
                # rewrites the textarea's inline `height` on every input event (to
                # scrollHeight), so it would immediately undo a manual drag -- the two
                # cannot coexist. Explicit `rows` + `resize` gives the user control
                # instead of taking it away, and `max-height` keeps a very long paste
                # from pushing the Convert button off-screen (it scrolls within the box).
                'outlined rows=10 input-class=font-mono '
                'input-style="resize: vertical; min-height: 14rem; '
                'max-height: 70vh; font-size: 0.875rem"'
            ).classes("w-full")
            # The browser draws the resize grip in the TEXTAREA's bottom-right corner,
            # but Quasar's `.q-field__control` insets its content 12px horizontally and
            # leaves only ~2px below, so the grip sat under the field's rounded border
            # and rendered as a half-clipped mark. Pull the native element out to the
            # field's own corner: 2px of clearance is enough for the whole grip to show
            # while it still reads as attached to the corner (10px looked like it was
            # floating above the border instead). The right padding moves onto the
            # textarea so the text keeps its breathing room.
            #
            # NOTE the selector direction: NiceGUI puts its element id on the TEXTAREA
            # itself, not on a wrapper, so the Quasar chrome must be reached by walking
            # UP with :has() -- a descendant selector from the id matches nothing.
            # Scoped to this one element, so no other field is affected.
            ui.add_css(
                f".q-field__control:has(#c{sql_input.id}) {{ padding-right: 2px; }}"
                f".q-field__control-container:has(#c{sql_input.id}) "
                f"{{ padding-bottom: 2px; }}"
                f"#c{sql_input.id} {{ padding-right: 10px; }}"
            )

            # Results render into their own refreshable region so Convert / Test /
            # Ask AI update just this area (no full-page rebuild / scroll reset),
            # giving a smooth flow from the input down to the results.
            # Set by Convert so the next results render scrolls itself into view;
            # cleared after one render so Test / Ask AI refreshes don't yank the
            # viewport back to the top.
            scroll_after_convert = {"pending": False}

            @ui.refreshable
            def render_results() -> None:
                result = state.result
                if result is None:
                    return
                # Populate the "Test against schema" picker once, in the background,
                # as soon as there is a testable result and a verified target -- so the
                # picker is ready (defaulted) before the first Test, without blocking
                # this render on a round-trip.
                if (
                    is_testable(result)
                    and session.has_target()
                    and state.target_schemas is None
                    and not state.schemas_loading
                ):
                    ui.timer(0.01, _load_test_schemas, once=True)
                with ui.column().classes("w-full gap-3") as results_box:
                    _render_conversion(ui, result, source_word=_result_engine_word())
                    _render_test_panel(result, on_test, render_results.refresh)
                    _render_ai_panel(result, on_ask_ai, on_optimize_ai)
                if scroll_after_convert["pending"]:
                    scroll_after_convert["pending"] = False
                    # Smoothly reveal the just-converted results beneath the editor,
                    # so pressing Convert flows naturally into the answer.
                    ui.run_javascript(
                        f"document.getElementById('c{results_box.id}')"
                        f"?.scrollIntoView({{behavior:'smooth',block:'start'}});"
                    )

            def on_convert() -> None:
                # Read the editor's LIVE value (not the possibly-stale state.sql,
                # whose on_change may not have synced before this click), then trim
                # leading/trailing whitespace and blank lines so a query pasted with
                # blank lines above/below it still converts.
                raw = getattr(sql_input, "value", None)
                if not isinstance(raw, str):
                    raw = state.sql or ""
                sql = raw.strip()
                if not sql:
                    ui.notify("Enter a statement to convert.", type="warning")
                    return
                # Reflect the trimmed query back into the editor + state so the
                # input matches exactly what was converted/tested.
                state.sql = sql
                try:
                    sql_input.set_value(sql)
                except Exception:  # noqa: BLE001 - best-effort UI sync
                    pass
                # Pretty-print the converted SQL (multi-line, indented) so a long
                # statement is readable; formatting only, never semantics. A PostgreSQL
                # statement with nothing to change keeps the user's own text.
                state.set_result(
                    _query_converter().convert(sql, pretty=True), source_word=_engine_word()
                )
                if ai_post_event is not None:
                    converted = state.result
                    if converted is not None:
                        if converted.converted_sql is None:
                            ai_post_event(
                                text=(
                                    "Query could not be converted to DSQL — "
                                    "see conversion notes"
                                ),
                                status="info",
                            )
                        else:
                            kind_label = kind_meta(converted.statement_kind)[1]
                            class_label = classification_tone(
                                converted.classification
                            )[1]
                            event_text = (
                                f"Converted query to DSQL dialect "
                                f"({kind_label}, {class_label.lower()})"
                            )
                            warn_n = len(converted.warnings)
                            if warn_n > 0:
                                event_text += (
                                    f" — {warn_n} warning"
                                    + ("s" if warn_n != 1 else "")
                                )
                            ai_post_event(text=event_text, status="success")
                scroll_after_convert["pending"] = True
                render_results.refresh()

            async def _load_test_schemas() -> None:
                """Fetch the target's user schemas ONCE for the "Test against schema"
                picker (background). Best-effort: on any failure the picker just falls
                back to the inferred default. Guarded so it runs at most once."""
                if state.target_schemas is not None or state.schemas_loading:
                    return
                if not session.has_target():
                    return
                target_config = session.target_config
                if target_config is None:
                    return
                state.schemas_loading = True
                factory = make_factory(
                    target_config, getattr(session, "aws_profile", None)
                )
                try:
                    schemas = await run.io_bound(
                        lambda: list_target_schemas(factory)
                    )
                except Exception:  # noqa: BLE001 - never break the screen on a read
                    schemas = []
                state.target_schemas = list(schemas or [])
                state.schemas_loading = False
                render_results.refresh()

            async def on_test() -> None:
                result = state.result
                if result is None or not is_testable(result):
                    return
                if not session.has_target():
                    ui.notify(
                        "Configure and verify the target connection first "
                        "(Connect screen).",
                        type="warning",
                    )
                    return
                target_config = session.target_config
                assert target_config is not None  # guaranteed by has_target()
                factory = make_factory(
                    target_config, getattr(session, "aws_profile", None)
                )
                # A PostgreSQL statement the converter could not read is sent as
                # written (plan-only EXPLAIN / a rolled-back dry run; the probe tells
                # its kind again from its tokens before it sends anything).
                as_written = result.converted_sql is None
                converted = result.converted_sql or result.original_sql
                kind = result.statement_kind
                analyze = state.analyze and not as_written
                # Point the probe's search_path at the schema the converted query
                # should resolve UNQUALIFIED table names in (SELECT ... FROM orders),
                # so it hits the migrated table instead of failing with
                # relation-does-not-exist under the default public search_path. This
                # is the user's "Test against schema" pick when set, otherwise the
                # inferred default (a MySQL DB maps to a same-named PG schema).
                search_path = _effective_test_schema()
                state.begin_probe()
                render_results.refresh()
                # The probe is a network round-trip; run it off the event loop.
                probe = await run.io_bound(
                    lambda: probe_statement(
                        converted, kind, factory, analyze=analyze,
                        search_path=search_path, as_written=as_written,
                    )
                )
                state.set_probe(probe)
                if ai_post_event is not None:
                    if probe.outcome is ProbeOutcome.PASSED:
                        event_text = "Query runs on Aurora DSQL"
                        if probe.dpu is not None:
                            event_text += f" (≈ {_fmt_dpu(probe.dpu.total)} DPU)"
                        ai_post_event(text=event_text, status="success")
                    elif probe.outcome is ProbeOutcome.FAILED and not probe.connected:
                        ai_post_event(text="Could not connect to Aurora DSQL", status="error")
                    elif probe.outcome is ProbeOutcome.FAILED:
                        code = (
                            f" (SQLSTATE {probe.error_code})"
                            if probe.error_code
                            else ""
                        )
                        ai_post_event(
                            text=f"Aurora DSQL rejected the query{code}",
                            status="error",
                        )
                    else:
                        ai_post_event(text="Target test skipped", status="info")
                render_results.refresh()

            def _query_streamer(strategist_now, system):
                # One streamer for both query chats. With the shared read-only tools,
                # the chat can check the statement against the real converted/target
                # schema (does this table/column exist on the target yet?); without
                # them it stays a plain grounded chat.
                #
                # ``strategist_now`` is a FACTORY called on every send, not a strategist:
                # the app-wide panel keeps this streamer while the scope stays open, so a
                # strategist built when the chat opened would keep answering -- and
                # latching denials -- with the Bedrock model / region / AWS profile of
                # that moment after the operator switched to a verified one.
                def _stream(messages, on_delta):
                    if ai_tools is not None and ai_tool_execute is not None:
                        return strategist_now().tool_chat(
                            system, messages, on_delta,
                            tools=ai_tools, execute=ai_tool_execute,
                        )
                    return strategist_now().stream_chat(system, messages, on_delta)

                return _stream

            def on_ask_ai() -> None:
                # Open the SAME shared right chat drawer the Evaluation / Schema
                # Conversion screens use, grounded on this query's conversion and
                # any target error captured by the probe (so the AI can fix the
                # real failure). Advisory only -- nothing is auto-applied.
                result = state.result
                if result is None or open_ai_scope is None or not ai_is_usable(session):
                    return
                from dsql_migrator.core.assessment_strategist import (
                    AssessmentStrategist,
                )
                from dsql_migrator.ui.ai_tools import ai_safe_error_text

                probe = state.probe
                # A test that could not connect sent nothing: no target error to fix.
                # EXPLAIN ANALYZE runs the query, so its error can quote a value from a row.
                target_error = (
                    ai_safe_error_text(probe.detail)
                    + (f" (SQLSTATE {probe.error_code})" if probe.error_code else "")
                    if probe is not None
                    and probe.outcome is ProbeOutcome.FAILED
                    and probe.connected
                    else None
                )
                engine = _result_engine_word()
                system = build_query_chat_system(
                    result.original_sql,
                    result.converted_sql or "",
                    target_error=target_error,
                    # Feed the tool's own deterministic conversion notes (lock semantics,
                    # unconvertible idioms) so the AI builds on them, not around them.
                    warnings=[
                        f"[{w.classification}] {w.message}" for w in result.warnings
                    ],
                    source_engine=engine,
                )

                def strategist_now() -> AssessmentStrategist:
                    # Per SEND (see _query_streamer).
                    return AssessmentStrategist(
                        session.ai_assist,
                        aws_profile=getattr(session, "aws_profile", None),
                        source_engine=engine,
                    )

                first_question = (
                    "This converted query was rejected by Aurora DSQL. Why, and how "
                    "do I fix it so it runs?"
                    if target_error is not None
                    else f"Review this {engine} → Aurora DSQL conversion: is it correct, "
                    "will it run on DSQL, and how would you improve it?"
                )
                open_ai_scope(
                    # Per query: a second query opens its own conversation (and asks its
                    # own seed) instead of continuing the first one's.
                    scope_id=f"query-converter:review:{_query_scope_key(result)}",
                    title="AI DBA",
                    subtitle="Query Converter",
                    chip="Query Converter",
                    seed_question=first_question,
                    streamer=_query_streamer(strategist_now, system),
                )

            def on_optimize_ai() -> None:
                # Open the SAME right chat drawer, but grounded on making THIS
                # query efficient on Aurora DSQL: the model gets the converted SQL,
                # the DSQL efficiency rubric, and (when a Test captured them) the
                # real EXPLAIN plan + DPU. Under each reply a "Test rewrite on
                # target" action re-runs the probe on the model's proposed SQL and
                # feeds the before/after DPU back AS A NEW AI TURN, so the same
                # assistant reports how much it actually improved. Advisory only —
                # nothing is auto-applied; the user copies SQL back to run for real.
                result = state.result
                if result is None or open_ai_scope is None or not ai_is_usable(session):
                    return
                from dsql_migrator.core.assessment_strategist import (
                    AssessmentStrategist,
                )

                probe = state.probe
                baseline_dpu = (
                    probe.dpu.total
                    if probe is not None and probe.dpu is not None
                    else None
                )
                engine = _result_engine_word()
                system = build_query_optimize_system(
                    result.original_sql,
                    result.converted_sql or "",
                    plan=probe.plan if probe is not None else None,
                    dpu_total=baseline_dpu,
                    analyzed=probe.analyzed if probe is not None else False,
                    source_engine=engine,
                )

                def strategist_now() -> AssessmentStrategist:
                    # Per SEND (see _query_streamer).
                    return AssessmentStrategist(
                        session.ai_assist,
                        aws_profile=getattr(session, "aws_profile", None),
                        source_engine=engine,
                    )

                # send_turn (returned by open_chat) lets us drive a follow-up turn
                # so the re-test result is delivered BY THE AI, not as a raw panel.
                sender: dict[str, object] = {"send": None}

                async def _retest_rewrite(reply_markdown: str) -> None:
                    # Pull the model's proposed SQL out of the reply, re-run the
                    # read-only probe (EXPLAIN ANALYZE for a DPU number), then ask
                    # the SAME assistant to compare it to the baseline.
                    send = sender["send"]
                    if send is None:
                        return
                    is_open = getattr(send, "is_open", None)
                    if callable(is_open) and not is_open():
                        # Its re-test would not be asked -- AI Assist is off, or the reply is
                        # of a chat no longer open -- so the probe is not run on the target
                        # for nothing.
                        ui.notify(
                            "Enable AI Assist on the Connect screen to use AI DBA."
                            if ai_availability(session) == AI_OFF
                            else "This rewrite came from an AI chat that is no longer open: "
                            "open Tune with AI DBA again and use Test rewrite on a reply there.",
                            type="info",
                        )
                        return
                    rewrite = extract_sql_from_reply(reply_markdown)
                    if not rewrite:
                        ui.notify(
                            "No runnable SELECT found in the AI reply to test "
                            "(e.g. it only suggested an index or DDL). Ask the AI "
                            "for a rewritten SELECT in a ```sql block.",
                            type="warning",
                        )
                        return
                    if not session.has_target():
                        ui.notify(
                            "Verify the target connection first (Connect screen).",
                            type="warning",
                        )
                        return
                    target_config = session.target_config
                    assert target_config is not None
                    factory = make_factory(
                        target_config, getattr(session, "aws_profile", None)
                    )
                    # Set the SAME search_path the initial Test used (the user's
                    # "Test against schema" pick or the inferred default), so a rewrite
                    # that uses UNQUALIFIED table names is resolved against the schema
                    # the original passed under -- otherwise it is falsely REJECTED
                    # against the default (public) search_path.
                    _search_path = _effective_test_schema()
                    ui.notify("Re-testing the rewrite on the target…", type="info")
                    # EXPLAIN ANALYZE so DSQL emits the DPU estimate to compare. The
                    # rewrite is a PURE SELECT (extract_sql_from_reply refuses any DML,
                    # incl. a data-modifying CTE), so ANALYZE never executes a write.
                    rprobe = await run.io_bound(
                        lambda: probe_statement(
                            rewrite, StatementKind.SELECT, factory, analyze=True,
                            search_path=_search_path,
                        )
                    )
                    # If the reply suggested a CREATE INDEX, extract_sql_from_reply
                    # dropped it (the read-only playground can't create it) -- tell the
                    # AI so the measured delta isn't mistaken for the rewrite alone.
                    _index_dropped = "create index" in (reply_markdown or "").lower()
                    send(  # type: ignore[operator]
                        _build_retest_turn(
                            rprobe, baseline_dpu, rewrite_sql=rewrite,
                            index_dropped=_index_dropped,
                        )
                    )

                tuning_seed = (
                    "Rewrite this converted query to run more efficiently on "
                    "Aurora DSQL. Explain in detail what you changed and why it "
                    "is cheaper on DSQL (scan type / filter layer / fewer bytes "
                    "and DPU) — and keep the results identical."
                )
                tuning_streamer = _query_streamer(strategist_now, system)
                # Only offer the re-test when the reply actually contains a runnable
                # rewritten query — a reply that just concludes "already efficient"
                # (no ```sql SELECT) gets no button.
                footer_visible = lambda md: extract_sql_from_reply(md) is not None  # noqa: E731
                # open_scope returns the send(text) callable the "Test rewrite"
                # follow-up turn drives.
                sender["send"] = open_ai_scope(
                    scope_id=f"query-converter:tune:{_query_scope_key(result)}",
                    title="AI DBA",
                    subtitle="Query Converter · Aurora DSQL efficiency",
                    chip="Query Converter",
                    seed_question=tuning_seed,
                    streamer=tuning_streamer,
                    footer_label="Test rewrite on target",
                    footer_action=_retest_rewrite,
                    footer_visible=footer_visible,
                )

            with ui.row().classes("items-center gap-2"):
                ui.button("Convert", icon="sync_alt", on_click=on_convert).props(
                    "color=primary"
                )

            render_results()

    def _render_test_panel(
        result: QueryConversionResult,
        on_test: Callable[[], object],
        refresh: Callable[[], None],
    ) -> None:
        """Render the 'Test on target' action + the probe verdict / progress."""
        testable = is_testable(result)
        has_target = session.has_target()
        is_select = result.statement_kind is StatementKind.SELECT
        # A PostgreSQL statement the converter could not read, sent as written.
        as_written = testable and result.converted_sql is None
        with ui.row().classes("items-center gap-2 flex-wrap"):
            test_button = ui.button(
                "Test on target", icon="play_arrow", on_click=on_test
            ).props("color=primary outline")
            if not testable or not has_target or state.probing:
                test_button.disable()
            if not testable and result.converted_sql is None:
                test_button.tooltip(_NOT_READ_TOOLTIP)
            elif not testable:
                test_button.tooltip(
                    "Only a converted SELECT (EXPLAIN) or DDL (dry run) can be "
                    "tested; DML is never executed."
                )
            elif not has_target:
                test_button.tooltip(
                    "Verify the target connection on the Connect screen first."
                )
            elif as_written:
                test_button.tooltip(_AS_WRITTEN_TOOLTIP[result.statement_kind])
            # ANALYZE only applies to a SELECT (it executes the query for real
            # stats); for DDL the dry-run already runs+rolls back, so hide it.
            if is_select and as_written:
                analyze_switch = ui.switch(
                    "Run EXPLAIN ANALYZE (+ DPU cost)", value=False
                ).props("dense")
                analyze_switch.disable()
                analyze_switch.tooltip(
                    "Not for a statement sent as written: EXPLAIN ANALYZE runs the "
                    "query, and the converter could not read this one to tell it only "
                    "reads. It is planned with plain EXPLAIN."
                )
            elif is_select:
                ui.switch(
                    "Run EXPLAIN ANALYZE (+ DPU cost)",
                    value=state.analyze,
                    on_change=lambda e: setattr(state, "analyze", bool(e.value)),
                ).props("dense").tooltip(
                    "EXPLAIN ANALYZE VERBOSE actually executes the (read-only) query "
                    "on the target to capture real timings, row counts, and Aurora "
                    "DSQL's per-statement DPU cost estimate. Off = plan-only EXPLAIN "
                    "(the query is not executed, no cost estimate)."
                )
            # "Test against schema": which schema the probe resolves UNQUALIFIED table
            # names in (search_path). Populated from the target's user schemas in the
            # background and defaulted to the inferred schema, so it needs no attention
            # on the happy path but lets the user retarget when a table was migrated
            # under a different schema. Shown once the list has loaded and is non-empty
            # (while it loads, Test still works against the inferred default).
            schemas = state.target_schemas
            if has_target and testable and schemas:
                effective = _effective_test_schema()
                options = list(schemas)
                # Keep an inferred default selectable even if it holds no tables yet
                # (so it wouldn't appear in the object-derived list).
                if effective and effective not in options:
                    options = [effective] + options
                ui.select(
                    options,
                    value=effective,
                    label="Test against schema",
                    on_change=lambda e: setattr(
                        state, "test_schema", e.value or None
                    ),
                ).props("dense outlined options-dense").style(
                    "min-width: 200px"
                ).tooltip(
                    "The converted query's unqualified table names (FROM orders) are "
                    "resolved in this schema (search_path). A MySQL database maps to a "
                    "same-named schema on the target — switch this if your table was "
                    "migrated under a different schema."
                )

        if state.probing:
            with ui.row().classes("items-center gap-2"):
                ui.spinner(size="sm")
                ui.label("Testing on the target...").classes(
                    "text-sm text-gray-500"
                )
            # Poll for the verdict, but only re-render ONCE the probe has finished.
            # ``refresh`` rebuilds the whole results region -- including the "Test on
            # target" button above and its tooltip -- and a q-tooltip is a CHILD of its
            # anchor, so an unconditional re-render every 0.4s destroyed the element the
            # pointer was over: the tooltip closed and only reopened on a fresh hover,
            # i.e. it flickered and could not be read. Nothing in this branch changes
            # between ticks (a spinner plus fixed text), so waiting for the state change
            # costs nothing and leaves the hovered tooltip alone.
            def _await_probe() -> None:
                if state.probing:
                    ui.timer(_POLL_INTERVAL_SECONDS, _await_probe, once=True)
                    return
                refresh()  # finished: now the verdict needs to be drawn

            ui.timer(_POLL_INTERVAL_SECONDS, _await_probe, once=True)
            return

        probe = state.probe
        if probe is not None:
            _render_probe(ui, probe)
            # A missing-relation rejection (42P01) is almost always a search_path
            # mismatch -- the query resolved unqualified names in the wrong schema.
            # Turn the raw error into an actionable next step rather than a dead end.
            if probe.outcome is ProbeOutcome.FAILED and probe.error_code == "42P01":
                effective = _effective_test_schema()
                have_picker = bool(state.target_schemas) and has_target and testable
                where = (
                    f'schema "{effective}"'
                    if effective
                    else "the default (public) search_path"
                )
                if have_picker:
                    body = (
                        f"The query was tested against {where}. If this table was "
                        "migrated under a different schema, pick it in \"Test against "
                        "schema\" above and run Test again."
                    )
                else:
                    body = (
                        f"The query was tested against {where}, and no matching table "
                        "was found. Apply the schema conversion / Full Load so the "
                        "table exists on the target, or connect the source with the "
                        "database that contains it, then test again."
                    )
                render_notice(
                    ui,
                    tone="info",
                    header="Table not found in the tested schema",
                    body=body,
                )

    def _render_ai_panel(
        result: QueryConversionResult,
        on_ask_ai: Callable[[], object],
        on_optimize_ai: Callable[[], object],
    ) -> None:
        """Render the AI-assist entry points: buttons that open the chat drawer.

        Shown only when AI assist is enabled for the session (Connect screen);
        otherwise a one-line hint nudges toward enabling it on a hard case. The
        chat itself happens in the SAME shared right drawer the Evaluation and
        Schema Conversion screens use -- advisory only, nothing auto-applied
        (Property 13).

        Two actions, both branded on the same assistant: "Review with AI DBA" /
        "Fix with AI DBA" (correctness), and — for a converted SELECT —
        "Tune with AI DBA", which opens the AI-DBA tuning chat grounded on
        the real EXPLAIN plan / DPU (when a Test has run) and offers an in-drawer
        "Test rewrite on target" action that re-probes the AI's SQL and asks the AI
        to report the before/after DPU improvement.
        """
        if not ai_is_usable(session):
            _render_ai_disabled_hint(ui, result)
            return

        ui.separator()
        # A failed target test makes "fix" the headline; otherwise "review".
        probe = state.probe
        failed = (
            probe is not None and probe.outcome is ProbeOutcome.FAILED and probe.connected
        )
        # Align the AI action verbs on the "… with AI DBA" noun (Fix / Review / Tune),
        # so both buttons read as the SAME assistant used across the app -- not "some
        # AI" here and "AI DBA" there.
        ask_label = "Fix with AI DBA" if failed else "Review with AI DBA"
        is_select = result.statement_kind is StatementKind.SELECT
        # The AI DBA tunes for efficiency, so it only makes sense once the query has
        # actually run on the target (a PASSED probe): the AI reasons from the real
        # EXPLAIN plan, and the re-test loop compares against a real baseline. Gate
        # the button on a successful Test on target for a converted SELECT.
        tested_ok = (
            is_select
            and result.converted_sql is not None
            and probe is not None
            and probe.outcome is ProbeOutcome.PASSED
        )
        # A baseline DPU (only from an EXPLAIN ANALYZE test) lets the button show
        # the current cost and enables the before/after comparison after a re-test.
        baseline_dpu = (
            probe.dpu.total
            if probe is not None and probe.dpu is not None
            else None
        )
        with ui.row().classes("items-center gap-2 flex-wrap"):
            ui.button(
                ask_label, icon="auto_awesome", on_click=on_ask_ai
            ).props("color=primary outline")
            if tested_ok:
                tune_label = "Tune with AI DBA"
                if baseline_dpu is not None:
                    tune_label += f"  (now ≈ {_fmt_dpu(baseline_dpu)} DPU)"
                ui.button(
                    tune_label, icon="tune", on_click=on_optimize_ai
                ).props("color=primary outline")
        # Footer hint adapts: nudge toward Testing first (so the tuner appears),
        # and toward ANALYZE (so a DPU baseline exists for the before/after proof).
        if tested_ok and baseline_dpu is None:
            hint = (
                "Tip: re-run Test with the EXPLAIN ANALYZE toggle on to capture a "
                "DPU baseline — then the AI DBA can prove how much its rewrite saves."
            )
        elif not tested_ok and is_select and result.converted_sql is not None:
            hint = (
                "Run Test on target first (ideally with EXPLAIN ANALYZE) to unlock "
                "\"Tune with AI DBA\" — it tunes from the real query plan and cost."
            )
        else:
            hint = (
                "Opens the AI chat (same as Evaluation / Schema Conversion); "
                "advisory only, nothing is auto-applied."
            )
        ui.label(hint).classes("text-xs text-gray-500")

    content.__name__ = "query_playground_content"
    return content


def _render_ai_disabled_hint(ui: object, result: QueryConversionResult) -> None:
    """When AI is off, nudge toward enabling it -- more pointedly on a hard case."""
    needs_help = result.classification is not Classification.AUTO
    if not needs_help:
        return
    render_notice(
        ui,
        tone="info",
        header="AI Assist can help here",
        body=(
            "This statement needs manual review. Enable AI Assist on the Connect "
            "screen to chat with the AI about a DSQL rewrite and an explanation."
        ),
    )


# The three safety guarantees, shown prominently so a worried customer sees them
# before doing anything. (icon, bold lead, explanation).
_SAFETY_POINTS: tuple[tuple[str, str, str], ...] = (
    (
        "block",
        "INSERT / UPDATE / DELETE are never executed",
        "Data-changing statements are converted and analyzed only — they are NOT "
        "run against the target. Your data cannot be modified here.",
    ),
    (
        "lock",
        "The source database is never touched",
        "The playground only reads the SQL you paste; it opens no connection to "
        "the source.",
    ),
    (
        "fact_check",
        "Tests on the target are non-destructive",
        "SELECT is checked with read-only EXPLAIN; DDL runs inside a transaction "
        "that is always rolled back, so nothing is persisted.",
    ),
)


def _render_safety_banner(ui: object) -> None:
    """Render the always-visible "your data is safe" guarantee panel.

    A prominent green, bordered Cloudscape-style panel with a shield header and
    three explicit guarantees -- the strongest being that INSERT/UPDATE/DELETE are
    never executed. Pinned above the input so a customer worried about data
    safety is reassured before they paste anything.
    """
    with ui.card().classes(  # type: ignore[attr-defined]
        "w-full !shadow-none border border-green-300 rounded-lg p-0 overflow-hidden "
        "bg-green-50"
    ):
        with ui.row().classes(  # type: ignore[attr-defined]
            "items-center gap-2 no-wrap w-full px-3 py-2 border-b border-green-200 "
            "bg-green-100"
        ):
            ui.icon("verified_user", color="green-7").classes("text-xl")  # type: ignore[attr-defined]
            ui.label("Safe by design — your data is never modified").classes(  # type: ignore[attr-defined]
                "text-sm font-semibold text-green-900"
            )
        with ui.column().classes("w-full gap-2 px-3 py-2"):  # type: ignore[attr-defined]
            for icon_name, lead, explanation in _SAFETY_POINTS:
                with ui.row().classes("items-start gap-2 no-wrap w-full"):  # type: ignore[attr-defined]
                    ui.icon(icon_name, color="green-7").classes(  # type: ignore[attr-defined]
                        "text-base mt-0.5"
                    )
                    with ui.column().classes("gap-0 min-w-0 flex-1"):  # type: ignore[attr-defined]
                        ui.label(lead).classes(  # type: ignore[attr-defined]
                            "text-sm font-semibold text-green-900"
                        )
                        ui.label(explanation).classes(  # type: ignore[attr-defined]
                            "text-xs text-green-800"
                        )


# What testing does with a PostgreSQL statement the converter could not read (the kind line).
_AS_WRITTEN_KIND_HELP: dict[StatementKind, str] = {
    StatementKind.SELECT: (
        "Testable as written with plain EXPLAIN (plans the query; it is not run)."
    ),
    StatementKind.DDL: (
        "Testable as written, as a dry run (executed inside a transaction that is rolled "
        "back; nothing is persisted)."
    ),
}
# The Test on target tooltips of a statement the converter could not read.
_NOT_READ_TOOLTIP = (
    "There is no converted statement to test: the converter could not read this one. "
    "Fix or rewrite it, then convert it again."
)
_AS_WRITTEN_TOOLTIP: dict[StatementKind, str] = {
    StatementKind.SELECT: (
        "Sends the statement as written (the converter could not read it), planned with "
        "plain EXPLAIN: it is not run."
    ),
    StatementKind.DDL: (
        "Sends the statement as written (the converter could not read it), as a dry run "
        "inside a transaction that is rolled back: nothing is kept."
    ),
}


def _render_conversion(
    ui: object, result: QueryConversionResult, *, source_word: str = "MySQL"
) -> None:
    """Render the conversion verdict, kind banner, side-by-side SQL, and warnings.

    ``source_word`` names the source engine on the original statement's card ("MySQL",
    "PostgreSQL": :func:`source_engine_word`)."""
    tone, label = classification_tone(result.classification)
    badge_tone, kind_label, kind_help = kind_meta(result.statement_kind)
    if result.converted_sql is None:
        kind_help = (
            _AS_WRITTEN_KIND_HELP[result.statement_kind]
            if is_testable(result)
            else "Not test-run: the converter could not read the statement."
        )

    # Statement kind + what testing it does.
    with ui.row().classes("items-center gap-2 flex-wrap"):  # type: ignore[attr-defined]
        ui.label("Statement type:").classes("text-sm text-gray-500")  # type: ignore[attr-defined]
        ui.label(kind_label).classes(  # type: ignore[attr-defined]
            "text-xs leading-tight border rounded px-2 py-0.5 "
            + badge_classes(badge_tone)
        )
        ui.label(kind_help).classes("text-xs text-gray-500")  # type: ignore[attr-defined]

    # For a data-changing statement, reinforce the guarantee as a full notice
    # (not just the grey kind-help line) so a worried customer sees it clearly.
    if result.statement_kind is StatementKind.DML:
        render_notice(
            ui,
            tone="success",
            icon="block",
            header="This will NOT run on the target",
            body=(
                "INSERT / UPDATE / DELETE is converted and analyzed only. The "
                "playground never executes data-changing statements against the "
                "target, so your data cannot be modified here."
            ),
        )

    # Side-by-side original (the source's) vs converted (DSQL).
    with ui.row().classes("w-full gap-3 no-wrap items-stretch"):  # type: ignore[attr-defined]
        _render_sql_card(ui, f"Original ({source_word})", result.original_sql)
        _render_sql_card(
            ui,
            "Converted (Aurora DSQL)",
            result.converted_sql or "-- could not be converted; see warnings below",
        )

    # Conversion verdict notice.
    if result.classification is Classification.AUTO:
        body = "No conversion issues were found for this statement."
        if result.warnings:  # Automatic notes only: what was left out, or ASYNC added
            body += (
                " The note below is for information: no action needed."
                if len(result.warnings) == 1
                else " The notes below are for information: no action needed."
            )
        render_notice(ui, tone="success", header="Converted cleanly", body=body)
    else:
        render_notice(
            ui,
            tone=tone,
            header=label,
            body="Review the conversion notes below before using this statement.",
        )

    # Per-warning notices. An Automatic note (SET NAMES utf8mb4 COLLATE x, written without
    # its COLLATE) is for information: no action needed.
    for warning in result.warnings:
        w_tone = (
            "info"
            if warning.classification is Classification.AUTO
            else classification_tone(warning.classification)[0]
        )
        render_notice(
            ui,
            tone=w_tone,
            header=warning_header(warning.code),
            body=warning.message,
        )


def _render_sql_card(ui: object, title: str, sql: str) -> None:
    """Render one titled, monospaced SQL card (half of the side-by-side pair)."""
    with ui.card().classes(  # type: ignore[attr-defined]
        "flex-1 min-w-0 !shadow-none border border-gray-200 rounded-lg p-0 "
        "overflow-hidden self-stretch"
    ):
        with ui.row().classes(  # type: ignore[attr-defined]
            "items-center gap-2 w-full px-3 py-2 border-b border-gray-200 bg-gray-50"
        ):
            ui.label(title).classes("text-xs font-semibold text-gray-700")  # type: ignore[attr-defined]
        render_code(ui, sql, language="sql").classes(
            "qp-sql w-full text-xs"
        )


def _render_probe(ui: object, probe: ExecutionProbe) -> None:
    """Render the target test-run verdict + (for SELECT) the captured query plan."""
    tone = probe_outcome_tone(probe.outcome)
    header = {
        ProbeOutcome.PASSED: "Runs on Aurora DSQL",
        ProbeOutcome.FAILED: "Aurora DSQL rejected the statement",
        ProbeOutcome.SKIPPED: "Not test-run",
    }.get(probe.outcome, "Test result")
    if not probe.connected:
        header = "Could not connect to Aurora DSQL"
    body = probe.detail
    if probe.error_code:
        body = f"{body} (SQLSTATE {probe.error_code})"
    render_notice(ui, tone=tone, header=header, body=body)

    # Aurora DSQL's per-statement DPU cost estimate (only from ANALYZE VERBOSE).
    if probe.dpu is not None:
        _render_dpu_card(ui, probe.dpu)

    # Show the captured EXPLAIN / EXPLAIN ANALYZE query plan, when present.
    if probe.plan:
        _render_plan_card(ui, probe)


def _fmt_dpu(value: float) -> str:
    """Format a DPU value with enough precision for small per-statement costs."""
    return f"{value:.5f}"


def _fmt_usd(value: float) -> str:
    """Format a small USD cost without losing tiny per-statement amounts."""
    if value <= 0:
        return "$0.00"
    if value < 0.01:
        # Per-statement costs are tiny; show enough significant digits to be useful.
        return f"${value:.8f}".rstrip("0").rstrip(".")
    return f"${value:,.4f}"


def _render_dpu_card(ui: object, dpu: "object") -> None:
    """Render Aurora DSQL's per-statement DPU cost estimate (simple, one line).

    A light bordered strip: the Total DPU is the headline (with the advisory USD
    cost beside it), the Compute / Read / Write split is a quiet secondary line,
    and a one-line footnote notes the cost is approximate. The DPU numbers are
    DSQL's own estimate (EXPLAIN ANALYZE VERBOSE); only the USD figure is
    tool-derived (Total × per-DPU price).
    """
    headline = f"{_fmt_dpu(dpu.total)} DPU"  # type: ignore[attr-defined]
    if dpu.estimated_cost_usd is not None:  # type: ignore[attr-defined]
        headline += f"  ·  ≈ {_fmt_usd(dpu.estimated_cost_usd)}"  # type: ignore[attr-defined]
    with ui.row().classes(  # type: ignore[attr-defined]
        "items-center gap-2 no-wrap w-full rounded-md border border-gray-200 "
        "bg-gray-50 px-3 py-2"
    ):
        ui.icon("savings", color="grey-6").classes("text-base shrink-0")  # type: ignore[attr-defined]
        with ui.column().classes("gap-0 min-w-0 flex-1"):  # type: ignore[attr-defined]
            with ui.row().classes("items-baseline gap-2 no-wrap"):  # type: ignore[attr-defined]
                ui.label("Estimated cost").classes(  # type: ignore[attr-defined]
                    "text-xs text-gray-500 shrink-0"
                )
                ui.label(headline).classes(  # type: ignore[attr-defined]
                    "text-sm font-semibold text-gray-800 font-mono"
                )
            ui.label(  # type: ignore[attr-defined]
                f"Compute {_fmt_dpu(dpu.compute)} · Read {_fmt_dpu(dpu.read)} · "  # type: ignore[attr-defined]
                f"Write {_fmt_dpu(dpu.write)} DPU — DSQL's own estimate; "  # type: ignore[attr-defined]
                "cost approximate (varies by Region)."
            ).classes("text-[11px] text-gray-400")


def _render_plan_card(ui: object, probe: ExecutionProbe) -> None:
    """Render the captured query plan in a titled, monospaced card."""
    title = (
        "Query plan (EXPLAIN ANALYZE — actually executed)"
        if probe.analyzed
        else "Query plan (EXPLAIN — planned, not executed)"
    )
    with ui.card().classes(  # type: ignore[attr-defined]
        "w-full min-w-0 !shadow-none border border-gray-200 rounded-lg p-0 "
        "overflow-hidden"
    ):
        with ui.row().classes(  # type: ignore[attr-defined]
            "items-center gap-2 w-full px-3 py-2 border-b border-gray-200 bg-gray-50"
        ):
            ui.icon("account_tree", color="primary").classes("text-base")  # type: ignore[attr-defined]
            ui.label(title).classes("text-xs font-semibold text-gray-700")  # type: ignore[attr-defined]
        render_code(ui, probe.plan, language="text").classes(
            "qp-plan w-full text-xs"
        )


__all__ = [
    "PlaygroundState",
    "PlaygroundStore",
    "classification_tone",
    "kind_meta",
    "is_testable",
    "probe_outcome_tone",
    "build_query_playground_screen",
]
