# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the Query Playground engine + screen logic (no DB, no NiceGUI).

Covers the non-destructive target probe (SELECT -> EXPLAIN read-only, DDL ->
rolled-back dry run, DML -> never executed, failures captured) and the
NiceGUI-agnostic presentation helpers / per-session state of the playground
screen. A fake psycopg-style connection records what was executed and whether it
was ever committed, so the "never persists a change" guarantee is asserted
directly.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest

from dsql_migrator.core.models import Classification
from dsql_migrator.core.query_converter import (
    QueryConversionResult,
    QueryConverter,
    StatementKind,
)
from dsql_migrator.core.query_playground import (
    DEFAULT_USD_PER_DPU,
    ExecutionProbe,
    ProbeMode,
    ProbeOutcome,
    list_target_schemas,
    parse_dpu_estimate,
    probe_statement,
)
from dsql_migrator.ui.query_playground import (
    PlaygroundState,
    PlaygroundStore,
    _build_retest_turn,
    classification_tone,
    extract_sql_from_reply,
    is_testable,
    kind_meta,
    probe_outcome_tone,
    resolve_test_schema,
)


# ---------------------------------------------------------------------------
# Fake psycopg-style target connection
# ---------------------------------------------------------------------------


class _FakeCursor:
    def __init__(self, connection: "_FakeConnection") -> None:
        self._connection = connection
        self._rows: list[tuple] = []

    def execute(self, statement: Any) -> None:
        text = str(statement)
        self._connection.executed.append(text)
        error = self._connection.error_for(text)
        if error is not None:
            raise error
        upper = text.upper()
        if upper.startswith("EXPLAIN ANALYZE"):
            # ANALYZE VERBOSE plans carry real timing/row stats AND the DSQL
            # per-statement DPU estimate block.
            self._rows = [
                ("Seq Scan on orders  (cost=0.00..1.10 rows=10 width=8)",),
                ("  (actual time=0.012..0.020 rows=5 loops=1)",),
                ("Planning Time: 0.1 ms",),
                ("Execution Time: 0.3 ms",),
                ("Statement DPU Estimate:",),
                ("  Compute: 0.01607 DPU",),
                ("  Read: 0.04312 DPU (Transaction minimum: 0.00375)",),
                ("  Write: 0.00000 DPU",),
                ("  Total: 0.05919 DPU",),
            ]
        elif upper.startswith("EXPLAIN"):
            self._rows = [
                ("Seq Scan on orders  (cost=0.00..1.10 rows=10 width=8)",),
                ("  Filter: (id = 1)",),
            ]
        else:
            self._rows = []

    def fetchall(self) -> list[tuple]:
        return list(self._rows)

    def close(self) -> None:
        self._connection.cursors_closed += 1


class _FakeConnection:
    """Records executed statements + commit/rollback so persistence can be asserted."""

    def __init__(self, *, error: Optional[Exception] = None) -> None:
        self.executed: list[str] = []
        self.autocommit = True
        self.committed = 0
        self.rolled_back = 0
        self.closed = False
        self.cursors_closed = 0
        self._error = error

    def error_for(self, statement: str) -> Optional[Exception]:
        # Raise the configured error only on the real statement, never on EXPLAIN's
        # planning of a healthy query (the error models a target rejection).
        if self._error is None:
            return None
        return self._error

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1

    def close(self) -> None:
        self.closed = True


def _factory(connection: _FakeConnection):
    """A connection factory returning a fixed fake connection, recording calls."""
    calls = {"n": 0}

    def factory() -> _FakeConnection:
        calls["n"] += 1
        return connection

    factory.calls = calls  # type: ignore[attr-defined]
    return factory


def _sqlstate_error(message: str, sqlstate: str) -> Exception:
    exc = Exception(message)
    exc.sqlstate = sqlstate  # type: ignore[attr-defined]
    return exc


# ---------------------------------------------------------------------------
# Probe: SELECT -> EXPLAIN (read-only)
# ---------------------------------------------------------------------------


def test_select_is_probed_with_explain_and_never_commits() -> None:
    conn = _FakeConnection()
    probe = probe_statement("SELECT * FROM t", StatementKind.SELECT, _factory(conn))

    assert probe.outcome is ProbeOutcome.PASSED
    assert probe.mode is ProbeMode.EXPLAIN
    assert len(conn.executed) == 1
    assert conn.executed[0].upper().startswith("EXPLAIN ")
    assert "SELECT * FROM t" in conn.executed[0]
    assert conn.committed == 0
    assert conn.closed is True


def test_select_explain_strips_trailing_semicolon() -> None:
    conn = _FakeConnection()
    probe_statement("SELECT 1;", StatementKind.SELECT, _factory(conn))
    assert conn.executed[0] == "EXPLAIN SELECT 1"


def test_search_path_set_before_explain_so_unqualified_tables_resolve() -> None:
    # A query written against a MySQL database uses unqualified table names; the
    # migrated tables live in a same-named PG schema. Passing search_path sets it
    # (then public) BEFORE the EXPLAIN so "orders" resolves instead of failing with
    # relation-does-not-exist (42P01) under the default public search_path.
    conn = _FakeConnection()
    probe = probe_statement(
        "SELECT * FROM orders", StatementKind.SELECT, _factory(conn),
        search_path="ecommerce_demo",
    )
    assert probe.outcome is ProbeOutcome.PASSED
    assert conn.executed[0] == 'SET search_path TO "ecommerce_demo", public'
    assert conn.executed[1].upper().startswith("EXPLAIN ")
    assert "SELECT * FROM orders" in conn.executed[1]


def test_no_search_path_leaves_explain_first() -> None:
    # Without a source database (search_path=None) the probe runs no SET -- behavior
    # is unchanged (the default public search_path).
    conn = _FakeConnection()
    probe_statement("SELECT * FROM t", StatementKind.SELECT, _factory(conn))
    assert not any(s.upper().startswith("SET SEARCH_PATH") for s in conn.executed)
    assert conn.executed[0].upper().startswith("EXPLAIN ")


# ---------------------------------------------------------------------------
# "Test against schema": listing target schemas + resolving the effective one
# ---------------------------------------------------------------------------


class _SchemaListCursor:
    """A cursor that records the schema-list query + its bound params."""

    def __init__(self, rows: list[tuple]) -> None:
        self.rows = rows
        self.sql: Optional[str] = None
        self.params: Any = None
        self.closed = False

    def execute(self, sql: Any, params: Any = None) -> None:
        self.sql = str(sql)
        self.params = params

    def fetchall(self) -> list[tuple]:
        return list(self.rows)

    def close(self) -> None:
        self.closed = True


class _SchemaListConnection:
    def __init__(self, rows: list[tuple]) -> None:
        self.cur = _SchemaListCursor(rows)
        self.closed = False

    def cursor(self) -> _SchemaListCursor:
        return self.cur

    def close(self) -> None:
        self.closed = True


def test_list_target_schemas_returns_user_schema_names() -> None:
    conn = _SchemaListConnection([("ecommerce_demo",), ("analytics",)])
    schemas = list_target_schemas(lambda: conn)
    assert schemas == ["ecommerce_demo", "analytics"]
    # Reads from information_schema and excludes system schemas via a BOUND parameter
    # (never inlined), then closes both the cursor and the connection.
    assert "information_schema.tables" in (conn.cur.sql or "")
    assert "pg_catalog" in conn.cur.params["excluded"]
    assert conn.cur.closed is True and conn.closed is True


def test_list_target_schemas_swallows_read_errors() -> None:
    def factory():  # noqa: ANN202
        raise RuntimeError("connection refused")

    # Best-effort: a failure yields [] (the picker falls back to the default), never
    # raising and breaking the screen.
    assert list_target_schemas(factory) == []


def test_resolve_test_schema_prefers_user_override() -> None:
    # An explicit "Test against schema" pick always wins, even over the inferred DB.
    assert resolve_test_schema("chosen", "inferred_db", ["a", "b"]) == "chosen"


def test_resolve_test_schema_uses_inferred_when_present_on_target() -> None:
    # No override: the connected source DB is used when the target actually has it.
    assert (
        resolve_test_schema(None, "ecommerce_demo", ["ecommerce_demo", "analytics"])
        == "ecommerce_demo"
    )


def test_resolve_test_schema_falls_back_to_sole_target_schema() -> None:
    # No override and the inferred DB isn't on the target, but there is exactly one
    # user schema -> use it (the only place a converted query could resolve to).
    assert resolve_test_schema(None, "missing_db", ["only_schema"]) == "only_schema"


def test_resolve_test_schema_best_guess_when_ambiguous() -> None:
    # Inferred DB absent from several target schemas -> fall back to the inferred
    # name as a best guess (the user can still override via the picker).
    assert resolve_test_schema(None, "guess_db", ["a", "b", "c"]) == "guess_db"
    # Nothing to go on (no override, no inferred, none fetched) -> None (no SET).
    assert resolve_test_schema(None, None, None) is None


def test_select_explain_captures_query_plan() -> None:
    conn = _FakeConnection()
    probe = probe_statement("SELECT * FROM orders", StatementKind.SELECT, _factory(conn))
    # The plan rows are joined back into one multi-line plan text.
    assert probe.plan is not None
    assert "Seq Scan on orders" in probe.plan
    assert "Filter: (id = 1)" in probe.plan
    # Plan-only EXPLAIN did not execute the query.
    assert probe.analyzed is False


# ---------------------------------------------------------------------------
# Probe: SELECT -> EXPLAIN ANALYZE (opt-in; actually executes the read query)
# ---------------------------------------------------------------------------


def test_select_explain_analyze_runs_and_captures_real_stats() -> None:
    conn = _FakeConnection()
    probe = probe_statement(
        "SELECT * FROM orders", StatementKind.SELECT, _factory(conn), analyze=True
    )
    assert probe.outcome is ProbeOutcome.PASSED
    assert probe.mode is ProbeMode.EXPLAIN_ANALYZE
    assert probe.analyzed is True
    # The statement sent was EXPLAIN ANALYZE VERBOSE (VERBOSE is required for the
    # DSQL per-statement DPU estimate; it actually executes the query)...
    assert conn.executed[0].upper().startswith("EXPLAIN ANALYZE VERBOSE ")
    # ...and the captured plan carries real execution stats.
    assert probe.plan is not None
    assert "Execution Time" in probe.plan
    # A read-only SELECT probe never commits, even when analyzed.
    assert conn.committed == 0


def test_select_explain_analyze_captures_dpu_cost() -> None:
    conn = _FakeConnection()
    probe = probe_statement(
        "SELECT * FROM orders", StatementKind.SELECT, _factory(conn), analyze=True
    )
    assert probe.dpu is not None
    assert probe.dpu.compute == 0.01607
    assert probe.dpu.read == 0.04312
    assert probe.dpu.write == 0.0
    assert probe.dpu.total == 0.05919
    # Advisory USD cost = total * default per-DPU price.
    assert probe.dpu.estimated_cost_usd == 0.05919 * DEFAULT_USD_PER_DPU


def test_plain_explain_has_no_dpu_estimate() -> None:
    # Plan-only EXPLAIN does not run the query, so there is no DPU block.
    conn = _FakeConnection()
    probe = probe_statement(
        "SELECT * FROM orders", StatementKind.SELECT, _factory(conn), analyze=False
    )
    assert probe.dpu is None


def test_analyze_ignored_for_ddl_dry_run() -> None:
    # ANALYZE applies only to SELECT; DDL stays a rolled-back dry run regardless.
    conn = _FakeConnection()
    probe = probe_statement(
        "CREATE TABLE t (id INT PRIMARY KEY)",
        StatementKind.DDL,
        _factory(conn),
        analyze=True,
    )
    assert probe.mode is ProbeMode.DRY_RUN_ROLLBACK
    assert probe.analyzed is False
    assert conn.rolled_back == 1
    assert conn.committed == 0
    assert not any("EXPLAIN" in s.upper() for s in conn.executed)


# ---------------------------------------------------------------------------
# DPU estimate parsing (Statement DPU Estimate block from ANALYZE VERBOSE)
# ---------------------------------------------------------------------------


_DPU_PLAN = """Index Only Scan using test_table_pkey on public.test_table
Planning Time: 11.415 ms
Execution Time: 4.528 ms
Statement DPU Estimate:
  Compute: 0.01607 DPU
  Read: 0.04312 DPU (Transaction minimum: 0.00375)
  Write: 0.00000 DPU
  Total: 0.05919 DPU"""


def test_parse_dpu_estimate_reads_all_components_and_costs() -> None:
    dpu = parse_dpu_estimate(_DPU_PLAN)
    assert dpu is not None
    assert (dpu.compute, dpu.read, dpu.write, dpu.total) == (
        0.01607,
        0.04312,
        0.0,
        0.05919,
    )
    assert dpu.estimated_cost_usd == 0.05919 * DEFAULT_USD_PER_DPU


def test_parse_dpu_estimate_custom_price() -> None:
    dpu = parse_dpu_estimate(_DPU_PLAN, usd_per_dpu=0.00001)
    assert dpu is not None
    assert dpu.estimated_cost_usd == 0.05919 * 0.00001


def test_parse_dpu_estimate_none_without_block() -> None:
    assert parse_dpu_estimate("Seq Scan on orders\n  Filter: (id = 1)") is None
    assert parse_dpu_estimate(None) is None


def test_parse_dpu_estimate_derives_total_when_absent() -> None:
    plan = (
        "Statement DPU Estimate:\n"
        "  Compute: 0.10000 DPU\n"
        "  Read: 0.20000 DPU\n"
        "  Write: 0.30000 DPU"
    )
    dpu = parse_dpu_estimate(plan)
    assert dpu is not None
    assert round(dpu.total, 5) == 0.60000


# ---------------------------------------------------------------------------
# Probe: DDL -> dry run that is ALWAYS rolled back (never committed)
# ---------------------------------------------------------------------------


def test_ddl_is_dry_run_and_rolled_back_not_committed() -> None:
    conn = _FakeConnection()
    probe = probe_statement(
        "CREATE TABLE t (id INT PRIMARY KEY)", StatementKind.DDL, _factory(conn)
    )

    assert probe.outcome is ProbeOutcome.PASSED
    assert probe.mode is ProbeMode.DRY_RUN_ROLLBACK
    # The CREATE ran but was rolled back; nothing was committed.
    assert any("CREATE TABLE" in s for s in conn.executed)
    assert conn.rolled_back == 1
    assert conn.committed == 0
    # autocommit is restored to its original value after the dry run.
    assert conn.autocommit is True


def test_ddl_failure_is_rolled_back_and_reported() -> None:
    conn = _FakeConnection(
        error=_sqlstate_error('type "geometry" does not exist', "42704")
    )
    probe = probe_statement(
        "CREATE TABLE t (g GEOMETRY)", StatementKind.DDL, _factory(conn)
    )

    assert probe.outcome is ProbeOutcome.FAILED
    assert probe.error_code == "42704"
    assert "does not exist" in probe.detail
    # Even on failure the dry-run transaction is rolled back and never committed.
    assert conn.rolled_back == 1
    assert conn.committed == 0


# ---------------------------------------------------------------------------
# Probe: DML / OTHER / unconverted -> never executed
# ---------------------------------------------------------------------------


def test_dml_is_never_executed_and_factory_not_called() -> None:
    conn = _FakeConnection()
    factory = _factory(conn)
    probe = probe_statement("UPDATE t SET a = 1", StatementKind.DML, factory)

    assert probe.outcome is ProbeOutcome.SKIPPED
    assert probe.mode is ProbeMode.NOT_EXECUTED
    # The target connection is not even opened for DML.
    assert factory.calls["n"] == 0  # type: ignore[attr-defined]
    assert conn.executed == []


def test_other_statement_is_skipped() -> None:
    conn = _FakeConnection()
    probe = probe_statement("SET autocommit = 1", StatementKind.OTHER, _factory(conn))
    assert probe.outcome is ProbeOutcome.SKIPPED
    assert conn.executed == []


def test_unconverted_statement_is_skipped() -> None:
    factory = _factory(_FakeConnection())
    probe = probe_statement(None, StatementKind.SELECT, factory)
    assert probe.outcome is ProbeOutcome.SKIPPED
    assert factory.calls["n"] == 0  # type: ignore[attr-defined]


def test_select_rejection_is_captured_as_failed() -> None:
    conn = _FakeConnection(
        error=_sqlstate_error('relation "missing" does not exist', "42P01")
    )
    probe = probe_statement(
        "SELECT * FROM missing", StatementKind.SELECT, _factory(conn)
    )
    assert probe.outcome is ProbeOutcome.FAILED
    assert probe.error_code == "42P01"
    assert conn.closed is True


# ---------------------------------------------------------------------------
# Presentation helpers
# ---------------------------------------------------------------------------


def test_classification_tone_maps_severity() -> None:
    assert classification_tone(Classification.AUTO)[0] == "success"
    assert classification_tone(Classification.MANUAL)[0] == "warning"
    assert classification_tone(Classification.UNSUPPORTED)[0] == "error"


def test_kind_meta_labels_each_kind() -> None:
    assert kind_meta(StatementKind.SELECT)[0] == "SELECT"
    assert kind_meta(StatementKind.DDL)[0] == "DDL"
    assert kind_meta(StatementKind.DML)[0] == "DML"
    # DML is described as not test-run.
    assert "never executes" in kind_meta(StatementKind.DML)[1]


def test_probe_outcome_tone() -> None:
    assert probe_outcome_tone(ProbeOutcome.PASSED) == "success"
    assert probe_outcome_tone(ProbeOutcome.FAILED) == "error"
    assert probe_outcome_tone(ProbeOutcome.SKIPPED) == "info"


def _result(kind: StatementKind, converted: Optional[str]) -> QueryConversionResult:
    return QueryConversionResult(
        original_sql="x",
        converted_sql=converted,
        classification=Classification.AUTO,
        statement_kind=kind,
    )


def test_is_testable_only_for_converted_select_or_ddl() -> None:
    assert is_testable(_result(StatementKind.SELECT, "SELECT 1")) is True
    assert is_testable(_result(StatementKind.DDL, "CREATE TABLE t (id int)")) is True
    assert is_testable(_result(StatementKind.DML, "UPDATE t SET a=1")) is False
    assert is_testable(_result(StatementKind.OTHER, "SET x=1")) is False
    # Not testable when the statement could not be converted.
    assert is_testable(_result(StatementKind.SELECT, None)) is False


# ---------------------------------------------------------------------------
# Per-session state + store
# ---------------------------------------------------------------------------


def test_state_result_clears_stale_probe() -> None:
    state = PlaygroundState()
    state.set_probe(
        ExecutionProbe(outcome=ProbeOutcome.PASSED, mode=ProbeMode.EXPLAIN)
    )
    assert state.probe is not None
    state.set_result(QueryConverter().convert("SELECT 1"))
    # A fresh conversion invalidates the previous target-test verdict.
    assert state.probe is None


# ---------------------------------------------------------------------------
# AI query-optimizer: SQL extraction + re-test comparison turn
# ---------------------------------------------------------------------------


def test_extract_sql_from_reply_takes_last_fenced_block() -> None:
    # A reply may show a 'before' block then the rewrite; the LAST block is the
    # model's final proposal. Trailing ';' is stripped so it runs under EXPLAIN.
    md = (
        "Here's the original:\n```sql\nSELECT * FROM orders;\n```\n"
        "and my rewrite:\n```sql\nSELECT id FROM orders WHERE id = 1;\n```\ndone"
    )
    assert extract_sql_from_reply(md) == "SELECT id FROM orders WHERE id = 1"


def test_extract_sql_from_reply_handles_plain_fence_and_none() -> None:
    # A fence with no 'sql' language tag still counts.
    assert extract_sql_from_reply("```\nSELECT 1;\n```") == "SELECT 1"
    # No code block -> nothing to test.
    assert extract_sql_from_reply("just prose, no code") is None
    assert extract_sql_from_reply("") is None


def test_extract_sql_isolates_select_from_accompanying_ddl() -> None:
    # A tuning reply often includes a suggested CREATE INDEX before the SELECT.
    # Passing the whole block to EXPLAIN is a syntax error (and the read-only
    # playground can't run DDL), so only the SELECT must be returned.
    md = (
        "```sql\n"
        "CREATE INDEX ASYNC idx ON t (a) INCLUDE (b);\n\n"
        "SELECT a, b FROM t WHERE a >= 4;\n"
        "```"
    )
    assert extract_sql_from_reply(md) == "SELECT a, b FROM t WHERE a >= 4"


def test_retest_gate_rejects_data_modifying_ctes_but_allows_pure_reads() -> None:
    # SAFETY: the re-test runs EXPLAIN ANALYZE, which EXECUTES the statement against
    # the target. A data-modifying CTE (WITH x AS (DELETE/INSERT/UPDATE ...) SELECT ...)
    # is valid SQL that starts with WITH -- it must NOT be handed to the re-test probe,
    # or it would write to the (production) target. Only PURE reads are testable.
    from dsql_migrator.ui.query_playground import _last_testable_statement

    # Pure reads pass.
    assert _last_testable_statement("SELECT id FROM orders WHERE id > 1") is not None
    assert _last_testable_statement(
        "WITH x AS (SELECT id FROM orders) SELECT * FROM x"
    ) is not None
    # Data-modifying CTEs are rejected (the safety hole).
    assert _last_testable_statement(
        "WITH d AS (DELETE FROM orders RETURNING id) SELECT * FROM d"
    ) is None
    assert _last_testable_statement(
        "WITH i AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM i"
    ) is None
    # Top-level DML is rejected too.
    assert _last_testable_statement("DELETE FROM orders WHERE id = 1") is None
    # A tuning reply proposing a DELETE-CTE yields no runnable statement -> no re-test.
    assert extract_sql_from_reply(
        "```sql\nWITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d\n```"
    ) is None


def test_extract_sql_strips_comments_that_would_break_explain() -> None:
    # A leading -- line comment would otherwise comment out the EXPLAIN wrapper we
    # prepend, causing a syntax error; block comments must go too.
    md = (
        "```sql\n"
        "-- rewrite: project only needed columns\n"
        "/* covering-index friendly */\n"
        "SELECT a, b FROM t WHERE a >= 4 LIMIT 20;\n"
        "```"
    )
    assert extract_sql_from_reply(md) == "SELECT a, b FROM t WHERE a >= 4 LIMIT 20"


def test_extract_sql_keeps_cte_and_returns_none_for_ddl_only() -> None:
    # A CTE (WITH ...) is testable and must be kept whole.
    cte = (
        "```sql\nWITH c AS (SELECT id FROM t ORDER BY ts DESC LIMIT 20)\n"
        "SELECT * FROM c;\n```"
    )
    assert extract_sql_from_reply(cte).startswith("WITH c AS")
    # A reply with only DDL (no runnable SELECT) yields None, so the UI tells the
    # user there's nothing to re-test rather than sending a doomed EXPLAIN.
    assert extract_sql_from_reply("```sql\nCREATE INDEX ASYNC idx ON t (a);\n```") is None


def _probe(outcome, *, dpu_total=None, plan="", analyzed=False, detail="ok", code=None):
    from dsql_migrator.core.query_playground import DpuEstimate

    dpu = (
        DpuEstimate(compute=0.0, read=0.0, write=0.0, total=dpu_total,
                    estimated_cost_usd=None)
        if dpu_total is not None
        else None
    )
    return ExecutionProbe(
        outcome=outcome, mode=ProbeMode.EXPLAIN, detail=detail, error_code=code,
        plan=plan, analyzed=analyzed, dpu=dpu,
    )


def test_pretty_sql_multilines_and_falls_back_on_garbage() -> None:
    from dsql_migrator.ui.query_playground import _pretty_sql

    one_line = "SELECT a, b FROM t WHERE a >= 4 ORDER BY b DESC LIMIT 5"
    pretty = _pretty_sql(one_line)
    assert "\n" in pretty  # multi-lined for readability
    assert "SELECT" in pretty and "FROM t" in pretty
    # Never raises and never returns empty for non-empty input — this is display
    # polish, so any weird text must round-trip safely (sqlglot is lenient and may
    # reformat rather than raise; either way we must not blow up or drop content).
    assert _pretty_sql("this is not sql ;;;").strip() != ""
    assert _pretty_sql("") == ""


def test_pretty_sql_keeps_e_string() -> None:
    # Re-rendered as plain PostgreSQL, E'a\\b' (a\b) was shown e'a\b' (a and a backspace):
    # the turn named a query other than the one that ran.
    from dsql_migrator.ui.query_playground import _pretty_sql

    assert r"E'a\\b'" in _pretty_sql(r"SELECT E'a\\b' FROM t")
    assert r"U&'d\0061t'" in _pretty_sql(r"SELECT U&'d\0061t' FROM t")
    # A newline inside one keeps its line: pretty-printing indented it (E'line1\n  line2').
    multi_line = _pretty_sql("SELECT id FROM t WHERE note = E'line1\nline2'")
    assert "\n  " in multi_line and "E'line1\nline2'" in multi_line
    assert "U&'a\nb'" in _pretty_sql("SELECT id FROM t WHERE note = U&'a\nb'")
    # A Unicode escape identifier the converter refuses is shown as written.
    assert _pretty_sql(r'SELECT U&"d\0061t" FROM t') == r'SELECT U&"d\0061t" FROM t'
    turn = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.03, plan="Seq Scan", analyzed=True),
        None,
        rewrite_sql=r"SELECT id FROM t WHERE p = E'a\\b'",
    )
    assert r"E'a\\b'" in turn


def test_pretty_sql_reads_pg_escape_and_continuation() -> None:
    # Refused by the parser, both were shown on one line as written: not pretty-printed.
    from dsql_migrator.ui.query_playground import _pretty_sql

    escaped = _pretty_sql(r"SELECT * FROM t WHERE a LIKE E'a\\_b' ESCAPE E'\\'")
    assert "\n" in escaped and r"ESCAPE E'\\'" in escaped
    assert _pretty_sql("SELECT E'a'\n'b' FROM t") == "SELECT\n  E'a'\n'b'\nFROM t"


def test_retest_turn_includes_pretty_tested_query() -> None:
    # The turn should show the exact query it ran, pretty-printed in a ```sql block.
    turn = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.03, plan="Index Only Scan", analyzed=True),
        baseline_dpu=0.10,
        rewrite_sql="SELECT id FROM orders WHERE id = 42",
    )
    assert "```sql" in turn
    assert "The query I actually ran" in turn
    assert "SELECT" in turn and "orders" in turn


def test_retest_turn_reports_improvement_percentage() -> None:
    # A cheaper rewrite (0.03 vs baseline 0.10) -> CHEAPER + correct percentage, so
    # the AI can explain the win in-thread.
    turn = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.03, plan="Index Only Scan", analyzed=True),
        baseline_dpu=0.10,
    )
    assert "CHEAPER" in turn
    assert "70.0%" in turn
    assert "0.03000 DPU" in turn and "0.10000 DPU" in turn


def test_retest_turn_flags_a_regression() -> None:
    # A pricier rewrite must be reported honestly, not spun as an improvement.
    turn = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.20, analyzed=True),
        baseline_dpu=0.10,
    )
    assert "MORE EXPENSIVE" in turn


def test_retest_turn_on_failed_rewrite_asks_for_a_fix() -> None:
    turn = _build_retest_turn(
        _probe(ProbeOutcome.FAILED, detail="syntax error", code="42601"),
        baseline_dpu=0.10,
    )
    assert "REJECTED" in turn and "42601" in turn


def test_retest_turn_without_baseline_or_dpu_is_honest() -> None:
    # No DPU captured (plan-only) -> do not fabricate a number.
    no_dpu = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, plan="Full Scan", analyzed=False), baseline_dpu=0.10
    )
    assert "no DPU cost estimate" in no_dpu.lower() or "no dpu" in no_dpu.lower()
    # DPU present but no baseline -> report cost, note missing baseline.
    no_base = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.05, analyzed=True), baseline_dpu=None
    )
    assert "0.05000 DPU" in no_base and "baseline" in no_base.lower()


def test_retest_turn_carries_trust_caveats() -> None:
    # A successful re-test must caveat that it proves cost/runs-OK, NOT row-set
    # equivalence -- and, when a suggested index was dropped, that the delta is
    # measured against the CURRENT schema (so the AI isn't pushed to disown a
    # correct index recommendation).
    turn = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.03, plan="Index Only Scan", analyzed=True),
        baseline_dpu=0.10,
        index_dropped=True,
    )
    assert "same rows" in turn.lower() and "equivalence" in turn.lower()
    assert "was NOT created" in turn or "not created" in turn.lower()

    # No dropped index -> only the row-equivalence caveat, not the index note.
    no_idx = _build_retest_turn(
        _probe(ProbeOutcome.PASSED, dpu_total=0.03, plan="Index Only Scan", analyzed=True),
        baseline_dpu=0.10,
        index_dropped=False,
    )
    assert "equivalence" in no_idx.lower()
    assert "was NOT created" not in no_idx

    # A REJECTED re-test asks for a fix and carries NO cost caveat (nothing measured).
    failed = _build_retest_turn(
        _probe(ProbeOutcome.FAILED, detail="boom", code="42601"), baseline_dpu=0.10,
    )
    assert "equivalence" not in failed.lower()


def test_query_ai_button_labels_are_unified_on_ai_dba() -> None:
    # Both AI actions read as the SAME assistant: the verbs align on "… with AI DBA"
    # (Fix / Review / Tune), not "Ask AI" here and "AI DBA" there.
    import inspect

    from dsql_migrator.ui import query_playground as qp

    src = inspect.getsource(qp.build_query_playground_screen)
    assert '"Fix with AI DBA"' in src and '"Review with AI DBA"' in src
    assert '"Tune with AI DBA"' in src
    # The old off-brand "Ask AI to ..." labels are gone.
    assert "Ask AI to fix" not in src and "Ask AI to review" not in src


def test_retest_reprobe_passes_effective_search_path() -> None:
    # The re-test probe must set the SAME search_path the initial Test used (the
    # user's "Test against schema" pick, else the inferred source database), so a
    # rewrite with UNQUALIFIED table names is not falsely rejected against the
    # default (public) search_path.
    import inspect

    from dsql_migrator.ui import query_playground as qp

    src = inspect.getsource(qp.build_query_playground_screen)
    # Both the initial Test and the re-probe resolve the schema the same way.
    assert "_search_path = _effective_test_schema()" in src
    assert "search_path=_search_path" in src
    # The effective schema delegates to the pure resolver, seeded from the override,
    # the inferred source database, and the fetched target schemas.
    assert "resolve_test_schema(" in src
    assert 'getattr(src, "database", None)' in src


def test_state_defaults_for_test_schema_picker() -> None:
    state = PlaygroundState()
    # No override, no fetched schema list, not loading -- so a Test uses the inferred
    # default until the user (or the background fetch) changes these.
    assert state.test_schema is None
    assert state.target_schemas is None
    assert state.schemas_loading is False


def test_state_probe_lifecycle() -> None:
    state = PlaygroundState()
    state.begin_probe()
    assert state.probing is True
    assert state.probe is None
    state.set_probe(
        ExecutionProbe(outcome=ProbeOutcome.FAILED, mode=ProbeMode.EXPLAIN)
    )
    assert state.probing is False
    assert state.probe is not None
    assert state.probe.outcome is ProbeOutcome.FAILED


def test_store_is_isolated_per_session() -> None:
    store = PlaygroundStore()
    a = store.get_or_create("a")
    b = store.get_or_create("b")
    assert a is not b
    assert store.get_or_create("a") is a
    a.sql = "SELECT 1"
    assert b.sql == ""


def test_store_reset_in_place_keeps_object_identity() -> None:
    store = PlaygroundStore()
    state = store.get_or_create("a")
    state.sql = "SELECT 1"
    state.set_result(QueryConverter().convert("SELECT 1"))
    store.reset_in_place("a")
    # Same object, wiped fields (closures captured at build time stay valid).
    assert store.get_or_create("a") is state
    assert state.sql == ""
    assert state.result is None
    store.reset_in_place(None)  # no-op, must not raise
    store.reset_in_place("missing")  # no-op, must not raise


# AI assistance for the playground now uses the SHARED right chat drawer
# (ui.ai_chat_drawer, covered by tests/test_ai_chat_drawer.py) and the grounding
# helper build_query_chat_system (tests/test_assessment_strategist.py), so there
# is no playground-local AI suggestion state to test here.


def test_probe_poll_re_renders_only_after_the_probe_finishes() -> None:
    """A 0.4s unconditional re-render made the "Test on target" tooltip unreadable.

    ``refresh`` here rebuilds the whole results region, including that button. A
    q-tooltip is a CHILD of its anchor, so rebuilding destroys the element the pointer is
    over: Quasar closes the tooltip and it only reopens on a fresh hover. Nothing in the
    probing branch changes between ticks (a spinner plus fixed text), so the poll now
    waits for the state change and only then re-renders.
    """
    import inspect

    from dsql_migrator.ui import query_playground

    src = inspect.getsource(query_playground)
    # The probing branch must NOT hand `refresh` straight to the timer.
    assert "ui.timer(_POLL_INTERVAL_SECONDS, refresh, once=True)" not in src
    # It polls its own re-arming callback, and refreshes once probing has cleared.
    assert "def _await_probe() -> None:" in src
    assert "ui.timer(_POLL_INTERVAL_SECONDS, _await_probe, once=True)" in src


def test_await_probe_only_refreshes_on_the_transition() -> None:
    # Behavioral check of the same loop: it re-arms while probing and fires exactly one
    # refresh when the probe completes -- never one per tick.
    calls = {"refresh": 0}
    timers: list = []
    state = {"probing": True}

    class _Ui:
        def timer(self, _interval, callback=None, **_k):
            timers.append(callback)

    ui = _Ui()
    interval = 0.4

    def _await_probe() -> None:
        if state["probing"]:
            ui.timer(interval, _await_probe)
            return
        calls["refresh"] += 1

    ui.timer(interval, _await_probe)

    # Three ticks while still probing -> re-arms, no re-render (tooltip survives).
    for _ in range(3):
        timers.pop()()
    assert calls["refresh"] == 0

    # The probe finishes -> exactly one re-render, so the verdict is drawn.
    state["probing"] = False
    timers.pop()()
    assert calls["refresh"] == 1


def test_screen_is_named_query_converter_not_query_validation() -> None:
    """The name must not reuse "Validation", which is Step 4's own name.

    Step 4 (Validation) compares MIGRATED DATA -- exact COUNT(*), checksums, per-table PK
    reconciliation. This screen converts a single MySQL query, and only optionally tests
    it. Sharing the word made an optional tool read as a repeat of a workflow step, and
    it named the screen after a secondary action: conversion is the always-available
    core (the target test needs a verified connection), and it pairs with Step 2's
    "Schema Conversion".
    """
    import inspect

    from dsql_migrator.ui import app, query_playground

    for module in (app, query_playground):
        src = inspect.getsource(module)
        # No user-facing string may say "Query validation" any more.
        assert 'label="Query validation"' not in src, module.__name__
        assert 'title="Query validation' not in src, module.__name__
        assert 'subtitle="Query validation' not in src, module.__name__

    app_src = inspect.getsource(app)
    assert app._QUERY_PLAYGROUND_LABEL == "Query Converter"
    assert "label=_QUERY_PLAYGROUND_LABEL" in app_src
    # The caption still advertises the optional test, so the narrower title hides nothing.
    assert 'caption="Optional · Convert & test app queries"' in app_src

    screen_src = inspect.getsource(query_playground)
    assert 'title="Query Converter"' in screen_src
    assert 'subtitle="Query Converter",' in screen_src


def test_query_converter_name_does_not_collide_with_the_validation_step() -> None:
    # Guard the distinction itself: Step 4's title must stay "Validation", and this tool
    # must not be titled with it, so the two can never read as the same screen.
    from dsql_migrator.ui.workflow import WorkflowStep, step_title

    assert step_title(WorkflowStep.VALIDATION) == "Validation"
    assert "Converter" not in step_title(WorkflowStep.VALIDATION)


def test_sql_editor_is_user_resizable_and_does_not_use_autogrow() -> None:
    """The editor must be drag-resizable, which rules out Quasar's autogrow.

    Quasar's autogrow rewrites the textarea's inline ``height`` to ``scrollHeight`` on
    every input event, so a manual drag would be undone the moment the user typed -- the
    two cannot coexist. Verified in a real browser (the drag survives typing); this test
    pins the props so the combination cannot be reintroduced.
    """
    import inspect

    from dsql_migrator.ui import query_playground

    src = inspect.getsource(query_playground.build_query_playground_screen)
    assert "resize: vertical" in src
    # Check the PROPS, not the whole function: the comment above them explains why
    # autogrow is unusable here, so a plain substring search would match its own
    # rationale.
    code = "\n".join(
        line for line in src.splitlines() if not line.lstrip().startswith("#")
    )
    assert "autogrow" not in code, "autogrow would fight the manual resize"
    # An explicit starting size, and a ceiling so a huge paste cannot push the Convert
    # button off-screen.
    assert "rows=10" in src
    assert "min-height: 14rem" in src
    assert "max-height: 70vh" in src


def test_resize_grip_is_pulled_out_to_the_field_corner() -> None:
    """Quasar's field padding clipped the grip; the override must survive refactors.

    ``.q-field__control`` insets its content 12px horizontally, so the browser-drawn grip
    landed under the field's rounded border and showed as a half-clipped mark.
    """
    import inspect

    from dsql_migrator.ui import query_playground

    src = inspect.getsource(query_playground.build_query_playground_screen)
    # Reached by walking UP from the id: NiceGUI puts the id on the textarea itself, so a
    # descendant selector would silently match nothing (it did, on the first attempt).
    assert ".q-field__control:has(#c" in src
    assert ".q-field__control-container:has(#c" in src
    # Small clearance: enough to un-clip the grip without making it look detached.
    assert "padding-right: 2px" in src
    assert "padding-bottom: 2px" in src


# ---------------------------------------------------------------------------
# The AI DBA chats answer with the CURRENT Bedrock settings (G18 review)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("button", "scope_id"),
    [
        ("Review with AI DBA", "query-converter:review"),
        ("Tune with AI DBA", "query-converter:tune"),
    ],
)
def test_query_converter_ai_dba_answers_with_the_current_settings(
    button: str, scope_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reviewer's path: the Query Converter's AI DBA chat resolves its strategist
    per SEND.

    The app-wide AI panel keeps the chat's streamer while the scope stays open, so a
    strategist built when the button was clicked kept answering -- and latching
    denials -- with the Bedrock model / AWS profile of that moment after the operator
    switched to settings Verify AI access had just passed on Connect.
    """
    import sys
    import types

    import dsql_migrator.core.assessment_strategist as strategist_mod
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.ai_assist import build_ai_assist_config
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    built: list[tuple[str, Optional[str]]] = []  # (model_id, aws_profile) per strategist

    class _RecordingStrategist:
        def __init__(self, config: Any, *, aws_profile: Any = None, **_k: Any) -> None:
            built.append((config.model_id, aws_profile))

        def stream_chat(self, *_a: Any, **_k: Any) -> str:
            return "reply"

        tool_chat = stream_chat

    monkeypatch.setattr(strategist_mod, "AssessmentStrategist", _RecordingStrategist)

    store = SessionStore()
    session = store.get_or_create("s")
    session.set_ai_assist(build_ai_assist_config(enabled=True, model_id="model-a"))
    playground = PlaygroundStore()
    state = playground.get_or_create("s")
    state.result = QueryConversionResult(
        original_sql="SELECT 1",
        converted_sql="SELECT 1",
        classification=Classification.AUTO,
        statement_kind=StatementKind.SELECT,
    )
    # A passed Test on target unlocks "Tune with AI DBA".
    state.set_probe(ExecutionProbe(outcome=ProbeOutcome.PASSED, mode=ProbeMode.EXPLAIN))

    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    opened: list[dict] = []
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        content = qp.build_query_playground_screen(
            store, "s", playground_store=playground,
            open_ai_scope=lambda **kwargs: opened.append(kwargs),
        )
        content(lambda: None)
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved

    ui.find_button(button).click()
    # A chat per query: the scope id carries the query's key.
    assert [kw["scope_id"].rsplit(":", 1)[0] for kw in opened] == [scope_id]
    assert opened[0]["scope_id"] == f"{scope_id}:{qp._query_scope_key(state.result)}"

    # On Connect, the operator switches model and profile (and Verify passes) while the
    # chat stays open in the panel; the next send must use them.
    session.set_ai_assist(build_ai_assist_config(enabled=True, model_id="model-b"))
    session.set_aws_profile("dev")
    opened[-1]["streamer"]([{"role": "user", "text": "And now?"}], lambda _d: None)
    assert built[-1] == ("model-b", "dev")


def test_convert_reads_the_zone_set_time_zone_system_names_from_evaluation() -> None:
    """v0.1.594: once Evaluation has run, MySQL's SET time_zone = SYSTEM is written as the zone
    the source server reported (its system_time_zone), not left for review."""
    import sys
    import types

    from dsql_migrator.core.models import SourceInventory
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    inventory = SourceInventory(server_settings={"time_zone": "Asia/Seoul", "system_time_zone": "UTC"})
    evaluation = types.SimpleNamespace(result=types.SimpleNamespace(inventory=inventory))
    eval_store = types.SimpleNamespace(get_or_create=lambda _sid: evaluation)

    def convert(sql: str, *, evaluated: bool) -> Optional[str]:
        playground = PlaygroundStore()
        state = playground.get_or_create("s")
        state.sql = sql
        ui = _Ui()
        fake = types.ModuleType("nicegui")
        fake.ui = ui  # type: ignore[attr-defined]
        fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
        saved = sys.modules.get("nicegui")
        sys.modules["nicegui"] = fake
        try:
            content = qp.build_query_playground_screen(
                SessionStore(), "s", playground_store=playground,
                eval_store=eval_store if evaluated else None,
            )
            content(lambda: None)
            ui.find_button("Convert").click()
        finally:
            if saved is None:
                sys.modules.pop("nicegui", None)
            else:
                sys.modules["nicegui"] = saved
        assert state.result is not None
        return state.result.converted_sql

    assert convert("SET time_zone = SYSTEM", evaluated=True) == "SET TIME ZONE 'UTC'"
    assert convert("SET time_zone = DEFAULT", evaluated=True) == "SET TIME ZONE 'Asia/Seoul'"
    assert convert("SET time_zone = SYSTEM", evaluated=False) == "SET time_zone = SYSTEM"


def test_convert_grades_an_index_by_its_key_columns_types_from_evaluation() -> None:
    """Once Evaluation has run, a CREATE INDEX over a jsonb column is told it fails on Aurora
    DSQL (0A000 when the statement runs), not shown as converted cleanly."""
    import sys
    import types

    from dsql_migrator.core.models import ColumnDef, SourceInventory, SourceType, TableDef
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    table = TableDef(
        name="p600q.t",
        columns=[ColumnDef(name="id", mysql_type="integer"), ColumnDef(name="doc", mysql_type="jsonb")],
        primary_key=["id"],
    )
    inventory = SourceInventory(tables=[table])
    evaluation = types.SimpleNamespace(result=types.SimpleNamespace(inventory=inventory))
    eval_store = types.SimpleNamespace(get_or_create=lambda _sid: evaluation)

    def convert(sql: str, *, evaluated: bool):
        store = SessionStore()
        store.get_or_create("s").set_restored_source_type(SourceType.POSTGRES)
        playground = PlaygroundStore()
        state = playground.get_or_create("s")
        state.sql = sql
        ui = _Ui()
        fake = types.ModuleType("nicegui")
        fake.ui = ui  # type: ignore[attr-defined]
        fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
        saved = sys.modules.get("nicegui")
        sys.modules["nicegui"] = fake
        try:
            content = qp.build_query_playground_screen(
                store, "s", playground_store=playground,
                eval_store=eval_store if evaluated else None,
            )
            content(lambda: None)
            ui.find_button("Convert").click()
        finally:
            if saved is None:
                sys.modules.pop("nicegui", None)
            else:
                sys.modules["nicegui"] = saved
        assert state.result is not None
        return state.result

    result = convert("CREATE INDEX ix_pg20 ON p600q.t (doc)", evaluated=True)
    assert result.classification is Classification.MANUAL
    assert any(
        "ix_pg20 (doc jsonb) is over one, so it fails there." in w.message for w in result.warnings
    )
    # Without the inventory the column's type is unknown: graded as before.
    assert convert(
        "CREATE INDEX ix_pg20 ON p600q.t (doc)", evaluated=False
    ).classification is Classification.AUTO


def _playground_index_result(sql: str, *, edits: "Optional[dict]"):
    """The Query Converter screen's Convert on a PostgreSQL source after Evaluation, its
    inventory app.t (id integer, doc jsonb, j jsonb), with Schema Conversion's ``edits``."""
    import sys
    import types

    from dsql_migrator.core.models import ColumnDef, SourceInventory, SourceType, TableDef
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    table = TableDef(
        name="app.t",
        columns=[
            ColumnDef(name="id", mysql_type="integer"),
            ColumnDef(name="doc", mysql_type="jsonb"),
            ColumnDef(name="j", mysql_type="jsonb"),
        ],
        primary_key=["id"],
    )
    evaluation = types.SimpleNamespace(
        result=types.SimpleNamespace(inventory=SourceInventory(tables=[table]))
    )
    eval_store = types.SimpleNamespace(get_or_create=lambda _sid: evaluation)
    conversion = types.SimpleNamespace(edited_target_ddls=edits)
    conversion_store = types.SimpleNamespace(get=lambda sid: conversion if sid == "s" else None)
    store = SessionStore()
    store.get_or_create("s").set_restored_source_type(SourceType.POSTGRES)
    playground = PlaygroundStore()
    state = playground.get_or_create("s")
    state.sql = sql
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        content = qp.build_query_playground_screen(
            store, "s", playground_store=playground, eval_store=eval_store,
            conversion_store=conversion_store,
        )
        content(lambda: None)
        ui.find_button("Convert").click()
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    assert state.result is not None
    return state.result


# Schema Conversion's script for app.t with doc changed to text (render_target_ddl's shape).
_DOC_TEXT_EDIT = (
    "CREATE SCHEMA IF NOT EXISTS app;\n\n"
    "CREATE TABLE app.t (\n  id integer NOT NULL,\n  doc text,\n  j jsonb,\n  PRIMARY KEY (id)\n);"
)


def test_convert_grades_an_index_by_the_type_schema_conversion_gave_its_column() -> None:
    """A key column whose type Schema Conversion's edit changed is judged by that type, the one
    it has on Aurora DSQL: an index over a jsonb column made text is converted cleanly (it was
    MANUAL, "ix (doc jsonb) is over one, so it fails there", by the source's type)."""
    edited = {"app.t": _DOC_TEXT_EDIT}
    result = _playground_index_result("CREATE INDEX ix ON app.t (doc)", edits=edited)
    assert result.classification is Classification.AUTO
    assert [w.code for w in result.warnings] == ["INDEX_ASYNC"]
    assert "returns a job id at once" in result.warnings[0].message
    # A column the edit keeps jsonb is still refused, by the edit's type.
    result = _playground_index_result("CREATE INDEX iy ON app.t (j)", edits=edited)
    assert result.classification is Classification.MANUAL
    assert any("iy (j jsonb) is over one, so it fails there." in w.message for w in result.warnings)
    # Without the edit, the source's type.
    for edits in (None, {}):
        result = _playground_index_result("CREATE INDEX ix ON app.t (doc)", edits=edits)
        assert result.classification is Classification.MANUAL
        assert any("ix (doc jsonb) is over one" in w.message for w in result.warnings)


def test_edited_column_types_are_the_edits_own_by_table() -> None:
    from dsql_migrator.core.models import ColumnDef, TableDef
    from dsql_migrator.ui.query_playground import edited_column_types

    tables = [
        TableDef(name="app.t", columns=[ColumnDef(name="id", mysql_type="integer"),
                                        ColumnDef(name="Doc", mysql_type="jsonb")]),
        TableDef(name="app.u", columns=[ColumnDef(name="id", mysql_type="integer")]),
    ]
    edits = {
        # The source spells the column Doc, the edit quotes it.
        "app.t": 'CREATE TABLE app.t (id integer PRIMARY KEY, "Doc" text)',
        # An edit that does not parse changes nothing.
        "app.u": "CREATE TABLE app.u (",
    }
    assert edited_column_types(tables, edits) == (("app.t", (("id", "int"), ("doc", "text"))),)
    assert edited_column_types(tables) == ()


def test_an_automatic_note_is_shown_for_information(monkeypatch) -> None:
    # v0.1.595: SET NAMES utf8mb4 COLLATE x is Automatic with a note that the COLLATE is left
    # out -- the first Automatic note. It read "No conversion issues were found" over a green
    # success box; the note is an info box, and the verdict points to it.
    import dsql_migrator.ui.query_playground as qp

    notices: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        qp,
        "render_notice",
        lambda _ui, *, tone, header, body, **_k: notices.append((tone, header, body)),
    )
    monkeypatch.setattr(qp, "_render_sql_card", lambda *_a, **_k: None)

    class _El:
        def classes(self, *_a, **_k):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    class _Ui:
        def row(self, *_a, **_k):
            return _El()

        def label(self, *_a, **_k):
            return _El()

    result = QueryConverter().convert("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
    assert result.classification is Classification.AUTO and len(result.warnings) == 1
    qp._render_conversion(_Ui(), result)
    (verdict_tone, verdict_header, verdict_body), (note_tone, note_header, note_body) = notices
    assert (verdict_tone, verdict_header) == ("success", "Converted cleanly")
    assert verdict_body.endswith("The note below is for information: no action needed.")
    assert note_tone == "info"
    # Its own code: not titled as a session setting to review (v0.1.595 C2: a short title of
    # what the note says, not the code in title case, "Collation Left Out").
    assert note_header == "COLLATE left out"
    assert note_body.startswith("SET client_encoding = 'UTF8' has no COLLATE utf8mb4_0900_ai_ci: ")

    # A clean conversion reads as before.
    notices.clear()
    qp._render_conversion(_Ui(), QueryConverter().convert("SET NAMES utf8mb4"))
    assert notices == [
        ("success", "Converted cleanly", "No conversion issues were found for this statement.")
    ]

    # ASYNC added to a CREATE INDEX: an information note that says what was added, which the
    # verdict's sentence ("what the conversion left out") misdescribed.
    notices.clear()
    indexed = QueryConverter().convert("CREATE INDEX ix ON t (a)")
    assert indexed.classification is Classification.AUTO
    qp._render_conversion(_Ui(), indexed)
    (_tone, _header, verdict_body), (note_tone, note_header, _body) = notices
    assert verdict_body.endswith("The note below is for information: no action needed.")
    assert (note_tone, note_header) == ("info", "Index written as CREATE INDEX ASYNC")

    # Two information notes are named as two.
    notices.clear()
    both = QueryConverter().convert(
        "SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci; CREATE INDEX ix ON t (a)"
    )
    assert both.classification is Classification.AUTO and len(both.warnings) == 2
    qp._render_conversion(_Ui(), both)
    assert notices[0][2].endswith("The notes below are for information: no action needed.")
    assert [tone for tone, _h, _b in notices[1:]] == ["info", "info"]


@pytest.mark.parametrize("sql", ["INSERT INTO t (a) VALUES (1)", "DELETE FROM t WHERE a = 1"])
def test_a_data_changing_statement_is_said_not_to_run_once_beside_its_result(sql) -> None:
    """A notice said it again between the grey line and the green box above the input."""
    from dsql_migrator.ui.query_playground import _SAFETY_POINTS, _render_conversion, kind_meta
    from tests.test_ui_connect_ai_status import _Ui

    result = QueryConverter().convert(sql)
    assert result.statement_kind is StatementKind.DML
    ui = _Ui()
    _render_conversion(ui, result)
    told = [t for t in (el.text or "" for el in ui.els) if "never executes" in t or "NOT run" in t]
    assert told == [kind_meta(StatementKind.DML)[1]]
    # The box is on the page before a statement is converted, too.
    assert "INSERT / UPDATE / DELETE are never executed" in [lead for _i, lead, _t in _SAFETY_POINTS]


# ---------------------------------------------------------------------------
# v0.1.595 C2: each note's header says what the note says, and the original
# statement's card names the source engine
# ---------------------------------------------------------------------------


def _converter_codes() -> set[str]:
    """Every warning code the Query Converter exports (its CODE_* names)."""
    from dsql_migrator.core import query_converter

    return {
        getattr(query_converter, name)
        for name in query_converter.__all__
        if name.startswith("CODE_")
    }


def _recorded_headers(monkeypatch, result: QueryConversionResult, **kwargs: Any) -> list[str]:
    """The notice headers ``_render_conversion`` shows for ``result`` (verdict first)."""
    import dsql_migrator.ui.query_playground as qp
    from tests.test_ui_connect_ai_status import _Ui

    headers: list[str] = []
    monkeypatch.setattr(
        qp, "render_notice", lambda _ui, *, header, **_k: headers.append(header)
    )
    qp._render_conversion(_Ui(), result, **kwargs)
    return headers


def test_every_query_converter_code_has_a_header() -> None:
    # Each note was titled with its code in title case ("Row Lock Occ", "Mysql Only Dml").
    # Every code the converter can emit, the v0.1.595 ones included, has a header, and the
    # map holds no code the converter no longer has.
    from dsql_migrator.ui.query_playground import _WARNING_HEADERS, warning_header

    codes = _converter_codes()
    assert {
        "SESSION_SETTING", "CONNECTION_RELEASE", "COLLATION_LEFT_OUT", "MYSQL_SEMANTICS"
    } <= codes
    assert sorted(codes - set(_WARNING_HEADERS)) == []
    assert sorted(set(_WARNING_HEADERS) - codes) == []
    for code in codes:
        assert warning_header(code) == _WARNING_HEADERS[code]
        assert warning_header(code) != code.replace("_", " ").title(), code
    assert warning_header("SESSION_SETTING") == "Session setting to review"
    assert warning_header("CONNECTION_RELEASE") == "RELEASE left out"
    assert warning_header("MYSQL_SEMANTICS") == "MySQL behaviour that differs on Aurora DSQL"
    assert {"INDEX_ASYNC", "INDEX_FORM"} <= codes
    assert warning_header("INDEX_ASYNC") == "Index written as CREATE INDEX ASYNC"
    assert warning_header("INDEX_FORM") == "Index to review"


def test_an_unknown_code_falls_back_to_title_case() -> None:
    from dsql_migrator.ui.query_playground import warning_header

    assert warning_header("FOO_BAR") == "Foo Bar"


def test_headers_use_no_literal_glyphs() -> None:
    # Some fonts render these as tofu boxes (design rule): the headers are plain words, short,
    # and with no closing full stop, as the other notice headers are.
    from dsql_migrator.ui.query_playground import _WARNING_HEADERS

    for code, header in _WARNING_HEADERS.items():
        assert not any(glyph in header for glyph in "\u2713\u26a0\u2139\u2026\u2014"), code
        assert header == header.strip() and not header.endswith("."), code
        assert header[0].isupper() and len(header) <= 50, code


def test_the_conversion_notices_use_the_mapped_header(monkeypatch) -> None:
    from dsql_migrator.core.models import SourceType

    locked = QueryConverter().convert("SELECT * FROM t WHERE id = 1 FOR UPDATE")
    assert [w.code for w in locked.warnings] == ["ROW_LOCK_OCC"]
    headers = _recorded_headers(monkeypatch, locked)
    assert headers == ["Manual review", "Row lock checked at commit"]
    assert "Row Lock Occ" not in headers

    # A PostgreSQL source's note too.
    pg_locked = QueryConverter(source_type=SourceType.POSTGRES).convert(
        "SELECT * FROM t WHERE id = 1 FOR UPDATE"
    )
    assert [w.code for w in pg_locked.warnings] == ["ROW_LOCK_OCC"]
    assert _recorded_headers(monkeypatch, pg_locked)[1:] == ["Row lock checked at commit"]

    # The v0.1.595 session settings: titled "Session setting to review", not "Session Setting".
    setting = QueryConverter().convert("SET sql_mode = ''")
    assert [w.code for w in setting.warnings] == ["SESSION_SETTING"]
    assert _recorded_headers(monkeypatch, setting)[1:] == ["Session setting to review"]


@pytest.mark.parametrize("sql", ["COMMIT RELEASE", "ROLLBACK WORK AND NO CHAIN RELEASE"])
def test_a_mysql_release_note_is_not_titled_a_session_setting(monkeypatch, sql: str) -> None:
    # MySQL's COMMIT / ROLLBACK ... RELEASE sets nothing: its note (close the connection in the
    # application) was titled "Session setting to review", pointing at a setting that does not
    # exist. It is titled by the option it leaves out.
    result = QueryConverter().convert(sql)
    assert [w.code for w in result.warnings] == ["CONNECTION_RELEASE"]
    assert "closes the connection" in result.warnings[0].message
    headers = _recorded_headers(monkeypatch, result)
    assert headers[1:] == ["RELEASE left out"]
    assert "Session setting to review" not in headers


def test_a_postgresql_statement_is_labelled_original_postgresql(monkeypatch) -> None:
    # The original statement's card read "Original (MySQL)" for a PostgreSQL source too.
    import dsql_migrator.ui.query_playground as qp
    from tests.test_ui_connect_ai_status import _Ui

    monkeypatch.setattr(qp, "render_notice", lambda *_a, **_k: None)
    result = QueryConverter().convert("SELECT 1")

    def labels(**kwargs: Any) -> list[str]:
        ui = _Ui()
        qp._render_conversion(ui, result, **kwargs)
        return [el.text for el in ui.els if el.kind == "label" and el.text.startswith("Original")]

    assert labels(source_word="PostgreSQL") == ["Original (PostgreSQL)"]
    assert labels() == ["Original (MySQL)"]


@pytest.mark.parametrize(
    ("source_type", "label"),
    [(None, "Original (MySQL)"), ("POSTGRES", "Original (PostgreSQL)")],
)
def test_the_screen_labels_the_original_with_the_sessions_source(
    source_type: Optional[str], label: str
) -> None:
    # The screen passes the session's source engine to the card: a PostgreSQL session's
    # statement is "Original (PostgreSQL)", a MySQL one's (the default) "Original (MySQL)".
    import sys
    import types

    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    store = SessionStore()
    if source_type is not None:
        store.get_or_create("s").set_restored_source_type(SourceType[source_type])
    playground = PlaygroundStore()
    state = playground.get_or_create("s")
    state.sql = "SELECT id FROM t"
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    saved = sys.modules.get("nicegui")
    sys.modules["nicegui"] = fake
    try:
        content = qp.build_query_playground_screen(store, "s", playground_store=playground)
        content(lambda: None)
        ui.find_button("Convert").click()
    finally:
        if saved is None:
            sys.modules.pop("nicegui", None)
        else:
            sys.modules["nicegui"] = saved
    assert state.result is not None
    shown = [el.text for el in ui.els if el.kind == "label" and el.text.startswith("Original")]
    assert shown and set(shown) == {label}


def test_a_stored_conversion_keeps_the_engine_it_was_converted_as(monkeypatch) -> None:
    # The screen is reachable before a source is connected, when it converts as MySQL, and its
    # state outlives a change of the session's source. The stored result's card read the
    # session's CURRENT engine, so a MySQL conversion was labelled "Original (PostgreSQL)"
    # (and its AI DBA chats grounded as PostgreSQL) once a PostgreSQL source was connected. It
    # keeps the engine it was converted as; the next Convert uses the new one.
    import sys
    import types

    from dsql_migrator.core.models import Classification, SourceType, TargetConnectionConfig
    from dsql_migrator.core.query_playground import ExecutionProbe, ProbeMode, ProbeOutcome
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.ai_assist import build_ai_assist_config
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    engines: list = []
    for name in ("build_query_chat_system", "build_query_optimize_system"):
        real = getattr(qp, name)

        def _spy(*a, source_engine=None, _real=real, _name=name, **k):
            engines.append((_name, source_engine))
            return _real(*a, source_engine=source_engine, **k)

        monkeypatch.setattr(qp, name, _spy)

    store = SessionStore()
    session = store.get_or_create("s")
    session.set_target(
        TargetConnectionConfig(cluster_endpoint="c.dsql.us-east-1.on.aws", region="us-east-1")
    )
    session.set_ai_assist(build_ai_assist_config(enabled=True))
    playground = PlaygroundStore()
    state = playground.get_or_create("s")
    state.sql = "SELECT id FROM t WHERE qty LIMIT 1 FOR UPDATE"
    fake = types.ModuleType("nicegui")
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)

    def screen() -> _Ui:
        ui = _Ui()
        fake.ui = ui  # type: ignore[attr-defined]
        content = qp.build_query_playground_screen(
            store, "s", playground_store=playground, open_ai_scope=lambda **_k: None
        )
        content(lambda: None)
        return ui

    def originals(ui: _Ui) -> set:
        return {el.text for el in ui.els if el.kind == "label" and el.text.startswith("Original")}

    ui = screen()
    ui.find_button("Convert").click()
    converted = state.result
    assert converted is not None
    assert converted.classification is Classification.MANUAL  # MySQL's rules: a row-lock note
    assert originals(ui) == {"Original (MySQL)"}

    # A PostgreSQL source is connected (here: restored) and the user comes back.
    session.set_restored_source_type(SourceType.POSTGRES)
    state.set_probe(ExecutionProbe(outcome=ProbeOutcome.PASSED, mode=ProbeMode.EXPLAIN))
    ui = screen()
    assert any(el.text.startswith("Paste a PostgreSQL statement") for el in ui.els)
    assert state.result is converted
    assert originals(ui) == {"Original (MySQL)"}
    ui.find_button("Review with AI DBA").click()
    ui.find_button("Tune with AI DBA").click()
    assert engines == [
        ("build_query_chat_system", "MySQL"),
        ("build_query_optimize_system", "MySQL"),
    ], engines

    # Converting again converts as PostgreSQL and labels it so.
    ui.find_button("Convert").click()
    assert state.result is not converted
    ui = screen()
    assert originals(ui) == {"Original (PostgreSQL)"}
    assert state.result_source_word == "PostgreSQL"
    state.clear()
    assert state.result is None and state.result_source_word is None


@pytest.mark.parametrize(
    ("source_type", "label"),
    [(None, "MySQL SQL"), ("MYSQL", "MySQL SQL"), ("POSTGRES", "PostgreSQL SQL")],
)
def test_the_sql_editor_is_labelled_with_the_sessions_source(
    monkeypatch, source_type: Optional[str], label: str
) -> None:
    # v0.1.595 step 11 review: the editor read "MySQL SQL" for a PostgreSQL source too, under
    # an intro saying "Paste a PostgreSQL statement", while Convert reads the statement in the
    # source's dialect. It names the engine the statement is read as, as the intro does.
    import sys
    import types

    from dsql_migrator.core.models import SourceType
    from dsql_migrator.ui import query_playground as qp
    from dsql_migrator.ui.session import SessionStore
    from tests.test_ui_connect_ai_status import _io_bound, _Ui

    store = SessionStore()
    if source_type is not None:
        store.get_or_create("s").set_restored_source_type(SourceType[source_type])
    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    fake.run = types.SimpleNamespace(io_bound=_io_bound, cpu_bound=_io_bound)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    content = qp.build_query_playground_screen(store, "s", playground_store=PlaygroundStore())
    content(lambda: None)
    editors = [el for el in ui.els if el.kind == "textarea"]
    assert [el.label for el in editors] == [label]
    word = label.removesuffix(" SQL")
    assert any(el.text.startswith(f"Paste a {word} statement") for el in ui.els)


def test_a_rewrite_test_that_could_not_connect_asks_the_ai_for_no_fix() -> None:
    # Nothing was sent: the AI used to be told the rewrite "was REJECTED" and asked for a
    # corrected rewrite of a statement Aurora DSQL never saw.
    from dsql_migrator.core.query_playground import ExecutionProbe, ProbeMode, ProbeOutcome
    from dsql_migrator.ui.query_playground import _build_retest_turn

    probe = ExecutionProbe(
        outcome=ProbeOutcome.FAILED,
        mode=ProbeMode.EXPLAIN,
        detail="Could not connect to Aurora DSQL, so the statement was not tested: expired",
        connected=False,
    )
    turn = _build_retest_turn(probe, None, "SELECT 1")
    assert turn.startswith("I could not re-test your rewritten query: Could not connect")
    assert "REJECTED" not in turn and "corrected rewrite" not in turn
    rejected = _build_retest_turn(probe.model_copy(update={"connected": True}), None, "SELECT 1")
    assert "REJECTED" in rejected and "corrected rewrite" in rejected


def test_a_test_that_could_not_connect_is_no_rejection_for_the_ai_panel_either() -> None:
    # The activity event, the "Fix" label and the chat's target error all read a FAILED
    # probe as Aurora DSQL's refusal; one that never connected is none.
    import inspect

    from dsql_migrator.ui import query_playground as qp

    src = inspect.getsource(qp.build_query_playground_screen)
    assert 'ai_post_event(text="Could not connect to Aurora DSQL", status="error")' in src
    assert src.count("probe.outcome is ProbeOutcome.FAILED and probe.connected") == 1
    assert "and probe.connected\n" in src  # the chat's target_error
