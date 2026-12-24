# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.601 K18b: the PostgreSQL CDC check judges a column CDC leaves out of its change events
by the target's NULL rule -- the applied target DDL where the Data Migration step has one, and
otherwise what Schema Conversion writes -- so an inner domain's NOT NULL counts exactly where
the target column keeps that domain.

*Every column's type can be carried by CDC* (Step 3) read only the SOURCE's NOT NULL, one level
deep (its own, or its own domain's). So its own advice -- drop the NOT NULL from the target DDL
in Schema Conversion -- never cleared the row, and a column whose type on the target is still a
domain over a NOT NULL domain (``app.u2_in`` over ``app.u1n``, NOT NULL, over tsvector) was said
to land NULL silently while every insert CDC writes for its table is refused (23502). Step 3
now reads each table's applied target DDL: an explicit NOT NULL or key there, the DDL's own
DEFAULT, and a type that is still one of the column's NOT NULL domains (``ColumnDef.
domain_not_null``, the exclusion rule B5's reading, which follows the whole chain).

Without an applied DDL (Evaluation), the target is what Schema Conversion writes: the column's
NOT NULL one level deep (``nullable``; SQLAlchemy folds one level) and its domain type -- which
Aurora DSQL cannot create for any domain this check lists (every base CDC cannot carry is one
``pg_domain_verdict`` calls ``base_unsupported``, pinned below), so the domain note asks for
another type, and the column then takes NULL. An inner domain's NOT NULL therefore does not
count there; review finding K18b-R1 showed the first version of this fix graded every such
column as refused in Evaluation, the opposite of what the target does after that type change.
The same NULL rule decides a column that stays IN the event as a NULL field (a bit(n)[]): the
sink binds that NULL, so a NOT NULL target column refuses it, a DEFAULT or not (K18b-R2-1).

Verified read-only on a local PostgreSQL 16.15 container with the tool's own collector,
converter, probe statement, check and Evaluation rule over 1-, 2- and 3-level chains over
tsvector and text (NOT NULL at the outer, middle or inner level), arrays of them, domains over
arrays of domains, a domain with a DEFAULT and direct NOT NULL columns (the rows and DDL below
are what they returned); and an INSERT ... ON CONFLICT that leaves out a column was refused
(23502) for a chain whose inner domain is NOT NULL, stored NULL for a nullable text column,
the DDL's DEFAULT for ``text NOT NULL DEFAULT ''`` and the domain's DEFAULT for a domain over a
domain with one. The tests use doubles only.
"""

from __future__ import annotations

import asyncio
import re
from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteReport,
    PrerequisiteStatus,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites_postgres import (
    UNCARRYABLE_COLUMN_ARRIVES_NULL,
    UncarryableCdcColumn,
    check_columns_replicable,
    connector_stopping_columns,
    uncarryable_column_texts,
    uncarryable_columns_of,
)
from tests.test_g153_extension_types_cdc import _facts, _probe

_TABLE = "app.t"

# (qname, column, declared_type, is_array, base name, element atttypmod, not_null,
# outside_catalog, element_domain) -- verbatim from the probe's statement on PostgreSQL 16.15.
# u1n is a NOT NULL domain over tsvector, u1 a nullable one; u2_in = u1n, u2_out = u1 NOT
# NULL, u2 = u1, u3_in = u2_in, u3_mid = u2_out, u3 = u2. c1n is a NOT NULL domain over text,
# c2_in = c1n, c3_in = c2_in; arr_in = c1n[], arr_nn = c1n[] NOT NULL, arr2_in = arr_nn;
# uarr_nn = tsvector[] NOT NULL, uarr2_in = uarr_nn.
_ROWS = [
    (_TABLE, "a_direct", "tsvector", False, "tsvector", -1, True, False, False),
    (_TABLE, "b_u1n", "app.u1n", False, "tsvector", -1, True, False, False),
    (_TABLE, "c_u1", "app.u1", False, "tsvector", -1, False, False, False),
    (_TABLE, "d_u2_in", "app.u2_in", False, "tsvector", -1, False, False, False),
    (_TABLE, "e_u2_out", "app.u2_out", False, "tsvector", -1, True, False, False),
    (_TABLE, "f_u3_in", "app.u3_in", False, "tsvector", -1, False, False, False),
    (_TABLE, "g_u2", "app.u2", False, "tsvector", -1, False, False, False),
    (_TABLE, "h_u3_mid", "app.u3_mid", False, "tsvector", -1, False, False, False),
    (_TABLE, "i_u2_in_direct", "app.u2_in", False, "tsvector", -1, True, False, False),
    (_TABLE, "j_u3", "app.u3", False, "tsvector", -1, False, False, False),
    (_TABLE, "m_arr_u2_in", "app.u2_in[]", True, "u1n", -1, False, True, True),
    (_TABLE, "n_arr_c3_in", "app.c3_in[]", True, "c2_in", -1, False, True, True),
    (_TABLE, "o_arr_in", "app.arr_in", True, "text", -1, False, False, True),
    (_TABLE, "p_arr2_in", "app.arr2_in", True, "text", -1, False, False, True),
    (_TABLE, "q_arr_c1n_nn", "app.c1n[]", True, "text", -1, True, False, True),
    (_TABLE, "r_uarr2_in", "app.uarr2_in", True, "tsvector", -1, False, False, False),
]


def _domain(name, type_, base, inner=(), *, nullable=True, not_null=False):
    return ColumnDef(name=name, mysql_type=type_, nullable=nullable, type_kind="domain",
                     base_type=base, inner_domains=tuple(inner), domain_not_null=not_null)


# The same table as the collector read it on PostgreSQL 16.15 (nullable is SQLAlchemy's
# one-level fold; domain_not_null is the whole chain's).
_COLUMNS = [
    ColumnDef(name="id", mysql_type="bigint", nullable=False),
    ColumnDef(name="a_direct", mysql_type="tsvector", nullable=False),
    _domain("b_u1n", "app.u1n", "tsvector", nullable=False, not_null=True),
    _domain("c_u1", "app.u1", "tsvector"),
    _domain("d_u2_in", "app.u2_in", "tsvector", ("app.u1n",), not_null=True),
    _domain("e_u2_out", "app.u2_out", "tsvector", ("app.u1",), nullable=False, not_null=True),
    _domain("f_u3_in", "app.u3_in", "tsvector", ("app.u1n", "app.u2_in"), not_null=True),
    _domain("g_u2", "app.u2", "tsvector", ("app.u1",)),
    _domain("h_u3_mid", "app.u3_mid", "tsvector", ("app.u1", "app.u2_out"), not_null=True),
    _domain("i_u2_in_direct", "app.u2_in", "tsvector", ("app.u1n",), nullable=False,
            not_null=True),
    _domain("j_u3", "app.u3", "tsvector", ("app.u1", "app.u2")),
    _domain("k_c2_in", "app.c2_in", "text", ("app.c1n",), not_null=True),
    _domain("l_c3_in", "app.c3_in", "text", ("app.c1n", "app.c2_in"), not_null=True),
    ColumnDef(name="m_arr_u2_in", mysql_type="app.u2_in[]"),
    ColumnDef(name="n_arr_c3_in", mysql_type="app.c3_in[]"),
    _domain("o_arr_in", "app.arr_in", "app.c1n[]"),
    _domain("p_arr2_in", "app.arr2_in", "app.c1n[]", ("app.arr_nn",), not_null=True),
    ColumnDef(name="q_arr_c1n_nn", mysql_type="app.c1n[]", nullable=False),
    _domain("r_uarr2_in", "app.uarr2_in", "tsvector[]", ("app.uarr_nn",), not_null=True),
]

# The columns whose NOT NULL sits only on an inner or middle domain of their chain.
_CHAIN_NOT_NULL = {"d_u2_in", "f_u3_in", "h_u3_mid", "p_arr2_in", "r_uarr2_in"}
# The columns that are NOT NULL one level deep (their own, or their own domain's).
_DIRECT_NOT_NULL = {"a_direct", "b_u1n", "e_u2_out", "i_u2_in_direct", "q_arr_c1n_nn"}
# A chain with no NOT NULL anywhere, and an array of a NOT NULL domain (only its elements are).
_NULLABLE = {"c_u1", "g_u2", "j_u3", "m_arr_u2_in", "n_arr_c3_in", "o_arr_in"}


def _table() -> TableDef:
    return TableDef(name=_TABLE, columns=[c.model_copy() for c in _COLUMNS], primary_key=["id"])


def _row(applied_ddl: str = "", table: "TableDef | None" = None, rows=None):
    """The Step 3 row over the probe's rows (keyed by their qname, ``app.t``)."""
    _conn, facts = _probe(rows if rows is not None else _ROWS)
    kwargs = {"applied_ddl": applied_ddl} if applied_ddl else {}
    return check_columns_replicable(
        table or _table(), _facts(cdc_uncarryable_columns=facts.cdc_uncarryable_columns),
        **kwargs,
    )


def _named(sentence: str) -> "set[str]":
    return set(re.findall(r"`([a-z0-9_]+)` \(", sentence))


def _sentence_with(detail: str, marker: str) -> "set[str]":
    for sentence in detail.split(". "):
        if marker in sentence:
            return _named(sentence)
    return set()


def _refused(detail: str) -> "set[str]":
    """The columns the row says Aurora DSQL refuses every write for (23502)."""
    return _sentence_with(detail, "NOT NULL with no DEFAULT on the target")


def _nulled(detail: str) -> "set[str]":
    """The columns the row says a row CDC inserts gets NULL in."""
    return _sentence_with(detail, "so a row CDC inserts gets NULL")


def _defaulted(detail: str) -> "set[str]":
    """The columns the row says a row CDC inserts gets the column's DEFAULT in."""
    return _sentence_with(detail, "so a row CDC inserts gets the column's DEFAULT")


def _ddl(**types: str) -> str:
    """The converter's DDL for the table (each column as Schema Conversion wrote it on
    PostgreSQL 16.15: a domain keeps its type, with a NOT NULL only one level deep), with
    ``types`` replacing a column's whole definition."""
    written = {
        "a_direct": "TEXT NOT NULL", "b_u1n": "app.u1n NOT NULL", "c_u1": "app.u1",
        "d_u2_in": "app.u2_in", "e_u2_out": "app.u2_out NOT NULL", "f_u3_in": "app.u3_in",
        "g_u2": "app.u2", "h_u3_mid": "app.u3_mid", "i_u2_in_direct": "app.u2_in NOT NULL",
        "j_u3": "app.u3", "k_c2_in": "app.c2_in", "l_c3_in": "app.c3_in",
        "m_arr_u2_in": "JSONB", "n_arr_c3_in": "JSONB", "o_arr_in": "app.arr_in",
        "p_arr2_in": "app.arr2_in", "q_arr_c1n_nn": "JSONB NOT NULL",
        "r_uarr2_in": "app.uarr2_in",
    }
    written.update(types)
    lines = ['  "id" BIGINT NOT NULL'] + [f'  "{n}" {t}' for n, t in written.items()]
    return 'CREATE TABLE "app"."t" (\n' + ",\n".join(lines) + ',\n  PRIMARY KEY ("id")\n)'


def _retyped(**more: str) -> str:
    """The domain note's route: each domain Aurora DSQL cannot create (every one over a type
    CDC cannot carry) given another type, keeping the NOT NULL the converter wrote."""
    types = {
        "b_u1n": "TEXT NOT NULL", "c_u1": "TEXT", "d_u2_in": "TEXT",
        "e_u2_out": "TEXT NOT NULL", "f_u3_in": "TEXT", "g_u2": "TEXT", "h_u3_mid": "TEXT",
        "i_u2_in_direct": "TEXT NOT NULL", "j_u3": "TEXT", "o_arr_in": "JSONB",
        "p_arr2_in": "JSONB", "r_uarr2_in": "JSONB",
    }
    types.update(more)
    return _ddl(**types)


# -- 1. Without an applied DDL: what Schema Conversion writes ------------------------------


def test_without_an_applied_ddl_an_inner_domains_not_null_lands_null() -> None:
    """K18b-R1. FAILS ON THE FIRST VERSION OF THE FIX, which graded the chain columns as
    refused: Aurora DSQL cannot create a domain over tsvector or over an array, so the
    column's type changes, and the converter wrote no NOT NULL for an inner domain's."""
    row = _row()
    assert row is not None and row.status is PrerequisiteStatus.WARN and row.required is False
    assert _refused(row.detail) == _DIRECT_NOT_NULL
    assert _nulled(row.detail) == _NULLABLE | _CHAIN_NOT_NULL
    assert "That column-level loss is SILENT" in row.detail


def test_evaluation_grades_as_step_3_does_after_the_domain_notes_type_change() -> None:
    """K18b-R1. FAILS ON THE FIRST VERSION OF THE FIX: Evaluation said every write is refused
    for d_u2_in, f_u3_in, h_u3_mid and r_uarr2_in, while Step 3 -- once the type changes, as the
    domain note asks -- says they land NULL silently, which is what the target does."""
    from dsql_migrator.core.assessor_postgres import PgCdcUncarryableColumnRule

    (finding,) = PgCdcUncarryableColumnRule().evaluate(SourceInventory(tables=[_table()]))
    after = _row(_retyped())
    # Evaluation does not see an array of a domain (m_, n_, o_, p_, q_): the inventory records
    # no element kind (a miss, never a false alarm).
    seen = {c.column for c in uncarryable_columns_of(_table())}
    assert _refused(finding.risk) == _refused(after.detail) & seen == {
        "a_direct", "b_u1n", "e_u2_out", "i_u2_in_direct"}
    assert _nulled(finding.risk) == _nulled(after.detail) & seen == {
        "c_u1", "g_u2", "j_u3", "d_u2_in", "f_u3_in", "h_u3_mid", "r_uarr2_in"}
    assert "That column-level loss is SILENT" in finding.risk


def test_the_probe_still_reads_the_source_not_null_one_level() -> None:
    """``nullable`` is the field Debezium marks required or optional: one level, as pgjdbc's
    getColumns reads it. A chain over bit(n)[] whose NOT NULL is only on an inner domain is
    optional there, so it does not stop the connector."""
    _conn, facts = _probe(_ROWS + [
        (_TABLE, "bits", "app.bits2", True, "bit", 3, False, False, False),
    ])
    found = {c.column: c for c in facts.cdc_uncarryable_columns[_TABLE]}
    assert found["d_u2_in"].nullable is True and found["b_u1n"].nullable is False
    assert connector_stopping_columns(list(found.values())) == []


# -- 2. Step 3 judges the target by the applied DDL ----------------------------------------


def test_a_type_kept_as_a_not_null_chain_in_the_applied_ddl_is_refused() -> None:
    # FAILS WITHOUT THE FIX (no applied_ddl parameter; the source was read one level): the
    # converter's DDL as written keeps each domain type, and a target column of a domain over
    # a NOT NULL domain refuses the NULL a left-out column gets (as the exclusion rule B5
    # judges it).
    row = _row(_ddl())
    assert _refused(row.detail) == _DIRECT_NOT_NULL | _CHAIN_NOT_NULL
    assert _nulled(row.detail) == _NULLABLE


def test_a_type_changed_from_a_not_null_domain_lands_null() -> None:
    row = _row(_ddl(d_u2_in="TEXT", f_u3_in="text", r_uarr2_in="JSONB"))
    assert {"d_u2_in", "f_u3_in", "r_uarr2_in"} <= _nulled(row.detail)
    assert not {"d_u2_in", "f_u3_in", "r_uarr2_in"} & _refused(row.detail)
    # ... and with a NOT NULL in the DDL it is refused, as on the source.
    kept = _row(_ddl(d_u2_in="TEXT NOT NULL"))
    assert "d_u2_in" in _refused(kept.detail)


def test_dropping_the_not_null_from_the_target_ddl_clears_the_refusal() -> None:
    # FAILS WITHOUT THE FIX: the row's own route ("drop the NOT NULL from the target DDL")
    # never changed its verdict, because the check read only the source.
    row = _row(_ddl(a_direct="TEXT", b_u1n="text", e_u2_out="TEXT"))
    assert {"a_direct", "b_u1n", "e_u2_out"} <= _nulled(row.detail)
    assert not {"a_direct", "b_u1n", "e_u2_out"} & _refused(row.detail)
    # A NOT NULL dropped from a column whose type is still its NOT NULL domain does not
    # clear it: the domain refuses the NULL (as the exclusion rule B5 judges it).
    still = _row(_ddl(b_u1n="app.u1n", i_u2_in_direct='"app"."u2_in"'))
    assert {"b_u1n", "i_u2_in_direct"} <= _refused(still.detail)


def test_the_applied_ddls_default_decides_as_its_not_null_does() -> None:
    """K18b-R3. FAILS ON THE FIRST VERSION OF THE FIX, which read NOT NULL from the applied
    DDL but DEFAULT from the inventory. Schema Conversion drops a tsvector default and asks
    for it to be re-added with the remodelled type; once it is, an insert CDC writes takes it."""
    row = _row(_retyped(a_direct="TEXT NOT NULL DEFAULT ''"))
    assert "a_direct" in _defaulted(row.detail) and "a_direct" not in _refused(row.detail)
    # The reverse: an interval[] NOT NULL DEFAULT '{}' is written JSONB NOT NULL DEFAULT
    # '[]'::jsonb; an edit that removes that DEFAULT has every write refused.
    table = TableDef(name=_TABLE, primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="iv", mysql_type="interval[]", nullable=False,
                  default="'{}'::interval[]"),
    ])
    rows = [(_TABLE, "iv", "interval[]", True, "interval", -1, True, False, False)]
    as_written = 'CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, ' \
        '"iv" JSONB NOT NULL DEFAULT \'[]\'::jsonb, PRIMARY KEY ("id"))'
    assert _defaulted(_row(as_written, table=table, rows=rows).detail) == {"iv"}
    assert _defaulted(_row(table=table, rows=rows).detail) == {"iv"}
    edited = as_written.replace(" DEFAULT '[]'::jsonb", "")
    assert _refused(_row(edited, table=table, rows=rows).detail) == {"iv"}


def test_a_column_the_applied_ddl_does_not_name_keeps_the_inventorys_rule() -> None:
    ddl = 'CREATE TABLE "app"."t" (\n  "id" BIGINT NOT NULL,\n  PRIMARY KEY ("id")\n)'
    assert _refused(_row(ddl).detail) == _refused(_row().detail)
    assert _refused(_row("not a create table").detail) == _refused(_row().detail)


@pytest.mark.parametrize("ddl", ["", None])
def test_no_applied_ddl_is_the_inventorys_rule(ddl) -> None:
    _conn, facts = _probe(_ROWS)
    row = check_columns_replicable(_table(), _facts(
        cdc_uncarryable_columns=facts.cdc_uncarryable_columns), applied_ddl=ddl or "")
    assert _refused(row.detail) == _refused(_row().detail)


def test_a_table_with_no_uncarryable_column_does_not_read_its_applied_ddl(monkeypatch) -> None:
    """K18b-R2. FAILS ON THE FIRST VERSION OF THE FIX: every selected table's applied DDL was
    tokenized and parsed on every Run checks, though a clean table -- the norm -- returns no
    row and drops the result."""
    from dsql_migrator.core import converter

    calls: list = []
    real_columns, real_key = converter.parse_target_column_texts, converter.parse_target_primary_key

    def _columns(ddl):
        calls.append("columns")
        return real_columns(ddl)

    def _key(ddl, **kwargs):
        calls.append("key")
        return real_key(ddl, **kwargs)

    monkeypatch.setattr(converter, "parse_target_column_texts", _columns)
    monkeypatch.setattr(converter, "parse_target_primary_key", _key)
    clean = TableDef(name="app.clean", primary_key=["id"],
                     columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)])
    ddl = 'CREATE TABLE "app"."clean" ("id" BIGINT NOT NULL, PRIMARY KEY ("id"))'
    assert check_columns_replicable(
        clean, _facts(cdc_uncarryable_columns={}), applied_ddl=ddl) is None
    assert calls == []
    # Nor when every such column is excluded.
    _conn, facts = _probe(_ROWS[:1])
    assert check_columns_replicable(
        _table(), _facts(cdc_uncarryable_columns=facts.cdc_uncarryable_columns),
        excluded=["a_direct"], applied_ddl=_ddl()) is None
    assert calls == []
    # A table that has one still reads it, through these readers.
    assert _row(_ddl(), rows=_ROWS[:1]) is not None
    assert calls == ["columns", "key"]


# -- 3. The route says what clears a domain's NOT NULL -------------------------------------


def test_the_route_for_a_column_refused_only_by_its_domain_says_change_its_type() -> None:
    """K18b-R5. FAILS ON THE FIRST VERSION OF THE FIX, which opened with "drop the NOT NULL
    from the target DDL" for a column with no NOT NULL there (its NOT NULL is its domain's),
    and offered to exclude it, which the exclusion rule B5 refuses while its type is still
    that domain."""
    row = _row(_retyped(a_direct="TEXT", b_u1n="TEXT", e_u2_out="TEXT", q_arr_c1n_nn="JSONB",
                        i_u2_in_direct="TEXT", d_u2_in="app.u2_in"))
    assert _refused(row.detail) == {"d_u2_in"}
    assert (
        "change the type of `d_u2_in` in the target DDL in Schema Conversion before applying, "
        "because its domain is NOT NULL (the column then lands NULL, as on a nullable one), "
    ) in row.remediation
    assert "drop the NOT NULL" not in row.remediation
    assert "`d_u2_in` cannot be excluded while its type is its NOT NULL domain." in (
        row.remediation)
    # The other columns can still be excluded, so that route stays.
    assert "exclude the column in Exclude tables & columns" in row.remediation


def test_the_route_for_both_kinds_names_each() -> None:
    row = _row(_ddl())
    assert (
        "drop the NOT NULL from the target DDL in Schema Conversion before applying, and "
        "change the type of `b_u1n`, `d_u2_in`, `e_u2_out`, `f_u3_in`, `h_u3_mid`, "
        "`i_u2_in_direct`, `p_arr2_in`, `r_uarr2_in` there too, because their domains are "
        "NOT NULL (the column then lands NULL, as on a nullable one), "
    ) in row.remediation
    assert "cannot be excluded while their types are their NOT NULL domains." in (
        row.remediation)
    plain = _row(_retyped(d_u2_in="TEXT NOT NULL"))
    assert _refused(plain.detail) == {"a_direct", "b_u1n", "d_u2_in", "e_u2_out",
                                      "i_u2_in_direct", "q_arr_c1n_nn"}
    assert (
        "drop the NOT NULL from the target DDL in Schema Conversion before applying (the "
        "column then lands NULL, as on a nullable one), "
    ) in plain.remediation
    assert "its domain is NOT NULL" not in plain.remediation
    assert "cannot be excluded while" not in plain.remediation


def test_the_exclude_route_is_not_offered_when_no_column_can_be_excluded() -> None:
    table = TableDef(name=_TABLE, primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        _COLUMNS[4].model_copy(),  # d_u2_in
    ])
    row = _row('CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, "d_u2_in" app.u2_in, '
               'PRIMARY KEY ("id"))', table=table, rows=_ROWS[3:4])
    assert _refused(row.detail) == {"d_u2_in"}
    assert "exclude the column in Exclude tables & columns" not in row.remediation


def test_the_texts_are_unchanged_for_a_column_with_no_domain() -> None:
    detail, remediation = uncarryable_column_texts(
        [UncarryableCdcColumn("t", "tsvector", UNCARRYABLE_COLUMN_ARRIVES_NULL, nullable=False)]
    )
    assert "`t` (tsvector) is dropped from the change event but NOT NULL" in detail
    assert "because its domain" not in remediation
    assert "drop the NOT NULL from the target DDL in Schema Conversion before applying (" in (
        remediation)


# -- 4. The applied DDL reaches the check --------------------------------------------------


def test_the_checker_threads_the_applied_ddl_into_the_pg_column_replicable_row() -> None:
    # FAILS WITHOUT THE FIX (no applied_ddls parameter).
    from dsql_migrator.core.prerequisites import PrerequisiteChecker

    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

    _conn, probed = _probe(_ROWS)
    facts = _pg_facts_healthy(
        replica_identity={_TABLE: "d"},
        unlogged={_TABLE: False},
        cdc_uncarryable_columns=probed.cdc_uncarryable_columns,
    )
    checker = PrerequisiteChecker(
        source_probe=_FakeSource(cdc_facts=facts),
        target_probe=_FakeTarget(existing={_TABLE}),
        msk_probe=_FakeMsk(),
    )
    request = PrerequisiteCheckRequest(
        mode=MigrationMode.CDC, tables=[_TABLE], source_type=SourceType.POSTGRES)

    def refused(**kwargs) -> "set[str]":
        report = checker.check(request, tables=[_table()], **kwargs)
        (row,) = [r for r in report.results
                  if r.check_id is PrerequisiteCheckId.COLUMN_REPLICABLE]
        return _refused(row.detail)

    assert "d_u2_in" not in refused()
    assert "d_u2_in" in refused(applied_ddls={_TABLE: _ddl()})
    assert "d_u2_in" not in refused(applied_ddls={_TABLE: _ddl(d_u2_in="TEXT")})
    assert "d_u2_in" not in refused(applied_ddls={"app.other": _ddl()})


def test_run_checks_passes_each_tables_applied_ddl(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: the Data Migration step's Run checks passed no applied DDL.
    from dsql_migrator.ui import data_migration as dm

    from tests.test_g12_table_set_after_load import _loaded
    from tests.test_g16_full_load_and_cdc_narrowing import _fc_screen
    from tests.test_g25_fl_r6 import NEVER_STARTED, _probe as _stack_probe

    s = _fc_screen(monkeypatch, job=_loaded(), selected=["app.a", "app.b"], pg=True,
                   render=False)
    s.session.set_source_verified(True)
    s.session.set_target_verified(True)
    _stack_probe(monkeypatch, s.state, NEVER_STARTED)
    applied = {"app.a": SimpleNamespace(target_ddl='CREATE TABLE "app"."a" ("id" BIGINT)'),
               "app.b": SimpleNamespace(target_ddl=None)}
    monkeypatch.setattr(s.state, "applied_conversions", lambda: (applied, True))
    captured: dict = {}
    real_panel = dm._render_prerequisites_panel

    def _spy(ui_, state, run_checks, *a, **k):
        captured["run_checks"] = run_checks
        return real_panel(ui_, state, run_checks, *a, **k)

    calls: list = []

    class _Checker:
        def check(self, request, **kwargs):
            calls.append(kwargs)
            return PrerequisiteReport.build(request.mode, [])

    monkeypatch.setattr(dm, "_render_prerequisites_panel", _spy)
    monkeypatch.setattr(dm, "build_prerequisite_checker", lambda **k: _Checker())
    s.content(lambda: None)
    asyncio.run(captured["run_checks"](MigrationMode.CDC))
    (kwargs,) = calls
    assert kwargs["applied_ddls"] == {"app.a": 'CREATE TABLE "app"."a" ("id" BIGINT)'}


# -- 5. The manual -------------------------------------------------------------------------

_MANUAL_LINE = {
    # K18b-R2-4: Evaluation's item reads the NOT NULL Schema Conversion writes (one level),
    # so only the Data Migration step's check, which reads the applied DDL, sees an inner
    # domain's NOT NULL on a domain type the user keeps.
    "en": "If the column is `NOT NULL` on Aurora DSQL with no default, those changes fail "
          "instead; the `CDC_UNCARRYABLE_COLUMN` item says how. That item reads the `NOT "
          "NULL` Schema Conversion writes. The Data Migration step's CDC check (*Every "
          "column's type can be carried by CDC*) reads the target DDL you applied, so it also "
          "sees a `NOT NULL` on a domain under the column's domain when you keep that domain "
          "type.",
    "ko": "컬럼이 Aurora DSQL에서 기본값 없이 `NOT NULL`이면 그런 변경이 대신 실패하며, 어떻게 "
          "되는지는 `CDC_UNCARRYABLE_COLUMN` 항목이 알려 줍니다. 이 항목은 Schema Conversion이 "
          "쓰는 `NOT NULL`을 읽습니다. Data Migration 단계의 CDC 검사(*Every column's type can be "
          "carried by CDC*)는 적용한 타깃 DDL을 읽으므로, 컬럼의 도메인 타입을 유지하면 그 도메인 "
          "아래 도메인의 `NOT NULL`도 봅니다.",
    "ja": "列が Aurora DSQL でデフォルトなしに `NOT NULL` の場合、それらの変更は代わりに失敗します。"
          "その場合のことは `CDC_UNCARRYABLE_COLUMN` 項目が説明します。この項目は Schema Conversion "
          "が書く `NOT NULL` を読みます。Data Migration ステップの CDC チェック (*Every column's "
          "type can be carried by CDC*) は適用したターゲット DDL を読むため、列のドメイン型を残すと、"
          "そのドメインの下のドメインの `NOT NULL` も見ます。",
}
# The round-2 wording, which pointed at Evaluation's item for a NOT NULL it never reports.
_OLD_MANUAL_LINE = {
    "en": "(in the target DDL, or through its domain or a domain under it)",
    "ko": "(타깃 DDL에서, 또는 그 도메인이나 그 아래 도메인을 통해)",
    "ja": "(ターゲット DDL で、またはそのドメインかその下のドメインによって)",
}


@pytest.mark.parametrize("language", ["en", "ko", "ja"])
def test_the_manual_says_a_domains_not_null_counts(language: str) -> None:
    from pathlib import Path

    path = (Path(__file__).resolve().parent.parent / "docs" / "manual" / language
            / "02-evaluation-and-schema-conversion.md")
    text = " ".join(path.read_text(encoding="utf-8").split())
    assert " ".join(_MANUAL_LINE[language].split()) in text, language
    assert " ".join(_OLD_MANUAL_LINE[language].split()) not in text, language


# -- 6. Review round 3 ---------------------------------------------------------------------

# Columns that stay IN the change event, as a NULL field (a bit(n)[]): a domain over a NOT
# NULL domain over bit(3)[] (bits2_in over bits_nn), and a plain bit(3)[]. Both are nullable
# one level deep, so Debezium sends them as optional fields and the connector keeps running.
_BITS_ROWS = [
    (_TABLE, "v_bits2_in", "app.bits2_in", True, "bit", 3, False, False, False),
    (_TABLE, "w_bits", "bit(3)[]", True, "bit", 3, False, False, False),
]


def _bits_table() -> TableDef:
    return TableDef(name=_TABLE, primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        _domain("v_bits2_in", "app.bits2_in", "bit(3)[]", ("app.bits_nn",), not_null=True),
        ColumnDef(name="w_bits", mysql_type="bit(3)[]"),
    ])


def _bits_ddl(v: str = "app.bits2_in", w: str = "JSONB") -> str:
    return ('CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, '
            f'"v_bits2_in" {v}, "w_bits" {w}, PRIMARY KEY ("id"))')


def _bits_row(applied_ddl: str = ""):
    return _row(applied_ddl, table=_bits_table(), rows=_BITS_ROWS)


def _sent_refused(detail: str) -> "set[str]":
    """The columns the row says are sent as NULL into a NOT NULL target column (23502)."""
    return _sentence_with(detail, "sent unconverted, as NULL, but NOT NULL on the target")


def _sent_null(detail: str) -> "set[str]":
    """The columns the row says arrive NULL on every row CDC delivers."""
    return _sentence_with(detail, "NULL on every row CDC delivers")


def test_without_an_applied_ddl_a_column_sent_as_null_lands_null() -> None:
    row = _bits_row()
    assert _sent_null(row.detail) == {"v_bits2_in", "w_bits"}
    assert _sent_refused(row.detail) == set()
    assert "That column-level loss is SILENT" in row.detail


def test_a_column_sent_as_null_into_a_kept_not_null_domain_is_refused() -> None:
    """K18b-R2-1. FAILS AT THE ROUND-2 TIP, which read the target's NULL rule only for a
    column CDC leaves out of the event: a bit(n)[] stays in it as an explicit NULL, which a
    target column whose type is still a domain over a NOT NULL domain refuses (23502)."""
    row = _bits_row(_bits_ddl())
    assert _sent_refused(row.detail) == {"v_bits2_in"}
    assert _sent_null(row.detail) == {"w_bits"}
    assert "SQLSTATE 23502" in row.detail
    assert (
        "change the type of `v_bits2_in` in the target DDL in Schema Conversion before "
        "applying, because its domain is NOT NULL (the column then lands NULL, as on a "
        "nullable one), "
    ) in row.remediation


@pytest.mark.parametrize("v", ["JSONB NOT NULL", "JSONB NOT NULL DEFAULT '[]'::jsonb"])
def test_a_column_sent_as_null_into_a_not_null_column_is_refused_default_or_not(v) -> None:
    """K18b-R2-1. FAILS AT THE ROUND-2 TIP. The sink binds the NULL the event carries, so a
    DEFAULT does not apply: every insert and update is refused (23502) and dead-lettered."""
    row = _bits_row(_bits_ddl(v=v, w="JSONB NOT NULL"))
    assert _sent_refused(row.detail) == {"v_bits2_in", "w_bits"}
    assert _sent_null(row.detail) == set()
    assert "That column-level loss is SILENT" not in row.detail
    assert (
        "drop the NOT NULL from the target DDL in Schema Conversion before applying (the "
        "column then lands NULL, as on a nullable one), "
    ) in row.remediation


def test_a_column_sent_as_null_into_a_nullable_column_lands_null() -> None:
    row = _bits_row(_bits_ddl(v="JSONB"))
    assert _sent_null(row.detail) == {"v_bits2_in", "w_bits"}
    assert _sent_refused(row.detail) == set()


def test_both_refusals_share_one_sentence() -> None:
    table = _bits_table()
    table.columns.append(_COLUMNS[1].model_copy())  # a_direct, tsvector NOT NULL
    row = _row(_bits_ddl().replace(', PRIMARY KEY', ', "a_direct" TEXT NOT NULL, PRIMARY KEY'),
               table=table, rows=_BITS_ROWS + _ROWS[:1])
    assert row.detail.count("SQLSTATE 23502") == 1
    assert (
        "`a_direct` (tsvector) is dropped from the change event but NOT NULL with no DEFAULT "
        "on the target, and `v_bits2_in` (app.bits2_in) is sent unconverted, as NULL, but NOT "
        "NULL on the target, so Aurora DSQL refuses EVERY insert and update CDC writes for "
        "this table (SQLSTATE 23502)"
    ) in row.detail
    assert _sent_null(row.detail) == {"w_bits"}


def test_a_kept_not_null_domain_with_a_default_cannot_be_excluded() -> None:
    """K18b-R2-3. FAILS AT THE ROUND-2 TIP, which named as unexcludable only the columns it
    grades as refused. The exclusion rule B5 refuses any column whose type is still a NOT
    NULL domain, DEFAULT or not: the overlay drops the DEFAULT, and the domain refuses NULL."""
    table = TableDef(name=_TABLE, primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        _COLUMNS[4].model_copy(),  # d_u2_in
    ])
    alone = _row('CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, '
                 '"d_u2_in" app.u2_in DEFAULT \'x\', PRIMARY KEY ("id"))',
                 table=table, rows=_ROWS[3:4])
    assert _defaulted(alone.detail) == {"d_u2_in"}
    assert "exclude the column in Exclude tables & columns" not in alone.remediation
    # Beside a column that can be excluded, the route stays and names the one that cannot.
    table.columns.append(_COLUMNS[3].model_copy())  # c_u1
    both = _row('CREATE TABLE "app"."t" ("id" BIGINT NOT NULL, '
                '"d_u2_in" app.u2_in DEFAULT \'x\', "c_u1" TEXT, PRIMARY KEY ("id"))',
                table=table, rows=_ROWS[2:4])
    assert "exclude the column in Exclude tables & columns" in both.remediation
    assert "`d_u2_in` cannot be excluded while its type is its NOT NULL domain." in (
        both.remediation)
    assert "change the type of" not in both.remediation  # nothing is refused


@pytest.mark.parametrize("ddl", ["converter", "retyped", "defaulted"])
def test_the_unexcludable_columns_named_are_the_ones_b5_blocks(ddl) -> None:
    """K18b-R2-3: the row and the exclusion rule B5 read the applied type the same way."""
    from dsql_migrator.core.column_exclusion import not_null_domain_blocks
    from dsql_migrator.core.converter import parse_target_column_types

    text = {
        "converter": _ddl(),
        "retyped": _retyped(),
        "defaulted": _ddl(d_u2_in="app.u2_in DEFAULT 'x'", f_u3_in="app.u3_in DEFAULT 'y'"),
    }[ddl]
    row = _row(text)
    types = parse_target_column_types(text)
    probed = {r[1] for r in _ROWS}
    blocked = {c.name for c in _COLUMNS
               if c.name in probed and not_null_domain_blocks(c, types.get(c.name, ""))}
    assert "exclude the column in Exclude tables & columns" in row.remediation
    named = " ".join(s for s in row.remediation.split(". ") if "cannot be excluded while" in s)
    assert set(re.findall(r"`([a-z0-9_]+)`", named)) == blocked


def test_no_base_cdc_cannot_carry_is_one_aurora_dsql_can_create_a_domain_over() -> None:
    """K18b-R2-5: why, with no applied DDL, a chain's NOT NULL never counts. Every domain the
    Evaluation rule flags is one Aurora DSQL cannot create, so Schema Conversion's domain note
    asks for another type and the column takes the NOT NULL it writes one level deep. If
    this ever fails, a column of such a domain keeps its type and its chain's NOT NULL with
    it: the no-DDL path must then count ``domain_not_null``."""
    from dsql_migrator.core import prerequisites_postgres as pp
    from dsql_migrator.core.converter_postgres import pg_domain_verdict

    spelled = {"bit": "bit(3)", "varbit": "bit varying(3)", "timetz": "time with time zone"}
    bases = [b for s in pp.CDC_UNCARRYABLE_CANDIDATE_SCALARS for b in (
        ("bit(1)", "bit(70000)") if s == "bit"
        else ("bit varying", "bit varying(5)") if s == "varbit" else (s,))]
    bases += [f"{spelled.get(e, e)}[]" for e in pp.CDC_UNCARRYABLE_CANDIDATE_ARRAY_ELEMENTS]
    bases += sorted(pp._CDC_DROPPED_EXTENSION_TYPES)
    flagged = []
    for base in bases:
        column = _domain("c", "app.d", base, not_null=True)
        if uncarryable_columns_of(TableDef(name=_TABLE, columns=[column])):
            flagged.append(base)
            assert pg_domain_verdict(column) != "creatable", base
    assert len(flagged) > 90  # the whole taxonomy was walked
    # ... so Evaluation never grades a chain's NOT NULL as the target's.
    assert not any(c.domain_not_null for c in uncarryable_columns_of(_table()))
