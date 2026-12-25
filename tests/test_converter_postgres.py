# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL-source DDL reconstruction (``converter_postgres.build_pg_source_ddl``)."""

import pytest
import sqlglot

from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.converter_postgres import (
    build_pg_source_ddl,
    clamp_pg_numeric,
    normalize_pg_base_type,
    pg_domain_reason,
    unconstrained_numeric_note,
    unsupported_dsql_reason,
)
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    SourceType,
    TableDef,
)


def _col(name: str, typ: str, nullable: bool = True) -> ColumnDef:
    return ColumnDef(name=name, mysql_type=typ, nullable=nullable)


def test_renders_exact_pg_types_and_parses_as_postgres() -> None:
    table = TableDef(
        name="public.orders",
        columns=[
            _col("id", "bigint", nullable=False),
            _col("total", "numeric(12,2)"),
            _col("tags", "text[]"),
            _col("created_at", "timestamp with time zone"),
            _col("meta", "jsonb"),
            _col("blob", "bytea"),
            _col("uid", "uuid"),
        ],
        primary_key=["id"],
    )
    ddl = build_pg_source_ddl(table)
    assert '"public"."orders"' in ddl
    # An array is SUBSTITUTED here: this string is the conversion's parse INPUT, not the
    # source-DDL panel, and emitting `text[]` made the resulting CREATE TABLE fail at apply
    # ("datatype text[] not supported"). The panel still shows the exact source type.
    assert '"tags" jsonb' in ddl
    assert '"created_at" timestamp with time zone' in ddl
    assert 'PRIMARY KEY ("id")' in ddl
    # Must parse cleanly as PostgreSQL (the converter reads it with read="postgres").
    assert sqlglot.parse_one(ddl, read="postgres") is not None


def test_composite_pk_and_not_null() -> None:
    table = TableDef(
        name="order_items",
        columns=[
            _col("order_id", "bigint", nullable=False),
            _col("line_no", "integer", nullable=False),
        ],
        primary_key=["order_id", "line_no"],
    )
    ddl = build_pg_source_ddl(table)
    assert 'PRIMARY KEY ("order_id", "line_no")' in ddl
    assert '"order_id" bigint NOT NULL' in ddl
    assert sqlglot.parse_one(ddl, read="postgres") is not None


def test_rejects_table_with_no_columns() -> None:
    with pytest.raises(ValueError):
        build_pg_source_ddl(TableDef(name="t", columns=[], primary_key=[]))


def test_double_quotes_are_escaped_and_reparse() -> None:
    table = TableDef(
        name='we"ird', columns=[_col('c"ol', "integer")], primary_key=[]
    )
    ddl = build_pg_source_ddl(table)
    assert '"we""ird"' in ddl and '"c""ol"' in ddl
    assert sqlglot.parse_one(ddl, read="postgres") is not None


# ---------------------------------------------------------------------------
# DSQL-unsupported PostgreSQL type detection (unsupported_dsql_reason)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "pg_type",
    [
        # Numeric / character / temporal / misc that DSQL supports (verified via
        # dsql_lint: 0 errors). Modifiers and multi-word spellings must be tolerated.
        "integer", "int", "int4", "smallint", "bigint", "int8",
        "numeric", "numeric(12,2)", "decimal(10, 0)", "double precision", "real",
        "text", "character varying(50)", "varchar(255)", "char(10)", "bpchar",
        "boolean", "uuid", "json", "jsonb", "bytea",
        "date", "time without time zone", "time(6) with time zone",
        "timestamp with time zone", "timestamp(6) without time zone", "timestamptz",
        # interval[fields][(p)] is DSQL-supported; format_type spells the fields inline.
        "interval", "interval(6)", "interval day to second", "interval year",
        "interval hour to minute", "interval second(3)", "interval day to second(6)",
        # The network types are native on Aurora DSQL (its supported-data-types page,
        # "Index support: Yes"); until v0.1.592 they were re-typed to text.
        "inet", "cidr", "macaddr", "macaddr8",
    ],
)
def test_supported_pg_types_are_not_flagged(pg_type: str) -> None:
    assert unsupported_dsql_reason(pg_type) is None


@pytest.mark.parametrize(
    "pg_type",
    ["text[]", "integer[]", "numeric(10,2)[]", "character varying(50)[]"],
)
def test_array_types_are_flagged_as_unsupported(pg_type: str) -> None:
    reason = unsupported_dsql_reason(pg_type)
    assert reason is not None and "array" in reason.lower()


@pytest.mark.parametrize(
    "pg_type",
    ["money", "xml", "point", "polygon",
     "tsvector", "bit(8)", "bit varying(8)", "mood", "public.currency", "vector(3)"],
)
def test_nonallowlisted_pg_types_are_flagged(pg_type: str) -> None:
    # Geometric/xml/money/bit/pgvector plus user-defined enum/composite type
    # NAMES (which format_type returns verbatim, e.g. "mood") fall outside DSQL's
    # documented supported set -> flagged so the user remodels rather than hitting a
    # rejected CREATE at apply time.
    reason = unsupported_dsql_reason(pg_type)
    assert reason is not None and pg_type in reason


def test_normalize_strips_modifiers_and_collapses_whitespace() -> None:
    assert normalize_pg_base_type("NUMERIC(12,2)") == "numeric"
    assert normalize_pg_base_type("character varying(50)") == "character varying"
    assert normalize_pg_base_type("timestamp(6) with time zone") == (
        "timestamp with time zone"
    )
    assert normalize_pg_base_type("  BIGINT  ") == "bigint"


def test_unsupported_dsql_reason_handles_empty() -> None:
    assert unsupported_dsql_reason(None) is None
    assert unsupported_dsql_reason("") is None


def test_unsupported_reason_names_the_faithful_remodel_target() -> None:
    # Option (a): the warning names WHAT to remodel each unsupported type to (the faithful
    # DSQL target), not a blanket "unsupported" -- and NOT a blanket bytea. No auto-substitution.
    assert "jsonb" in unsupported_dsql_reason("text[]").lower()  # array -> jsonb/child table
    assert "text" in unsupported_dsql_reason("xml").lower()
    assert "text" in unsupported_dsql_reason("tsquery").lower()
    assert "numeric" in unsupported_dsql_reason("money").lower()  # currency -> numeric
    assert "text" in unsupported_dsql_reason("bit(8)").lower()
    assert "text" in unsupported_dsql_reason("tsvector").lower()
    assert "text" in unsupported_dsql_reason("point").lower()  # geometric -> text/numeric cols
    r_range = unsupported_dsql_reason("int4range").lower()
    assert "text" in r_range and ("bound" in r_range or "[1,5)" in r_range)
    r_vec = unsupported_dsql_reason("vector(3)").lower()
    assert "jsonb" in r_vec or "text" in r_vec
    # A user-defined enum/composite NAME (format_type returns it verbatim) -> generic
    # remodel guidance that still names concrete targets (enum -> text, composite -> cols).
    enum_reason = unsupported_dsql_reason("mood").lower()
    assert "mood" in enum_reason and ("enum" in enum_reason or "remodel" in enum_reason)
    # bytea is NOT used as a general fallback (only mentioned as a secondary option for bit).
    assert "bytea" not in unsupported_dsql_reason("xml").lower()
    assert "bytea" not in unsupported_dsql_reason("money").lower()


def test_convert_table_warns_on_array_column_for_pg_source() -> None:
    # A PostgreSQL-source table with a text[] column must convert (DDL faithful to the
    # source, since v1 does not auto-substitute) AND carry an UNSUPPORTED warning naming
    # the column, so the user remodels the array before applying to DSQL.
    table = TableDef(
        name="widgets",
        columns=[_col("id", "uuid", nullable=False), _col("tags", "text[]")],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    # An array is now SUBSTITUTED to jsonb (which the loader reads with to_jsonb), so it is
    # a MANUAL type change rather than an UNSUPPORTED dead end -- the DDL applies.
    assert '"tags" JSONB' in conv.target_ddl, conv.target_ddl
    array_warnings = [
        w
        for w in conv.warnings
        if w.column_name == "tags"
        and "converted to jsonb" in w.message
        and w.classification is Classification.MANUAL
        and "array" in w.message.lower()
    ]
    assert len(array_warnings) == 1
    # The supported uuid PK column is not flagged.
    assert not any(w.column_name == "id" for w in conv.warnings)


def test_convert_table_carries_a_simple_pg_default() -> None:
    # FIX 6: PG column DEFAULTs ARE now carried to the target (like the MySQL path). A
    # simple literal default parses fine, so it is emitted -- NOT dropped -- and no
    # default-loss warning fires (Property 6: only a genuinely-undroppable default warns).
    table = TableDef(
        name="events",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="status", mysql_type="text", nullable=False, default="'new'"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert "DEFAULT 'new'" in conv.target_ddl
    assert not [
        w for w in conv.warnings
        if w.column_name == "status" and "default" in w.message.lower()
    ]


def test_convert_table_does_not_warn_on_a_serial_identity_default() -> None:
    # A serial/identity default (nextval) is the identity mechanism, handled by the PK
    # strategy + cut-over sequence sync -- skipped exactly like MySQL AUTO_INCREMENT.
    table = TableDef(
        name="seqs",
        columns=[
            ColumnDef(
                name="id", mysql_type="bigint", nullable=False,
                default="nextval('seqs_id_seq'::regclass)",
            ),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any("default" in w.message.lower() for w in conv.warnings)


@pytest.mark.parametrize("interval_type", ["interval(6)", "interval(3)"])
def test_precision_only_interval_emits_parseable_interval(interval_type: str) -> None:
    # FIX 1: a precision-only interval (interval(6)) used to render as the UNPARSABLE
    # "INTERVAL 6" (the (N) modifier becomes a bare integer argument) that DSQL/PostgreSQL
    # reject with a syntax error. Dropping the (N) precision emits a plain INTERVAL: the
    # DDL parses as postgres and carries no "INTERVAL <n>" token.
    from dsql_migrator.core.converter_postgres import _ddl_column_type

    assert _ddl_column_type(interval_type) == "interval"  # (N) stripped
    table = TableDef(
        name="public.durations",
        columns=[_col("id", "bigint", nullable=False), _col("span", interval_type)],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    up = conv.target_ddl.upper()
    assert "INTERVAL" in up
    assert "INTERVAL 6" not in up and "INTERVAL 3" not in up  # the unparsable form is gone
    assert sqlglot.parse_one(conv.target_ddl, read="postgres") is not None  # must parse


def test_pg_source_carries_column_defaults() -> None:
    # FIX 6: PG column DEFAULTs are carried to the target (like the MySQL path) VERBATIM --
    # pg_get_expr text is PostgreSQL already, and the sqlglot re-render that used to
    # "normalize" it broke common defaults (see the date_part / CURRENT_TIME tests below).
    # A serial (nextval) default is NOT emitted (governed by the PK strategy), and the
    # carried columns get no default-loss warning.
    table = TableDef(
        name="public.acct",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="status", mysql_type="character varying(20)",
                      nullable=False, default="'active'::character varying"),
            ColumnDef(name="created_at", mysql_type="timestamp without time zone",
                      nullable=False, default="now()"),
            ColumnDef(name="cnt", mysql_type="integer", nullable=False, default="0"),
            ColumnDef(name="seqcol", mysql_type="integer", nullable=False,
                      default="nextval('acct_seqcol_seq'::regclass)"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    ddl = conv.target_ddl
    up = ddl.upper()
    assert "DEFAULT 'active'::character varying," in ddl  # carried byte for byte
    assert "DEFAULT now()," in ddl
    assert "DEFAULT 0" in up
    assert "NEXTVAL" not in up                         # serial default NOT emitted
    assert sqlglot.parse_one(conv.target_ddl, read="postgres") is not None
    assert not [
        w for w in conv.warnings
        if w.column_name in {"status", "created_at", "cnt"} and "default" in w.message.lower()
    ]


def test_pg_source_unparseable_default_is_dropped_with_a_warning() -> None:
    # FIX 6: a default that does NOT parse as a PostgreSQL expression is dropped (with a
    # MANUAL warning) rather than aborting the whole-table parse; a NOT NULL column
    # escalates (an omitted INSERT is rejected on the target).
    table = TableDef(
        name="public.t",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="c", mysql_type="text", nullable=False, default="((("),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert "could not auto-convert" not in conv.target_ddl.lower()  # table NOT aborted
    assert sqlglot.parse_one(conv.target_ddl, read="postgres") is not None
    warns = [
        w for w in conv.warnings if w.column_name == "c" and "default" in w.message.lower()
    ]
    assert warns and "NOT NULL" in warns[0].message


def test_pg_identity_pk_strategy_applies_when_auto_increment_is_set() -> None:
    # FIX 3: once enrich flags a serial/identity PK (auto_increment_column set), the
    # primary-key strategy governs it -- IDENTITY_WITH_CACHE emits GENERATED ... AS
    # IDENTITY (widened to bigint) and does NOT re-emit the nextval default; KEEP_INTEGER
    # emits the loud "DSQL will NOT auto-generate" RECOMMENDATION and keeps a plain integer.
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    table = TableDef(
        name="public.users",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False,
                      default="nextval('users_id_seq'::regclass)"),
            ColumnDef(name="email", mysql_type="text", nullable=False),
        ],
        primary_key=["id"],
        auto_increment_column="id",  # set by _pg_enrich_columns (see test_source_dialect)
    )
    identity = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table, SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE)
    )
    up = identity.target_ddl.upper()
    assert "GENERATED BY DEFAULT AS IDENTITY" in up and "BIGINT" in up
    assert "NEXTVAL" not in up  # governed by the strategy, not emitted as a DEFAULT

    keep = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table, SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER)
    )
    assert any("will NOT auto-generate" in w.message for w in keep.warnings)
    assert "GENERATED" not in keep.target_ddl.upper()


def test_convert_view_reads_pg_dialect_for_a_pg_source() -> None:
    # A PostgreSQL view must never go through the MySQL dialect -- PG-only syntax
    # (ANY(ARRAY[...]), ILIKE, `::` casts) was mangled into fabricated SQL -- and it is not
    # re-rendered at all now: the text is PostgreSQL already (test_pg_verbatim_text.py).
    from dsql_migrator.core.models import ViewDef

    view = ViewDef(
        name="public.active",
        definition=(
            "CREATE VIEW public.active AS SELECT id FROM users "
            "WHERE status = ANY(ARRAY[1, 2]) AND name ILIKE 'a%'"
        ),
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_view(view)
    assert conv.auto_converted
    assert conv.target_ddl == (
        'CREATE VIEW "public"."active" AS SELECT id FROM users '
        "WHERE status = ANY(ARRAY[1, 2]) AND name ILIKE 'a%'"
    )


def test_clamp_pg_numeric_reduces_over_precision_and_scale() -> None:
    # Aurora DSQL's DOCUMENTED maximum is precision 1000 / scale -1000..1000 (re-verified
    # live: numeric(1000,1000) accepted, numeric(1001,0) rejected). This test read 38/37 --
    # the service's OLD limit -- and so pinned a clamp that silently narrowed a perfectly
    # storable numeric(40,10). Anchored on the constants now, so the next service change
    # cannot leave the assertion asserting a stale quota.
    # clamped (with a warning) -- otherwise the verbatim numeric(40,10) is REJECTED by DSQL
    # at CREATE TABLE with no prior signal. Mirrors the MySQL DECIMAL clamp.
    from dsql_migrator.core.converter_postgres import (
        _DSQL_NUMERIC_MAX_PRECISION as P,
        _DSQL_NUMERIC_MAX_SCALE as S,
    )

    # Well within DSQL: carried VERBATIM, no warning. (This is the case that used to lose
    # digits.)
    assert clamp_pg_numeric("numeric(40,10)") == ("numeric(40,10)", None)
    assert clamp_pg_numeric(f"numeric({P},{S})") == (f"numeric({P},{S})", None)
    # Beyond the documented maximum: clamped, and the warning names what was reduced.
    clamped, note = clamp_pg_numeric(f"numeric({P + 1},10)")
    assert clamped == f"numeric({P},10)" and note and f"precision {P + 1}" in note
    # decimal/dec aliases + precision-only.
    assert clamp_pg_numeric("decimal(50)")[0] == "decimal(50)"  # inside the limit now
    assert clamp_pg_numeric(f"decimal({P + 12})")[0] == f"decimal({P})"
    # In-range, bare, and non-numeric types pass through untouched (no warning).
    for ok in ("numeric(12,2)", f"numeric({P},{S})", "numeric", "uuid", "text"):
        assert clamp_pg_numeric(ok) == (ok, None)


def test_convert_table_clamps_over_precision_pg_numeric_with_warning() -> None:
    from dsql_migrator.core.converter_postgres import (
        _DSQL_NUMERIC_MAX_PRECISION as _P,
    )

    # End-to-end: an over-precision PG numeric converts to a VALID DSQL DDL (clamped to
    # the documented maximum) AND carries a MANUAL warning naming the column, so the
    # fidelity loss is surfaced instead of a silent apply-time CREATE TABLE failure.
    # The bounds come from the constant: this test read 38/37 while the service had already
    # raised the maximum to 1000, so it pinned a clamp that narrowed storable values.
    table = TableDef(
        name="prices",
        columns=[
            _col("id", "bigint", nullable=False),
            # Beyond the DOCUMENTED maximum; numeric(40,10) now converts verbatim.
            _col("huge", f"numeric({_P + 1},10)"),
            _col("wild", f"numeric({_P + 2},{_P + 3})"),
            _col("ok", "numeric(12,2)"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    ddl = conv.target_ddl.lower()  # sqlglot renders numeric as its `decimal` alias
    assert f"decimal({_P}, 10)" in ddl, ddl            # precision clamped to the maximum
    assert f"decimal({_P}, {_P})" in ddl, ddl          # scale never exceeds the precision
    assert f"({_P + 1}" not in ddl and f"({_P + 2}" not in ddl  # originals gone
    assert "decimal(12, 2)" in ddl                                # in-range unchanged
    clamp_warns = {
        w.column_name
        for w in conv.warnings
        if w.classification is Classification.MANUAL and "aurora dsql" in w.message.lower()
    }
    assert {"huge", "wild"} <= clamp_warns
    assert "ok" not in clamp_warns  # the in-range column is not warned


def test_unconstrained_numeric_note_flags_only_bare_numeric() -> None:
    # B2: a bare `numeric`/`decimal`/`dec` (no declared precision) is stored by DSQL at its
    # default numeric(18,6) -- a >6-fractional-digit value is rounded on load. This must be
    # WARNED (not silent). A declared precision/scale, and non-numeric types, return None.
    for bare in ("numeric", "decimal", "dec", "  NUMERIC  "):
        note = unconstrained_numeric_note(bare)
        assert note is not None and "numeric(18,6)" in note and "6 fractional digits" in note
    for not_bare in ("numeric(12,2)", "numeric(38)", "decimal(10,4)", "uuid", "text", ""):
        assert unconstrained_numeric_note(not_bare) is None


def test_convert_table_warns_on_bare_numeric_for_pg_source() -> None:
    # End-to-end B2 regression: a PostgreSQL bare `numeric` converts (near-identity) but
    # MUST carry a MANUAL warning that DSQL caps it at numeric(18,6) -- otherwise the >6dp
    # rounding is silent (Property 6) and Validation, which compares such a column at scale
    # 6, would report a green MATCH over data DSQL truncated. Declared-scale numerics are
    # NOT warned; a bare numeric and an over-precision numeric are mutually exclusive
    # (the clamp path `continue`s), so a bare column never also gets a clamp warning.
    table = TableDef(
        name="ledger",
        columns=[
            _col("id", "bigint", nullable=False),
            _col("amount", "numeric"),        # bare -> warned
            _col("price", "decimal"),         # bare alias -> warned
            _col("rate", "numeric(12,4)"),    # declared -> not warned
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    bare_warns = {
        w.column_name
        for w in conv.warnings
        if w.classification is Classification.MANUAL
        and "declares no precision/scale" in (w.message or "")
    }
    assert bare_warns == {"amount", "price"}
    # The warning must name the DSQL default and be actionable (mention Schema Conversion).
    amount_msg = next(
        w.message for w in conv.warnings
        if w.column_name == "amount" and "declares no precision/scale" in (w.message or "")
    )
    assert "numeric(18,6)" in amount_msg and "Schema Conversion" in amount_msg
    # Each bare column gets exactly ONE such warning (not also a clamp warning).
    assert sum(
        1 for w in conv.warnings
        if w.column_name == "amount" and "declares no precision/scale" in (w.message or "")
    ) == 1


@pytest.mark.parametrize(
    "interval_type",
    ["interval", "interval day to second", "interval year", "interval second(3)",
     "interval day to second(6)"],
)
def test_convert_table_handles_fields_qualified_interval(interval_type: str) -> None:
    # A fields-qualified interval (esp. with precision, e.g. "interval second(3)") must
    # convert cleanly: no spurious UNSUPPORTED warning AND no whole-table parse failure.
    # sqlglot's postgres reader can't parse "interval <fields>(N)", so build_pg_source_ddl
    # drops the (N) precision -- the table must still auto-convert with faithful DDL.
    table = TableDef(
        name="durations",
        columns=[_col("id", "bigint", nullable=False), _col("span", interval_type)],
        primary_key=["id"],
    )
    # build_pg_source_ddl output must parse as PostgreSQL (what convert_table relies on).
    assert sqlglot.parse_one(build_pg_source_ddl(table), read="postgres") is not None
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    # Not surfaced as an unparsable/unsupported table, and no spurious type warning.
    assert conv.table == "durations"
    assert "interval" in conv.target_ddl.lower()
    assert not any(
        w.column_name == "span" and w.classification is Classification.UNSUPPORTED
        for w in conv.warnings
    )


def test_convert_table_no_type_warnings_for_all_supported_pg_columns() -> None:
    table = TableDef(
        name="orders",
        columns=[
            _col("id", "bigint", nullable=False),
            _col("total", "numeric(12,2)"),
            _col("meta", "jsonb"),
            _col("created_at", "timestamp with time zone"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any(
        w.classification is Classification.UNSUPPORTED for w in conv.warnings
    )


def test_timetz_and_interval_pk_do_not_trigger_key_size_warning() -> None:
    # Tier-3 #12 (real bug fixed): a timetz / interval PRIMARY KEY is a small fixed-width
    # DSQL-supported key, but it used to hit the unbounded-varlen fallback (1025 bytes) and
    # falsely trip the ">1024-byte key" warning. Adding TIMETZ/INTERVAL to _KEY_TYPE_BYTES
    # sizes them correctly, so no false alarm -- while a genuinely oversized key still warns.
    conv = SchemaConverter(source_type=SourceType.POSTGRES)
    for typ in ("time with time zone", "timetz", "interval"):
        table = TableDef(name="public.t", columns=[_col("k", typ, nullable=False)], primary_key=["k"])
        assert not any("bytes combined" in w.message for w in conv.convert_table(table).warnings), typ
    big = TableDef(
        name="public.big",
        columns=[_col("k", "character varying(2000)", nullable=False)],
        primary_key=["k"],
    )
    assert any("bytes combined" in w.message for w in conv.convert_table(big).warnings)


def test_pg_source_pk_strategy_is_inert_without_auto_increment() -> None:
    # FIX 3: enrich sets auto_increment_column ONLY for a detected serial/identity PK. A
    # PLAIN integer PK (no nextval default, no attidentity) is NOT an identity column, so
    # auto_increment_column stays unset and the IDENTITY_WITH_CACHE / CONVERT_TO_UUID PK
    # strategies remain no-ops for it (and the monotonic hot-partition RECOMMENDATION never
    # fires). Pins that a non-identity key is left alone; the identity case is covered by
    # test_pg_identity_pk_strategy_* below.
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions
    from dsql_migrator.core.models import ConversionNoteKind

    table = TableDef(name="public.users", columns=[_col("id", "integer", nullable=False)], primary_key=["id"])
    for strat in (PrimaryKeyStrategy.IDENTITY_WITH_CACHE, PrimaryKeyStrategy.CONVERT_TO_UUID):
        r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
            table, SchemaConvertOptions(primary_key_strategy=strat)
        )
        upper = r.target_ddl.upper()
        assert "GENERATED" not in upper and "UUID" not in upper  # strategy inert -> INT PK
        assert not any(w.kind is ConversionNoteKind.RECOMMENDATION for w in r.warnings)


def test_pg_source_emits_index_ddls_and_preserves_fk() -> None:
    # Tier-3 #10: secondary indexes + foreign keys are handled for a PG source (NOT dropped
    # by an is_postgres gate). CREATE [UNIQUE] INDEX ASYNC on the schema-qualified table,
    # FK preserved as metadata AND re-created as a post-load ADD CONSTRAINT, with an
    # advisory FK note.
    from dsql_migrator.core.models import ForeignKeyDef, IndexDef

    table = TableDef(
        name="public.orders",
        columns=[_col("id", "bigint", False), _col("email", "text", False), _col("cust", "bigint", False)],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_email", columns=["email"], unique=True)],
        foreign_keys=[ForeignKeyDef(name="fk_cust", columns=["cust"],
                                    referenced_table="cust", referenced_columns=["id"])],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert any(
        "CREATE UNIQUE INDEX ASYNC" in d and "ix_email" in d and '"public"."orders"' in d
        for d in r.index_ddls
    )
    assert [f.name for f in r.preserved_foreign_keys] == ["fk_cust"]
    assert r.foreign_key_ddls == [
        'ALTER TABLE "public"."orders" ADD CONSTRAINT "fk_cust" '
        'FOREIGN KEY ("cust") REFERENCES "cust" ("id") NOT VALID'
    ]
    assert any("foreign key" in w.message.lower() and "fk_cust" in w.message for w in r.warnings)


def test_pg_source_multi_schema_emits_create_schema() -> None:
    # Tier-3 #11: a schema-qualified PG table emits CREATE SCHEMA IF NOT EXISTS + a
    # schema-qualified CREATE TABLE; an unqualified name emits no schema DDL.
    conv = SchemaConverter(source_type=SourceType.POSTGRES)
    q = conv.convert_table(TableDef(name="sales.orders", columns=[_col("id", "bigint", False)], primary_key=["id"]))
    assert any('CREATE SCHEMA IF NOT EXISTS "sales"' in d for d in q.schema_ddls)
    assert '"sales"."orders"' in q.target_ddl
    u = conv.convert_table(TableDef(name="orders", columns=[_col("id", "bigint", False)], primary_key=["id"]))
    assert not u.schema_ddls


# --- Tier-4 PG converter fixes -----------------------------------------------


def test_pg_source_bytea_index_is_skipped_and_warned() -> None:
    # T4-7: DSQL cannot build a key/index on a bytea column ("datatype bytea is not
    # supported in a key"). On a PG source ColumnDef.mysql_type holds the exact PG type, so
    # a bytea column reads as "bytea"; _maps_to_bytea now recognizes it, so a secondary index
    # over it is SKIPPED (not emitted as a doomed CREATE INDEX ASYNC) and surfaced as a
    # MANUAL/LOSS warning. A sibling non-bytea index is still emitted.
    from dsql_migrator.core.models import ConversionNoteKind, IndexDef

    table = TableDef(
        name="public.docs",
        columns=[_col("id", "bigint", False), _col("payload", "bytea"), _col("name", "text")],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_payload", columns=["payload"], unique=False),
            IndexDef(name="ix_name", columns=["name"], unique=False),
        ],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any("ix_payload" in d for d in r.index_ddls)  # doomed bytea index dropped
    assert any("CREATE INDEX ASYNC" in d and "ix_name" in d for d in r.index_ddls)  # sibling kept
    warn = [w for w in r.warnings if "bytea" in w.message.lower() and "ix_payload" in w.message]
    assert warn, r.warnings
    assert warn[0].classification is Classification.MANUAL
    assert warn[0].kind is ConversionNoteKind.LOSS


def test_pg_source_bytea_primary_key_is_flagged_unsupported() -> None:
    # T4-7: a bytea PRIMARY KEY makes the generated CREATE TABLE REJECTED by DSQL. It was
    # SILENT for a PG source (the warning was is_postgres-gated off); now it is surfaced as
    # UNSUPPORTED rather than emitting a DDL that only fails at apply time.
    table = TableDef(
        name="public.blobs",
        columns=[_col("k", "bytea", nullable=False), _col("v", "text")],
        primary_key=["k"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert any(
        "bytea" in w.message.lower()
        and "primary key" in w.message.lower()
        and w.classification is Classification.UNSUPPORTED
        for w in r.warnings
    ), r.warnings


@pytest.mark.parametrize("bit_type", ["bit varying", "bit varying(10)"])
def test_pg_bit_varying_column_converts_without_aborting_table(bit_type: str) -> None:
    # T4-6: format_type spells varbit as the two-word "bit varying"[(n)], which sqlglot's
    # postgres reader CANNOT parse -> the whole table used to fall back to the generic
    # "could not auto-convert" and every sibling column lost its conversion. The emitted DDL
    # now uses the parseable one-word "varbit" alias, so the table converts, the bit column
    # is still flagged UNSUPPORTED (named by its original "bit varying" type), and the
    # sibling columns are preserved.
    table = TableDef(
        name="public.flags",
        columns=[_col("id", "bigint", False), _col("mask", bit_type), _col("label", "text")],
        primary_key=["id"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert "could not auto-convert" not in r.target_ddl.lower()  # not the whole-table fallback
    assert '"public"."flags"' in r.target_ddl
    # The bit column is SUBSTITUTED to text now (it applies, and the loader reads a bit
    # string as its text), so the note is a MANUAL type change -- still naming the original
    # "bit varying" type, which is the half that mattered here.
    assert any(
        w.column_name == "mask"
        and w.classification is Classification.MANUAL
        and "bit varying" in w.message
        for w in r.warnings
    ), r.warnings


def test_bit_varying_ddl_is_emitted_as_parseable_varbit() -> None:
    # T4-6 (unit): the two-word "bit varying"[(n)] is rewritten to the parseable "varbit"
    # alias; a fixed-width bit(n) already parses and is left untouched.
    from dsql_migrator.core.converter_postgres import _ddl_column_type

    # Bit strings are SUBSTITUTED to text now (DSQL has no bit column type, and the loader
    # reads a bit string as its text -- binding it to bytea stored the ASCII digits). The
    # varbit alias rewrite is what kept the table parseable BEFORE the substitution; it is
    # retained for a type the substitution does not cover.
    assert _ddl_column_type("bit varying") == "text"
    assert _ddl_column_type("bit varying(10)") == "text"
    assert _ddl_column_type("bit(8)") == "text"
    table = TableDef(
        name="t",
        columns=[_col("id", "bigint", False), _col("m", "bit varying(8)")],
        primary_key=["id"],
    )
    sqlglot.parse_one(build_pg_source_ddl(table), read="postgres")  # must not raise


@pytest.mark.parametrize(
    "bare",
    ["numeric", "varchar", "character varying", "char", "character",
     "timestamp", "time", "text", "bytea", "uuid", "boolean"],
)
def test_bare_parameterless_pg_types_emit_verbatim_and_parse(bare: str) -> None:
    # T4-5 regression guard: a parameterless PG type passes through _ddl_column_type
    # unchanged (no spurious numeric clamp) and the emitted CREATE TABLE still parses as
    # postgres (no parse abort). v0.1.594: except a varchar with no length, which is
    # created as text (Aurora DSQL caps a varchar value at 65,535 bytes, a text at 1 MiB).
    from dsql_migrator.core.converter_postgres import _ddl_column_type

    expected = "text" if bare in ("varchar", "character varying") else bare
    assert _ddl_column_type(bare) == expected
    table = TableDef(
        name="t", columns=[_col("id", "bigint", False), _col("c", bare)], primary_key=["id"]
    )
    sqlglot.parse_one(build_pg_source_ddl(table), read="postgres")  # must not raise


def test_pg_stored_generated_column_warns_manual_with_pg_wording() -> None:
    # T4-4: a PostgreSQL STORED generated column has no Aurora DSQL equivalent -> created as
    # an ordinary column; Full Load copies the computed value (target starts correct) but
    # nothing maintains it afterward. Surfaced as a MANUAL/LOSS warning with PG-specific
    # wording (not the MySQL "SHOW CREATE TABLE" variant).
    from dsql_migrator.core.models import ConversionNoteKind

    gen = ColumnDef(name="full_name", mysql_type="text", nullable=True, generated=True)
    table = TableDef(
        name="public.people",
        columns=[_col("id", "bigint", False), _col("first", "text"), gen],
        primary_key=["id"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    warn = [w for w in r.warnings if "generated" in w.message.lower() and "full_name" in w.message]
    assert warn, r.warnings
    assert warn[0].classification is Classification.MANUAL
    assert warn[0].kind is ConversionNoteKind.LOSS
    assert "PostgreSQL generated" in warn[0].message  # PG-worded
    # No expression was captured, so there is nothing to re-emit -- the note must say
    # WHICH reason applies rather than the old blanket "Aurora DSQL has no equivalent"
    # (it does support STORED; see test_a_stored_generated_column_is_preserved...).
    assert "expression was not captured" in warn[0].message, warn[0].message
    assert "has no equivalent" not in warn[0].message, warn[0].message
    assert "SHOW CREATE TABLE" not in warn[0].message  # not the MySQL variant


def test_pg_virtual_generated_column_warns_manual_like_stored() -> None:
    # A PostgreSQL 18 VIRTUAL generated column (attgenerated='v', the default kind there) is
    # marked ColumnDef.generated by enrich exactly like a STORED one, so Schema Conversion
    # surfaces the same MANUAL/LOSS warning -- without the fix it produced ZERO signal since
    # VIRTUAL is PG18's default form of GENERATED ALWAYS AS (expr).
    from dsql_migrator.core.models import ConversionNoteKind

    gen = ColumnDef(name="area", mysql_type="numeric", nullable=True, generated=True)
    table = TableDef(
        name="public.shapes",
        columns=[_col("id", "bigint", False), _col("w", "numeric"), gen],
        primary_key=["id"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    warn = [w for w in r.warnings if "generated" in w.message.lower() and "area" in w.message]
    assert warn, r.warnings
    assert warn[0].classification is Classification.MANUAL
    assert warn[0].kind is ConversionNoteKind.LOSS
    # The kind now DECIDES the outcome (Aurora DSQL supports STORED and rejects VIRTUAL),
    # so the note names the specific reason instead of lumping the two kinds together.
    assert "could NOT be preserved" in warn[0].message, warn[0].message
    assert "logically replicated" in warn[0].message  # CDC caveat surfaced


def test_pg_source_without_generated_columns_emits_no_generated_warning() -> None:
    # T4-4: no false positive -- an ordinary PG table emits no generated-column warning.
    table = TableDef(
        name="public.people",
        columns=[_col("id", "bigint", False), _col("first", "text")],
        primary_key=["id"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any("generated" in w.message.lower() for w in r.warnings)


# --- Tier-4 adversarial-verify follow-ups (unsupported PG column in a key/index) ----


def test_pg_unsupported_type_pk_has_no_contradictory_key_size_note() -> None:
    # A bit-varying PRIMARY KEY is now SUBSTITUTED to text, so it really IS an unbounded
    # text key and the key-size estimator's warning is CORRECT -- the contradiction this
    # test was written for (an "applies fine" note next to an UNSUPPORTED column) is gone
    # because the column is no longer unsupported. What must stay true is that the type
    # change is reported once, as MANUAL.
    table = TableDef(
        name="public.t3",
        columns=[_col("flags", "bit varying(64)", nullable=False), _col("note", "text")],
        primary_key=["flags"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert any(
        w.column_name == "flags"
        and w.classification is Classification.MANUAL
        and "converted to text" in w.message
        for w in r.warnings
    ), r.warnings
    # It is a text key now, so a key-size caution is legitimate; what must NOT happen is
    # the old FALSE alarm shape -- a note claiming the DDL "applies fine" about a column
    # the same conversion called unsupported.
    assert not any(
        w.classification is Classification.UNSUPPORTED for w in r.warnings
    ), r.warnings


@pytest.mark.parametrize("typ", ["bytea[]", "text[]", "bytea"])
def test_pg_index_over_an_unindexable_column_is_not_emitted(typ: str) -> None:
    """An index is skipped when the column's TARGET type cannot be indexed on DSQL.

    Per the DSQL supported-data-types page json/jsonb and bytea have "Index support: No",
    so an array (substituted to jsonb) or a bytea keeps its index skipped rather than
    emitting a doomed post-load CREATE INDEX ASYNC.
    """
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="public.t",
        columns=[_col("id", "bigint", False), _col("c", typ)],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_c", columns=["c"], unique=False)],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any("ix_c" in d for d in r.index_ddls), r.index_ddls
    assert not any("bytes combined" in w.message for w in r.warnings)


@pytest.mark.parametrize("typ", ["bit varying(64)", "int4range", "tsvector", "xml"])
def test_pg_index_over_a_substituted_but_indexable_column_IS_emitted(typ: str) -> None:
    """These used to be dropped silently along with the column's "unsupported" verdict.

    Each is now substituted to an INDEXABLE target (text), so the column migrates and its
    index migrates with it -- previously the operator lost the index with no warning, on a
    column the tool then told them to store as text anyway.
    """
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="public.t",
        columns=[_col("id", "bigint", False), _col("c", typ)],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_c", columns=["c"], unique=False)],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert any("ix_c" in d for d in r.index_ddls), r.index_ddls
    # ... and the type change is still reported, as MANUAL rather than UNSUPPORTED.
    assert any(
        w.column_name == "c" and w.classification is Classification.MANUAL
        for w in r.warnings
    ), r.warnings


def test_the_network_types_keep_their_type_with_keys_indexes_defaults_and_predicates() -> None:
    """Aurora DSQL has inet, cidr, macaddr and macaddr8 natively ("Index support: Yes"; its
    docs key a table on an inet column). They were re-typed to text, graded MANUAL
    ``PG_UNSUPPORTED_TYPE`` at Evaluation, their DEFAULTs dropped and their partial-index
    predicates left out. Now each is emitted as itself with nothing to review: a key over
    one, an index, a DEFAULT and a predicate all carry, and no key-size note counts it as
    unbounded text. An array of one is still jsonb."""
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import IndexDef, SourceInventory

    table = TableDef(
        name="app.hosts",
        columns=[
            _col("ip", "inet", False),
            ColumnDef(name="net", mysql_type="cidr", default="'10.0.0.0/8'::cidr"),
            _col("mac", "macaddr"),
            _col("mac8", "macaddr8"),
            _col("seen", "bigint"),
        ],
        primary_key=["ip"],
        indexes=[
            IndexDef(name="ix_net", columns=["net", "seen"]),
            IndexDef(name="ux_mac", columns=["mac"], unique=True,
                     where="(mac <> '00:00:00:00:00:00'::macaddr)"),
            IndexDef(name="ix_mac8", columns=["mac8"]),
        ],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    ddl = " ".join(conv.target_ddl.split())
    for fragment in ('"ip" INET NOT NULL', "\"net\" cidr DEFAULT '10.0.0.0/8'::cidr",
                     '"mac" macaddr', '"mac8" macaddr8', 'PRIMARY KEY ("ip")'):
        assert fragment in ddl, (fragment, conv.target_ddl)
    assert len(conv.index_ddls) == 3, conv.index_ddls
    assert any(d.endswith("WHERE (mac <> '00:00:00:00:00:00'::macaddr)") for d in conv.index_ddls)
    assert conv.warnings == [], [w.message for w in conv.warnings]
    (item,) = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table])
    ).assessed_items
    assert item.classification is Classification.AUTO, item.concerns
    assert not any(c.rule_id == "PG_UNSUPPORTED_TYPE" for c in item.concerns or [])

    array = TableDef(name="app.t", columns=[_col("id", "bigint", False), _col("ips", "inet[]")],
                     primary_key=["id"])
    assert '"ips" JSONB' in SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        array
    ).target_ddl


@pytest.mark.parametrize("typ", ["inet", "cidr", "macaddr", "macaddr8"])
def test_a_hash_index_over_a_network_type_is_advice_at_evaluation_as_at_conversion(typ: str) -> None:
    """Evaluation sizes a hash index's column from its type name, with no converted CREATE.
    sqlglot parses cidr, macaddr and macaddr8 only as user-defined names, so the build
    raised and a 6-byte MAC address counted as unbounded: Evaluation graded the table
    MANUAL with a LOSS ('DSQL caps at 1024 bytes ... md5') while Schema Conversion, which
    sizes the parsed CREATE, made the same btree a RECOMMENDATION."""
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import ConversionNoteKind, IndexDef, SourceInventory

    table = TableDef(
        name="app.devices",
        columns=[_col("id", "bigint", False), _col("addr", typ)],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_addr_hash", columns=["addr"], method="hash")],
    )
    inventory = SourceInventory(tables=[table])
    (item,) = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(inventory).items
    (concern,) = [c for c in item.concerns if c.rule_id == "PG_INDEX_NOT_PRESERVED"]
    (converted,) = SchemaConverter(source_type=SourceType.POSTGRES).convert(inventory).tables
    (note,) = [w for w in converted.warnings if "btree-only" in w.message]
    assert concern.note_kind is note.kind is ConversionNoteKind.RECOMMENDATION, concern.risk
    assert "caps at" not in concern.risk and "caps at" not in note.message
    assert item.classification is Classification.AUTO, item.concerns


@pytest.mark.parametrize(
    ("lang", "update", "delete"),
    [
        ("en", "an update inserts a second copy of the row", "a delete leaves the row in place"),
        ("ko", "update가 같은 행을 하나 더 만들고", "delete는 행을 지우지 못합니다"),
        ("ja", "更新では同じ行がもう 1 行挿入され", "削除では行が残ったままになります"),
    ],
)
def test_the_manual_says_a_text_inet_key_duplicates_on_a_cdc_update(
    lang: str, update: str, delete: str
) -> None:
    """The sink applies every CDC update as INSERT ... ON CONFLICT (key), and CDC's key
    '1.2.3.4' does not conflict with Full Load's '1.2.3.4/32' on a text key: an update
    inserts a second row, only a delete misses. The type-map row said both "miss" the row,
    so a user expected lost updates and met extra rows in Validation."""
    from pathlib import Path

    page = Path(__file__).resolve().parents[1] / "docs" / "manual" / lang / (
        "02-evaluation-and-schema-conversion.md")
    (row,) = [line for line in page.read_text(encoding="utf-8").splitlines()
              if line.startswith("| `inet`, `cidr`, `macaddr`, `macaddr8` |")]
    heading = {"en": "##### Network addresses with CDC\n", "ko": "##### CDC를 쓸 때의 네트워크 주소\n",
               "ja": "##### CDC でのネットワークアドレス\n"}.get(lang)
    if heading:  # the page keeps this under its own heading, not in the row
        row = page.read_text(encoding="utf-8").split(heading, 1)[1].split("\n#", 1)[0]
        row = " ".join(row.split())
    assert update in row and delete in row, row
    assert "0.1.591" in row, row  # a key an earlier version created as text: recreate it


def test_pg_geometric_key_column_is_not_mislabeled_as_bytea() -> None:
    # PG reuses the names point/polygon (which appear in the MySQL _SPATIAL_TYPES set), but a
    # PG source must NOT get the MySQL "convert to bytea" wording: it is substituted to
    # TEXT (its canonical form), which is indexable -- so unlike the MySQL spatial path the
    # index now survives with the column.
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="public.places",
        columns=[_col("id", "integer", False), _col("loc", "point")],
        primary_key=["id"],
        indexes=[IndexDef(name="ix_loc", columns=["loc"], unique=False)],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert any("ix_loc" in d for d in r.index_ddls), r.index_ddls  # text IS indexable
    assert not any("bytea" in w.message.lower() for w in r.warnings)  # not mislabeled bytea
    assert '"loc" TEXT' in r.target_ddl, r.target_ddl
    assert any(
        w.column_name == "loc" and w.classification is Classification.MANUAL
        for w in r.warnings
    )


# --- Tier-4 PG index metadata + relation surfacing ---------------------------


def test_pg_partial_index_keeps_its_predicate_and_nonbtree_warns() -> None:
    # Aurora DSQL accepts a partial index (CREATE INDEX ASYNC ... WHERE), so the predicate is
    # carried and a partial UNIQUE keeps its semantics. A non-btree method (GIN/GiST/...) has
    # no DSQL equivalent: the index is emitted as a plain btree with a MANUAL/LOSS warning.
    from dsql_migrator.core.models import ConversionNoteKind, IndexDef

    table = TableDef(
        name="public.docs",
        columns=[_col("id", "bigint", False), _col("body", "tsvector"), _col("active", "boolean")],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_active", columns=["active"], unique=True, where="active IS true"),
            IndexDef(name="ix_body", columns=["body"], method="gin"),
        ],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert 'CREATE UNIQUE INDEX ASYNC "ix_active" ON "public"."docs" ("active") WHERE active IS true' in r.index_ddls
    index_warnings = [
        w for w in r.warnings
        if w.classification is Classification.MANUAL
        and w.kind is ConversionNoteKind.LOSS
        and "btree" in w.message.lower()
    ]
    (msg,) = [w.message for w in index_warnings]
    assert "ix_body" in msg and "gin" in msg.lower() and "ix_active" not in msg


def test_pg_plain_btree_index_produces_no_index_metadata_warning() -> None:
    # A plain (non-partial, btree) index must NOT trigger the partial/non-btree warning.
    from dsql_migrator.core.converter import _pg_partial_or_nonbtree_index_warning
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="public.orders",
        columns=[_col("id", "bigint", False), _col("email", "text")],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_email", columns=["email"]),
            IndexDef(name="ix_email2", columns=["email"], method="btree"),  # explicit btree, no predicate
        ],
    )
    assert _pg_partial_or_nonbtree_index_warning(table) is None
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any(
        "partial" in w.message.lower() or "non-btree" in w.message.lower() for w in r.warnings
    )


def test_convert_view_surfaces_matview_unsupported_without_downgrading() -> None:
    # A PostgreSQL materialized view (carried as a ViewDef flagged unsupported_kind) must NOT
    # be transpiled into a plain CREATE VIEW (a silent downgrade); it is surfaced UNSUPPORTED
    # for manual reimplementation.
    from dsql_migrator.core.models import ViewDef

    view = ViewDef(
        name="analytics.daily_totals",
        definition="SELECT count(*) FROM orders",  # a real SELECT, but it is a MATVIEW
        unsupported_kind="materialized view",
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_view(view)
    assert conv.auto_converted is False
    assert "CREATE VIEW" not in conv.target_ddl.upper()
    assert any(
        w.classification is Classification.UNSUPPORTED and "materialized view" in w.message
        for w in conv.warnings
    )


def test_non_pk_serial_default_is_reported_not_silently_dropped() -> None:
    # The PK strategy governs only `table.auto_increment_column`, and PG enrichment sets
    # that field for a PRIMARY KEY only -- so a non-key sequence column used to reach the
    # target with neither identity nor default and no warning at all.
    table = TableDef(
        name="shop.invoices",
        columns=[
            ColumnDef(
                name="id", mysql_type="bigint", nullable=False,
                default="nextval('invoices_id_seq'::regclass)",
            ),
            ColumnDef(
                name="invoice_no", mysql_type="bigint", nullable=False,
                default="nextval('invoices_invoice_no_seq'::regclass)",
            ),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    # Neither sequence default is re-emitted -- DSQL has no sequence to point at.
    assert "nextval" not in conv.target_ddl
    # Filter on the non-key rule's OWN phrase. "sequence"/"serial" also appear in the
    # primary-key strategy's note (which names the mechanism it ports), so a substring
    # filter counted that note too once the PK note started mentioning them.
    seq_notes = [
        w for w in conv.warnings if "takes its value from a sequence" in w.message
    ]
    assert len(seq_notes) == 1, [w.message for w in conv.warnings]
    note = seq_notes[0]
    assert note.column_name == "invoice_no"  # the NON-key column, not the PK
    assert "writes NULL" in note.message
    # The NOT NULL half is appended by the shared default-loss loop.
    assert "REJECTED on Aurora DSQL" in note.message


def test_pk_serial_default_stays_silent_even_without_enrichment() -> None:
    # Keyed on the primary key, not on auto_increment_column: an inventory that was never
    # enriched (so auto_increment_column is None) must not produce a note claiming the key
    # column is "not the primary key".
    table = TableDef(
        name="shop.orders",
        columns=[
            ColumnDef(
                name="id", mysql_type="bigint", nullable=False,
                default="nextval('orders_id_seq'::regclass)",
            ),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not any("sequence" in w.message for w in conv.warnings)


def test_pg_check_constraint_note_prints_the_expression_and_the_alter() -> None:
    # The expression was captured all along (CheckConstraintDef.expression) but nothing
    # displayed it, and the note pointed at Evaluation, which lists names only.
    from dsql_migrator.core.models import CheckConstraintDef

    table = TableDef(
        name="shop.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="price", mysql_type="numeric(12,2)"),
        ],
        primary_key=["id"],
        check_constraints=[
            CheckConstraintDef(name="orders_price_check", expression="price > 0::numeric")
        ],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    note = next(w for w in conv.warnings if "CHECK constraint" in w.message)
    assert "price > 0::numeric" in note.message  # the expression itself
    # Identifiers are QUOTED: this statement is the only in-tool route to re-creating the
    # dropped CHECK, so an unquoted mixed-case or spaced name would make the remedy itself
    # a syntax error.
    assert (
        'ADD CONSTRAINT "orders_price_check" CHECK (price > 0::numeric) NOT VALID'
        in note.message
    )
    assert 'ALTER TABLE "shop"."orders"' in note.message
    assert "MySQL" not in note.message  # a PG source is not told about MySQL
    assert "shown in Evaluation" not in note.message  # the old, untrue pointer
    # The CHECK is still not emitted inline: DSQL rejects a plain ADD, and the load is
    # unordered, so it is offered as a post-load statement instead.
    assert "CHECK" not in conv.target_ddl


def test_mysql_check_constraint_note_keeps_its_engine_word() -> None:
    from dsql_migrator.core.models import CheckConstraintDef

    table = TableDef(
        name="orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="price", mysql_type="decimal(12,2)"),
        ],
        primary_key=["id"],
        check_constraints=[CheckConstraintDef(name="ck_price", expression="`price` > 0")],
    )
    conv = SchemaConverter().convert_table(table)
    note = next(w for w in conv.warnings if "CHECK constraint" in w.message)
    assert "a MySQL CHECK expression" in note.message
    assert "`price` > 0" in note.message


def test_pg_collation_is_captured_and_warned_but_mysql_ci_rule_does_not_run() -> None:
    table = TableDef(
        name="shop.people",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="nick", mysql_type="text", collation="ci"),
            ColumnDef(name="plain", mysql_type="text"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    note = next(w for w in conv.warnings if "collation" in w.message)
    assert "nick (ci)" in note.message
    assert "plain" not in note.message
    # Reported even though the name has no MySQL-style _ci suffix: a PG collname does not
    # encode its sensitivity, so any non-default collation is a behaviour change.
    assert "case-INSENSITIVE MySQL collation" not in note.message
    assert "COLLATE" not in conv.target_ddl


def test_pk_strategy_notes_never_say_auto_increment_for_a_pg_source() -> None:
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    table = TableDef(
        name="shop.orders",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
        primary_key=["id"],
        auto_increment_column="id",
    )
    for strategy in (
        PrimaryKeyStrategy.CONVERT_TO_UUID,
        PrimaryKeyStrategy.IDENTITY_WITH_CACHE,
        PrimaryKeyStrategy.KEEP_INTEGER,
    ):
        conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
            table, SchemaConvertOptions(primary_key_strategy=strategy)
        )
        messages = " ".join(w.message for w in conv.warnings)
        assert "AUTO_INCREMENT" not in messages, strategy
        assert "serial / identity" in messages, strategy
        # A MySQL source keeps the original wording (a committed snapshot pins it).
        mysql_conv = SchemaConverter().convert_table(
            TableDef(
                name="orders",
                columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
                primary_key=["id"],
                auto_increment_column="id",
            ),
            SchemaConvertOptions(primary_key_strategy=strategy),
        )
        assert "AUTO_INCREMENT column 'id'" in " ".join(
            w.message for w in mysql_conv.warnings
        )


def test_pg_source_gets_an_oversized_lob_note_at_schema_conversion() -> None:
    """Oversized-LOB was the ONLY entry in the converter's optional-warning tuple that was
    suppressed for PostgreSQL with no `_pg_*` counterpart -- and it is the one DSQL limit
    whose breach cannot be fixed by reloading. PG text/bytea are unbounded by DEFAULT, so a
    PG source is strictly MORE likely to hit it than MySQL."""
    table = TableDef(
        name="shop.media",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="content", mysql_type="bytea"),
            ColumnDef(name="body", mysql_type="text"),
            ColumnDef(name="code", mysql_type="character varying(50)"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    note = next(w for w in conv.warnings if "have no length limit" in w.message)
    # Each column with its own Aurora DSQL limit (v0.1.594: the limit is per type).
    assert "content (bytea, limit 1 MiB)" in note.message
    assert "body (text, limit 1 MiB)" in note.message
    assert "code" not in note.message  # a bounded varchar cannot exceed the cap
    assert "MySQL" not in note.message
    # Names the in-tool remedy, not only "move it to S3".
    assert "exclude the column" in note.message


def test_mysql_oversized_lob_note_is_unchanged_for_a_mysql_source() -> None:
    table = TableDef(
        name="media",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="content", mysql_type="longblob"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter().convert_table(table)
    note = next(w for w in conv.warnings if "1 MiB per-value" in w.message)
    assert "are MySQL LOB/TEXT or JSON types" in note.message
    assert "exclude the column" in note.message
    # And the PG variant does not also fire for a MySQL source.
    assert sum(1 for w in conv.warnings if "1 MiB per-value" in w.message) == 1
    assert not any("have no length limit" in w.message for w in conv.warnings)


def test_non_pk_generated_as_identity_is_reported_not_only_serial() -> None:
    """R-4: the v0.1.492 fix keyed on a `nextval(` DEFAULT, but a PG10+
    `GENERATED ... AS IDENTITY` column has NO pg_attrdef default at all -- so the RECOMMENDED
    spelling still lost its value generation silently while only the legacy `serial` was
    covered."""
    table = TableDef(
        name="shop.invoices",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False, identity=True),
            ColumnDef(
                name="invoice_no", mysql_type="integer", nullable=False, identity=True
            ),
            ColumnDef(
                name="legacy_no", mysql_type="bigint", nullable=False,
                default="nextval('invoices_legacy_no_seq'::regclass)",
            ),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    notes = [
        w for w in conv.warnings if "takes its value from a sequence" in w.message
    ]
    # BOTH non-key spellings are reported; the identity PRIMARY KEY stays silent (the PK
    # strategy governs it).
    assert sorted(n.column_name for n in notes) == ["invoice_no", "legacy_no"]
    assert "nextval" not in conv.target_ddl


def test_pg_oversized_lob_is_advice_not_per_table_manual_work() -> None:
    """R-5: `text` is PostgreSQL's IDIOMATIC string type, so rating each such table MANUAL
    made a plain schema read "Moderate effort" purely because a column has no length limit,
    with no evidence any value approaches 1 MiB -- the same unusable-signal shape this
    release fixed for extension objects."""
    from dsql_migrator.core.assessor_postgres import PgOversizedLobRule
    from dsql_migrator.core.models import ConversionNoteKind, SourceInventory

    table = TableDef(
        name="shop.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="notes", mysql_type="text"),
        ],
        primary_key=["id"],
    )
    finding = PgOversizedLobRule().evaluate(SourceInventory(tables=[table]))[0]
    assert finding.note_kind is ConversionNoteKind.RECOMMENDATION


def test_an_index_skipped_for_an_unsupported_pg_type_is_named_not_silent() -> None:
    """The skip is deliberate; its SILENCE was the defect.

    The operator reads "remodel tsvector to text", does exactly that, and had no way to learn
    that the index on it went too — so the post-migration workload falls back to scans with
    nothing in the conversion output about it. The adjacent bytea skip in the same function
    IS reported by name.
    """
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import (
        ColumnDef,
        IndexDef,
        SourceType,
        TableDef,
    )

    table = TableDef(
        name="ecommerce.events",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="search", mysql_type="tsvector"),
            ColumnDef(name="tags", mysql_type="text[]"),
            ColumnDef(name="note", mysql_type="text"),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="idx_search", columns=["search"]),
            IndexDef(name="idx_tags", columns=["tags"]),
            IndexDef(name="idx_note", columns=["note"]),
        ],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    # tsvector is substituted to TEXT, which is indexable, so its index now ships too -- it used
    # to be dropped silently. Only the array (-> jsonb, "Index support: No") is skipped.
    assert len(conv.index_ddls) == 2, conv.index_ddls
    assert any("idx_note" in d for d in conv.index_ddls)
    assert any("idx_search" in d for d in conv.index_ddls)
    assert not any("idx_tags" in d for d in conv.index_ddls)

    skipped = [w for w in conv.warnings if "were NOT emitted because" in w.message]
    assert len(skipped) == 1, [w.message for w in conv.warnings]
    message = skipped[0].message
    assert "idx_tags (on tags text[])" in message, message
    assert "idx_search" not in message, message  # it ships now, so it must not be listed
    # Remodelling the column is NOT sufficient -- say so, or the index stays missing.
    assert "not enough on its own" in message, message
    assert "1 secondary index(es)" in message, message


def test_a_table_with_no_unsupported_index_column_gets_no_such_warning() -> None:
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, IndexDef, SourceType, TableDef

    table = TableDef(
        name="ecommerce.ok",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="note", mysql_type="text"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_note", columns=["note"])],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert not [w for w in conv.warnings if "were NOT emitted because" in w.message]


def test_a_postgres_numeric_within_dsqls_documented_maximum_is_never_narrowed() -> None:
    """The clamp used to cut at 38 — a limit the service had already raised to 1000.

    So `numeric(40,10)`, which DSQL stores exactly (verified live: accepted, and a
    500+500-digit value round-tripped EXACT at `numeric(1000,500)`), was silently narrowed
    and lost digits, while the warning asserted a maximum that no longer existed.
    """
    from dsql_migrator.core.converter_postgres import (
        _DSQL_NUMERIC_MAX_PRECISION as P,
        _DSQL_NUMERIC_MAX_SCALE as S,
        clamp_pg_numeric,
    )

    # The documented figures, so a future service change has one place to update.
    assert (P, S) == (1000, 1000), (P, S)
    for spec in ("numeric(40,10)", "numeric(65,30)", f"numeric({P},{S})", "numeric(12,2)"):
        assert clamp_pg_numeric(spec) == (spec, None), spec
    # Only beyond it does the clamp fire, and it says what it reduced.
    clamped, note = clamp_pg_numeric(f"numeric({P + 1},10)")
    assert clamped == f"numeric({P},10)"
    assert note and f"maximum of {P}" in note, note


def test_a_default_cast_to_a_dsql_unsupported_type_is_reported_not_emitted() -> None:
    """A DEFAULT casting to an enum used to be emitted verbatim and fail at apply.

    The column itself is remodelled (`ecommerce.media_type` -> text), but its default kept
    the cast to the now-nonexistent type, so the whole CREATE TABLE was rejected on DSQL
    with "type ecommerce.media_type does not exist" -- a failure the operator had no
    warning about and no way to attribute to the default.
    """
    from dsql_migrator.core.converter_postgres import (
        _pg_default_unsupported_type,
        pg_column_default_sql,
    )
    from dsql_migrator.core.models import ColumnDef

    def default_of(expr: str):
        return pg_column_default_sql(
            ColumnDef(name="media_kind", mysql_type="text", default=expr),
            is_key_column=False,
        )

    for raw in (
        "CAST('image' AS ecommerce.media_type)",
        "'image'::ecommerce.media_type",
    ):
        emitted, note = default_of(raw)
        assert emitted is None, f"{raw} must not be carried into the DDL"
        assert note and "media_type" in note, note
        assert "keep failing even after the column itself is remodelled" in note, note

    # Defaults DSQL accepts are untouched -- including a cast to a supported type.
    for ok in (
        "CURRENT_TIMESTAMP",
        "now()",
        "1",
        "true",
        "'x'::text",
        "CAST(NULL AS VARCHAR)",
        "CAST('a' AS character varying)",
    ):
        assert default_of(ok)[1] is None, ok

    # A nextval default stays attributed to the SEQUENCE. Its `::regclass` is an EXPRESSION
    # cast, not a column type, so the new guard must not claim "DSQL does not support
    # regclass as a column type" and mis-explain the one default that has its own handling.
    seq_note = default_of("nextval('ecommerce.s'::regclass)")[1]
    assert seq_note and "takes its value from a sequence" in seq_note, seq_note
    assert "regclass" not in seq_note, seq_note
    assert _pg_default_unsupported_type("nextval('ecommerce.s'::regclass)") is None


def test_a_default_cast_is_judged_by_its_whole_type_name() -> None:
    """Only the first word was read: 'double precision' looked like an unsupported 'double'
    (a valid default dropped with a false warning) and 'character varying[]' like a
    supported 'character' (an array default kept, which the jsonb column then rejects)."""
    from dsql_migrator.core.converter_postgres import _pg_default_unsupported_type

    for kept in (
        "0::double precision",
        "CAST(1 AS double precision)",
        "'x'::character varying",
        "now()::timestamp(6) with time zone",
        "'12:00'::time without time zone",
    ):
        assert _pg_default_unsupported_type(kept) is None, kept
    for dropped, name in (
        ("'{}'::character varying[]", "character varying[]"),
        ("'{}'::timestamp with time zone[]", "timestamp with time zone[]"),
        ("'{a}'::text[]", "text[]"),
    ):
        assert _pg_default_unsupported_type(dropped) == name, dropped


def test_an_over_long_character_length_is_clamped_instead_of_failing_at_apply() -> None:
    """A PG varchar/char above DSQL's declared-length ceiling broke the whole CREATE TABLE.

    Live-verified on Aurora DSQL: ``VARCHAR(65536)`` -> ``Datatype limit greater than 65535
    bytes not supported for varchar``; ``CHAR(4097)`` -> the same for char. PostgreSQL
    allows ~1 GB, so such a column made the table's CREATE fail at APPLY with nothing
    having warned -- and ``dsql_lint`` returns 0 diagnostics on it, so the linter does not
    catch it either.
    """
    from dsql_migrator.core.converter_postgres import (
        _DSQL_MAX_CHAR_LENGTH,
        _DSQL_MAX_VARCHAR_LENGTH,
        clamp_pg_character,
    )

    # The documented/verified ceilings, pinned so a service change has one place to update.
    assert (_DSQL_MAX_VARCHAR_LENGTH, _DSQL_MAX_CHAR_LENGTH) == (65535, 4096)

    # Within the ceiling (and the boundary itself) passes through UNTOUCHED.
    for ok in (
        "character varying",
        "varchar",
        "character varying(1)",
        f"character varying({_DSQL_MAX_VARCHAR_LENGTH})",
        f"char({_DSQL_MAX_CHAR_LENGTH})",
        "character(1)",
        "text",
        "numeric(12,2)",
    ):
        assert clamp_pg_character(ok) == (ok, None), ok

    # Above it becomes text -- NOT the clamped length, which would reject values the source
    # legitimately holds.
    for over, kind in (
        (f"character varying({_DSQL_MAX_VARCHAR_LENGTH + 1})", "varchar"),
        ("character varying(200000)", "varchar"),
        ("varchar(90000)", "varchar"),
        (f"character({_DSQL_MAX_CHAR_LENGTH + 1})", "char"),
        ("bpchar(9000)", "char"),
    ):
        clamped, note = clamp_pg_character(over)
        assert clamped == "text", over
        assert note and f"declared {kind} length above" in note, note
        assert "CHECK (length(col) <=" in note, note
    # A fixed-length column also loses its blank padding; a varchar has none to lose.
    assert "blank padding" in clamp_pg_character("character(9000)")[1]
    assert "blank padding" not in clamp_pg_character("character varying(90000)")[1]


def test_the_over_long_character_clamp_reaches_the_emitted_ddl_and_a_warning() -> None:
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    table = TableDef(
        name="ecommerce.wide",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="blurb", mysql_type="character varying(200000)"),
            ColumnDef(name="code", mysql_type="character(8192)"),
            ColumnDef(name="ok", mysql_type="character varying(100)"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert '"blurb" TEXT' in conv.target_ddl, conv.target_ddl
    assert '"code" TEXT' in conv.target_ddl, conv.target_ddl
    # The one within the ceiling keeps its declared length.
    assert '"ok" VARCHAR(100)' in conv.target_ddl, conv.target_ddl
    clamped = {w.column_name for w in conv.warnings if "converted to text" in w.message}
    assert clamped == {"blurb", "code"}, clamped

    # Evaluation must say the same thing, so the two steps cannot disagree.
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import SourceInventory

    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table])
    )
    finding = next(i for i in report.items if i.rule_id == "PG_CHARACTER_LENGTH")
    assert "blurb" in finding.risk and "code" in finding.risk
    assert "ok" not in finding.risk.replace("blurb", "").replace("code", "")
    assert "65535" in finding.risk and "4096" in finding.risk


def test_a_stored_generated_column_is_preserved_with_its_expression_verbatim() -> None:
    """The tool said "Aurora DSQL has no equivalent" and dropped the clause. It was FALSE.

    Live-verified on a real Aurora DSQL cluster: ``GENERATED ALWAYS AS (expr) STORED`` is
    accepted, the value is computed on INSERT (3 x 2.50 -> 7.50) and RECOMPUTED on UPDATE
    (4 x 2.50 -> 10.00), ``pg_attribute.attgenerated`` is ``'s'``, and an INSERT that
    supplies a value is rejected. VIRTUAL is a syntax error. So the operator was told to
    rewrite their application for a feature the target has -- irreversibly, because DSQL can
    DROP an expression from a column but never ADD one.

    The expression is injected as RAW TEXT, never re-rendered by sqlglot, which MANGLES real
    ``pg_get_expr`` output. Each shape below was taken from PostgreSQL's own catalog output
    and breaks a different way through sqlglot -- the last one raises ParseError, which would
    abort the WHOLE table and take every other column with it.
    """
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    def table(expression: str, *, kind: str = "STORED", pk: str = "id") -> TableDef:
        return TableDef(
            name="ecommerce.order_items",
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="quantity", mysql_type="integer", nullable=False),
                ColumnDef(name="unit_price", mysql_type="numeric(10,2)", nullable=False),
                ColumnDef(name="tags", mysql_type="jsonb"),
                ColumnDef(name="d", mysql_type="date"),
                ColumnDef(name="name", mysql_type="text"),
                ColumnDef(
                    name="g",
                    mysql_type="numeric(12,2)",
                    generated=True,
                    generated_kind=kind,
                    generated_expression=expression,
                ),
            ],
            primary_key=[pk],
        )

    for expression in (
        "((quantity)::numeric * unit_price)",
        "(tags #>> '{a,b}'::text[])",
        "((tags -> 'a'::text) ->> 'b'::text)",
        "date_part('year'::text, d)",
        "((name IS NOT NULL))::integer",
        "CASE WHEN quantity > 0 THEN upper(name) ELSE NULL::text END",
    ):
        ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
            table(expression)
        ).target_ddl
        assert f"GENERATED ALWAYS AS ({expression}) STORED" in ddl, (expression, ddl)

    # VIRTUAL is NOT preserved (DSQL rejects it outright) ...
    virtual = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table("(quantity * 2)", kind="VIRTUAL")
    )
    assert "GENERATED ALWAYS AS" not in virtual.target_ddl, virtual.target_ddl
    # ... and a generated column that is part of the PRIMARY KEY is not either: the batch
    # INSERT must omit a generated column, while every key column has to be read back to
    # key the idempotent write, so preserving it would make the table unloadable.
    keyed = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table("(quantity * 2)", pk="g")
    )
    assert "GENERATED ALWAYS AS" not in keyed.target_ddl, keyed.target_ddl

    # A MySQL source can never reach this: introspection does not read
    # GENERATION_EXPRESSION, so there is no expression and nothing changes for it.
    from dsql_migrator.core.converter import pg_preserved_generated_columns

    mysql_shaped = TableDef(
        name="shop.t",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="g", mysql_type="int", generated=True),
        ],
        primary_key=["id"],
    )
    assert pg_preserved_generated_columns(mysql_shaped) == []


def test_the_applied_ddls_generated_columns_are_readable_back() -> None:
    """The loader MUST know which columns the target computes, or every batch dies (428C9).

    The parser has to survive the identity CACHE clause the converter also injects raw --
    sqlglot's postgres reader raises on it, which would report "no generated columns" for
    exactly the tables most likely to have one.
    """
    from dsql_migrator.core.converter import (
        SchemaConverter,
        parse_target_generated_columns,
    )
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    table = TableDef(
        name="ecommerce.order_items",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False, identity=True),
            ColumnDef(name="quantity", mysql_type="integer", nullable=False),
            ColumnDef(
                name="line_total",
                mysql_type="numeric(12,2)",
                generated=True,
                generated_kind="STORED",
                generated_expression="((quantity)::numeric * 2)",
            ),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )
    ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).target_ddl
    # The DDL carries BOTH raw-injected clauses.
    assert "GENERATED BY DEFAULT AS IDENTITY (CACHE" in ddl
    assert "GENERATED ALWAYS AS" in ddl
    assert parse_target_generated_columns(ddl) == {"line_total"}

    # An identity column alone is NOT a generated column.
    assert parse_target_generated_columns(
        'CREATE TABLE t (id bigint NOT NULL GENERATED BY DEFAULT AS IDENTITY (CACHE 65536),'
        ' q int, PRIMARY KEY (id))'
    ) == set()
    # A hand-edited DDL sqlglot parses structurally works too.
    assert parse_target_generated_columns(
        "CREATE TABLE t (id int PRIMARY KEY, q int, g int GENERATED ALWAYS AS (q*2) STORED)"
    ) == {"g"}
    # Unparseable DDL means UNKNOWN, which must read as "send the column" (loud 428C9)
    # rather than "skip it" (silent NULLs).
    assert parse_target_generated_columns("NOT SQL AT ALL (((") == set()


def test_a_stored_kind_without_a_captured_expression_is_not_preserved() -> None:
    """The expression gate is what keeps a MySQL source out, and it must stand alone.

    MySQL introspection sets ``generated=True`` but never reads GENERATION_EXPRESSION, so
    there is nothing to emit. A column claiming STORED with no expression must fall to the
    ordinary path rather than emit ``GENERATED ALWAYS AS () STORED``.
    """
    from dsql_migrator.core.converter import (
        SchemaConverter,
        pg_preserved_generated_columns,
    )
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    table = TableDef(
        name="ecommerce.t",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(
                name="g", mysql_type="integer", generated=True, generated_kind="STORED"
            ),
        ],
        primary_key=["id"],
    )
    assert pg_preserved_generated_columns(table) == []
    ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).target_ddl
    assert "GENERATED ALWAYS AS" not in ddl, ddl


def test_a_postgres_enum_column_converts_to_text_with_its_values_preserved() -> None:
    """The finding named a type nobody could act on, and the DDL could not be applied.

    `format_type` returns only a user-defined type's NAME, so `ecommerce.order_status` was
    indistinguishable from a composite or a domain: the message had to hedge across all
    three, never said the real reason, and never showed the labels -- the ONE thing needed
    to remodel the column. Meanwhile the DDL emitted the enum type verbatim, and Aurora DSQL
    has no CREATE TYPE (live-verified: `CREATE TYPE ... AS ENUM` -> "CREATE TYPE not
    supported"), so the whole CREATE TABLE was rejected at apply.

    With the labels introspected the column now takes the same faithful port MySQL's ENUM
    has always had. Live-verified end to end on a real DSQL cluster: the converted DDL
    applies, the DEFAULT fills, a valid label inserts, an invalid one is rejected by the
    CHECK.
    """
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    labels = ("pending", "processing", "shipped", "delivered", "cancelled")
    table = TableDef(
        name="ecommerce.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(
                name="status",
                mysql_type="ecommerce.order_status",
                type_kind="enum",
                enum_labels=labels,
                default="'pending'::ecommerce.order_status",
            ),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)

    line = next(l.strip().rstrip(",") for l in conv.target_ddl.splitlines() if '"status"' in l)
    # text, not the enum type -- the type cannot be created on the target.
    assert "ecommerce.order_status" not in line, line
    assert '"status" TEXT' in line, line
    # ... and the value domain survives as a CHECK over the SAME labels.
    for label in labels:
        assert f"'{label}'" in line, (label, line)
    # ... and the DEFAULT is carried as a plain text literal (the cast to the enum type
    # would have made the CREATE fail even after the column was remodelled).
    assert "DEFAULT 'pending'" in line, line
    assert "::ecommerce.order_status" not in line, line

    # It is no longer graded UNSUPPORTED (nothing prevents the migration now), and the
    # note leads with the OUTCOME rather than with "DSQL cannot".
    note = next(w for w in conv.warnings if w.column_name == "status")
    assert note.classification is Classification.MANUAL, note.classification
    assert note.target_type == "text"
    assert note.message.startswith("Column 'status' was converted"), note.message
    assert "preserves the SAME allowed values" in note.message
    assert "DEFAULT is carried over" in note.message
    # The two real consequences must both be stated.
    assert "DECLARATION order" in note.message
    assert "ADD CONSTRAINT" in note.message or "ADD/DROP" in note.message.upper()
    # G9: Aurora DSQL adds a CHECK only as NOT VALID, so the advice says so.
    assert "NOT VALID" in note.message


def test_a_user_defined_type_message_names_its_KIND_not_a_type_called_enum() -> None:
    """PostgreSQL has NO type spelled `enum` -- live-verified: `CREATE TABLE t (c enum)`
    fails with `type "enum" does not exist`, and `pg_type` holds no row named 'enum'. So a
    message may describe the KIND ("a user-defined enumerated type") but must never present
    it as a type name. The kinds also have DIFFERENT outcomes, which is why they cannot stay
    collapsed: DSQL has no CREATE TYPE (so enum/composite/range cannot exist) but it DOES
    support CREATE DOMAIN.
    """
    from dsql_migrator.core.converter_postgres import unsupported_dsql_reason

    enum_reason = unsupported_dsql_reason(
        "ecommerce.order_status", type_kind="enum", enum_labels=("a", "b")
    )
    assert "user-defined ENUMERATED type" in enum_reason
    assert "no CREATE TYPE" in enum_reason
    assert "a, b" in enum_reason  # the labels, in order
    assert "the type 'enum'" not in enum_reason
    assert "the PostgreSQL type 'enum'" not in enum_reason

    composite = unsupported_dsql_reason("ecommerce.addr_type", type_kind="composite")
    assert "user-defined COMPOSITE type" in composite
    assert "no CREATE TYPE" in composite

    # A DOMAIN is NOT in the same boat: DSQL supports CREATE DOMAIN (live-verified --
    # created, used as a column type, and an out-of-range value rejected by its CHECK), so
    # the message must not claim the type is unsupported.
    domain = unsupported_dsql_reason("ecommerce.email_address", type_kind="domain")
    assert "supports CREATE DOMAIN" in domain
    assert "does not support the PostgreSQL type" not in domain
    assert "no CREATE TYPE" not in domain

    # With the kind UNKNOWN (an un-enriched inventory) it must hedge honestly rather than
    # assert one kind.
    unknown = unsupported_dsql_reason("ecommerce.order_status")
    assert "If it is a user-defined type" in unknown


def test_only_a_label_of_the_type_itself_is_carried_as_the_enum_default() -> None:
    """Rewriting any cast would put a value the new CHECK rejects into the DDL.

    The DEFAULT is only unwrapped when the literal is one of the type's OWN labels, so a
    default that the source allowed but the converted CHECK would not is left to the
    existing "not carried" path instead of becoming an INSERT that fails at run time.
    """
    from dsql_migrator.core.converter_postgres import (
        _pg_enum_default_literal,
        pg_column_default_sql,
    )
    from dsql_migrator.core.models import ColumnDef

    labels = ("pending", "shipped")
    # Both cast spellings PostgreSQL uses, for a value that IS a label.
    assert _pg_enum_default_literal("'pending'::ecommerce.order_status", labels) == "'pending'"
    assert (
        _pg_enum_default_literal("CAST('shipped' AS ecommerce.order_status)", labels)
        == "'shipped'"
    )
    # A literal that is NOT one of the labels must NOT be rewritten.
    assert _pg_enum_default_literal("'archived'::ecommerce.order_status", labels) is None
    # Nor an arbitrary expression that merely carries a cast.
    assert _pg_enum_default_literal("lower('PENDING')::ecommerce.order_status", labels) is None
    assert _pg_enum_default_literal("CURRENT_TIMESTAMP", labels) is None

    # End to end through the real default path: a non-label default falls through to the
    # unsupported-cast branch and is reported, not silently emitted.
    column = ColumnDef(
        name="status",
        mysql_type="ecommerce.order_status",
        type_kind="enum",
        enum_labels=labels,
        default="'archived'::ecommerce.order_status",
    )
    emitted, note = pg_column_default_sql(column, is_key_column=False)
    assert emitted is None
    assert note and "ecommerce.order_status" in note, note


def test_a_dsql_unsupported_pg_type_is_substituted_so_the_ddl_applies() -> None:
    """Schema Apply failed with "datatype text[] not supported" on a remodel the tool
    itself recommended and the loader was already prepared for.

    Evaluation said UNSUPPORTED and named the target (array -> jsonb, numrange -> text,
    money -> numeric, ...), but the converter emitted the source type verbatim on the ground
    that "v1 does not auto-substitute" -- so the CREATE TABLE was guaranteed to be rejected.
    The data path has read these targets since ``_pg_read_expression`` existed
    (``to_jsonb`` for an array, ``CAST(... AS numeric)`` for money, a text cast otherwise),
    so the substitution is what the tool was already promising.

    Verified end to end on a live Aurora DSQL cluster: the converted products DDL applies,
    and a row read through the tool's own SELECT expressions inserts -- tags land as a jsonb
    array (jsonb_array_length = 3) and numrange as '[300,400)'.
    """
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    for source, target in (
        ("text[]", "jsonb"),
        ("integer[]", "jsonb"),
        ("numrange", "text"),
        ("int4range", "text"),
        # Declared: a bare numeric is numeric(18,6) on Aurora DSQL, which refuses 10^12.
        ("money", "numeric(23,4)"),
        ("xml", "text"),
        ("tsquery", "text"),
        ("bit(8)", "text"),
        ("bit varying", "text"),
        ("tsvector", "text"),
        ("point", "text"),
    ):
        got, note = substitute_pg_unsupported_type(source)
        assert got == target, (source, got)
        assert note and f"converted to {target}" in note, (source, note)
        # The note must say what the application has to change, not just the new type.
        assert "application" in note, (source, note)

    # Types DSQL supports are untouched, and so is a user-defined kind (an enum has its own
    # text+CHECK path; a composite/domain must not be guessed at).
    for unchanged in ("text", "numeric(12,2)", "jsonb", "bytea", "timestamp with time zone",
                      "inet", "cidr", "macaddr", "macaddr8"):
        assert substitute_pg_unsupported_type(unchanged) == (None, None), unchanged
    # A user-defined kind is excluded even when its NAME collides with a substitutable base
    # type (a domain may legally be called `money`): an enum has its own text+CHECK path,
    # and a composite/domain must not be silently retyped on a name match.
    for kind in ("enum", "composite", "domain"):
        assert substitute_pg_unsupported_type("ecommerce.x", type_kind=kind) == (None, None)
        assert substitute_pg_unsupported_type("money", type_kind=kind) == (None, None), kind
        assert substitute_pg_unsupported_type("xml", type_kind=kind) == (None, None), kind

    # End to end: the emitted DDL carries the substitutes, reported as MANUAL type changes
    # rather than UNSUPPORTED dead ends.
    table = TableDef(
        name="ecommerce.products",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="tags", mysql_type="text[]"),
            ColumnDef(name="price_band", mysql_type="numrange"),
            ColumnDef(name="spec", mysql_type="xml"),
        ],
        primary_key=["id"],
    )
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert '"tags" JSONB' in conv.target_ddl, conv.target_ddl
    assert '"price_band" TEXT' in conv.target_ddl, conv.target_ddl
    assert '"spec" TEXT' in conv.target_ddl, conv.target_ddl
    assert not any(
        w.classification is Classification.UNSUPPORTED for w in conv.warnings
    ), conv.warnings


def test_the_read_expression_matches_the_type_the_converter_now_emits() -> None:
    """The substitution is only safe because the EXPORTER reads into the new type.

    ``_pg_read_expression`` keys on the APPLIED target type, so if the converter's choice
    and the reader's expectation ever diverge the value arrives in the source type and DSQL
    rejects it with an opaque driver error -- the exact failure the substitution is meant to
    remove. This pins them together.
    """
    from dsql_migrator.core.converter import SchemaConverter, parse_target_column_types
    from dsql_migrator.core.converter_postgres import substitute_pg_unsupported_type
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef
    from dsql_migrator.core.source_dialect.postgres import PostgresSourceDialect

    columns = [ColumnDef(name="id", mysql_type="bigint", nullable=False)] + [
        ColumnDef(name=f"c{i}", mysql_type=t)
        for i, t in enumerate(("text[]", "numrange", "money", "xml"))
    ]
    table = TableDef(name="s.t", columns=columns, primary_key=["id"])
    conv = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    applied = parse_target_column_types(conv.target_ddl)
    dialect = PostgresSourceDialect()

    for column in columns[1:]:
        expected = substitute_pg_unsupported_type(column.mysql_type)[0]
        # The applied DDL really carries the substitute (this is what the loader reads).
        # `numeric` round-trips through sqlglot as its `decimal` alias, which the reader
        # accepts as the same target -- so the pair is treated as equivalent here.
        equivalent = {"numeric": {"numeric", "decimal"}}.get(
            expected.split("(", 1)[0], {expected}
        )
        assert applied.get(column.name).split("(", 1)[0] in equivalent, (column.mysql_type, applied)
        read = dialect.select_column_sql(column, target_type=applied.get(column.name))
        if expected == "jsonb":
            assert "to_jsonb(" in read, read
        elif expected.startswith("numeric"):
            assert "AS numeric)" in read, read
        else:
            assert "AS text)" in read, read


def test_an_index_dsql_cannot_build_is_not_emitted_and_said_so() -> None:
    """json/jsonb/interval/timetz have no index support on Aurora DSQL: the CREATE INDEX
    ASYNC failed at apply (a GIN over jsonb, emitted as btree, is the common case), and a
    key over one had its CREATE TABLE rejected while Evaluation read AUTO."""
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="app.events",
        columns=[
            _col("id", "bigint", False),
            _col("doc", "jsonb"),
            _col("span", "interval day to second"),
            _col("at_tz", "time with time zone"),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_doc", columns=["doc"], method="gin"),
            IndexDef(name="ux_span", columns=["span"], unique=True),
            IndexDef(name="ix_at", columns=["at_tz"]),
        ],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert r.index_ddls == []
    (note,) = [w for w in r.warnings if "cannot index json" in w.message]
    assert note.classification is Classification.MANUAL
    assert "ix_doc (on doc jsonb)" in note.message and "ux_span" in note.message
    assert "uniqueness is NOT enforced" in note.message
    # Not also claimed as a btree substitute or a key-size risk.
    assert not any("ix_doc" in w.message for w in r.warnings if w is not note)

    keyed = table.model_copy(update={"primary_key": ["span"], "indexes": []})
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(keyed)
    (note,) = [w for w in r.warnings if "cannot index json" in w.message]
    assert note.classification is Classification.UNSUPPORTED and "REJECTED" in note.message


def test_a_partial_index_predicate_is_carried_unless_it_reads_a_retyped_column() -> None:
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="app.orders",
        columns=[
            _col("id", "bigint", False),
            _col("email", "text"),
            ColumnDef(name="status", mysql_type="app.order_status", type_kind="enum",
                      enum_labels=["new", "paid"]),
            ColumnDef(name="tags", mysql_type="text[]", type_kind="array"),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_paid", columns=["email"], where="(status = 'paid'::app.order_status)"),
            IndexDef(name="ux_vip", columns=["email"], unique=True, where="(tags @> '{vip}'::text[])"),
            IndexDef(name="ix_vip", columns=["email"], where="(tags @> '{vip}'::text[])"),
        ],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert r.index_ddls == [
        # The enum became text, so its cast does too.
        'CREATE INDEX ASYNC "ix_paid" ON "app"."orders" ("email") WHERE (status = \'paid\'::text)',
        # A predicate over the array (now jsonb) cannot be carried: a full index ...
        'CREATE INDEX ASYNC "ix_vip" ON "app"."orders" ("email")',
    ]  # ... and the UNIQUE one is left out rather than enforced over every row.
    (note,) = [w for w in r.warnings if "cannot be carried" in w.message]
    assert "ix_vip is created as a FULL index" in note.message
    assert "ux_vip is UNIQUE and NOT emitted" in note.message and "(tags)" in note.message


def test_a_uuid_ossp_default_becomes_gen_random_uuid_and_a_foreign_function_is_dropped() -> None:
    """uuid_generate_v4() does not exist on Aurora DSQL (checked live on 2026-10-16), so a
    DEFAULT carried verbatim made the CREATE TABLE fail at apply over a table Evaluation
    read AUTO."""
    table = TableDef(
        name="app.accounts",
        columns=[
            ColumnDef(name="id", mysql_type="uuid", nullable=False, default="public.uuid_generate_v4()"),
            ColumnDef(name="code", mysql_type="text", nullable=False, default="app.next_code()"),
            ColumnDef(name="v1", mysql_type="uuid", default="uuid_generate_v1mc()"),
        ],
        primary_key=["id"],
    )
    r = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    assert '"id" UUID NOT NULL DEFAULT gen_random_uuid()' in r.target_ddl
    assert "uuid_generate" not in r.target_ddl and "next_code" not in r.target_ddl
    notes = {w.column_name: w.message for w in r.warnings if w.column_name in ("code", "v1")}
    assert "app.next_code()" in notes["code"] and "REJECTED on Aurora DSQL" in notes["code"]
    assert "uuid-ossp function" in notes["v1"]


def test_a_harmless_index_method_change_is_advice_and_an_expression_index_is_graded() -> None:
    """A hash or BRIN index made btree serves the same comparisons, yet each table read
    MANUAL/MEDIUM with 'move the search outside the database'; a PostgreSQL expression
    index (lower(email)) was a conversion LOSS while Evaluation graded the table AUTO."""
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import ConversionNoteKind, IndexDef, SourceInventory

    sessions = TableDef(
        name="app.sessions",
        columns=[
            _col("id", "bigint", False), _col("token", "character varying(64)"),
            _col("at", "timestamp with time zone"),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_token", columns=["token"], method="hash"),
            IndexDef(name="ix_at", columns=["at"], method="brin"),
        ],
    )
    (note,) = [w for w in SchemaConverter(source_type=SourceType.POSTGRES).convert_table(sessions).warnings
               if "btree-only" in w.message]
    assert note.kind is ConversionNoteKind.RECOMMENDATION and "outside the database" not in note.message
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(SourceInventory(tables=[sessions]))
    (item,) = report.items
    (concern,) = [c for c in item.concerns if c.rule_id == "PG_INDEX_NOT_PRESERVED"]
    assert concern.note_kind is ConversionNoteKind.RECOMMENDATION

    users = TableDef(
        name="app.users",
        columns=[_col("id", "bigint", False), _col("email", "text")],
        primary_key=["id"],
        expression_indexes=["ux_users_email"],
    )
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(SourceInventory(tables=[users]))
    (item,) = report.items
    assert item.classification is Classification.MANUAL
    assert any(c.rule_id == "EXPRESSION_INDEX" for c in item.concerns)


def test_an_array_default_is_judged_by_what_the_column_becomes() -> None:
    """ARRAY['user'::text] has no cast for the G40 check to catch, so it was kept on a
    column that becomes jsonb and the CREATE TABLE failed; an empty array was dropped with
    a 'plain text literal' hint, wrong for jsonb."""
    from dsql_migrator.core.converter_postgres import pg_column_default_sql

    def resolve(typ, default):
        return pg_column_default_sql(
            ColumnDef(name="c", mysql_type=typ, type_kind="array", default=default), is_key_column=False
        )

    assert resolve("text[]", "'{}'::text[]") == ("'[]'::jsonb", None)
    assert resolve("integer[]", "ARRAY[]::integer[]") == ("'[]'::jsonb", None)
    emitted, reason = resolve("text[]", "ARRAY['user'::text]")
    assert emitted is None and "'[\"user\"]'::jsonb" in reason
    emitted, reason = resolve("integer[]", "ARRAY[0, 0]")
    assert emitted is None and "becomes jsonb" in reason


# --- v0.1.593 A4: a domain is judged by its base type ---------------------------------


def _domain_col(name: str, typ: str, base: str, nullable: bool = False) -> ColumnDef:
    return ColumnDef(
        name=name, mysql_type=typ, type_kind="domain", base_type=base, nullable=nullable
    )


def _convert_pg(*columns: ColumnDef, primary_key=("id",), indexes=()):
    table = TableDef(
        name="app.t",
        columns=[_col("id", "bigint", False), *columns]
        if "id" in primary_key
        else list(columns),
        primary_key=list(primary_key),
        indexes=list(indexes),
    )
    return SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)


def test_a_domain_over_text_column_is_manual_with_its_type_kept() -> None:
    r = _convert_pg(_domain_col("email", "app.email_address", "text"))
    (note,) = [w for w in r.warnings if w.column_name == "email"]
    assert note.classification is Classification.MANUAL
    # The note gives the domain's real base type and the schema step (v0.1.593 final
    # review): a new cluster has no schema app until the Apply creates it, so a bare
    # CREATE DOMAIN app.email_address fails there (3F000).
    assert note.message == pg_domain_reason(_domain_col("email", "app.email_address", "text"))
    assert "CREATE DOMAIN app.email_address AS text CHECK (...)" in note.message, note.message
    assert "CREATE SCHEMA IF NOT EXISTS app; CREATE DOMAIN" in note.message, note.message
    assert "psql's \\dD+ shows it" in note.message, note.message
    assert "<base type>" not in note.message, note.message
    assert '"email" app.email_address NOT NULL' in r.target_ddl, r.target_ddl


def test_a_domain_note_without_a_schema_or_a_base_says_so() -> None:
    """An unqualified domain (on the source's search_path) gets no schema step, and with
    no base type read the example keeps the placeholder."""
    plain = pg_domain_reason(_domain_col("email", "email_address", "text"))
    assert "CREATE SCHEMA" not in plain, plain
    assert "for example CREATE DOMAIN email_address AS text CHECK (...)" in plain, plain
    quoted = pg_domain_reason(_domain_col("email", '"My App".email', "text"))
    assert 'CREATE SCHEMA IF NOT EXISTS "My App"; CREATE DOMAIN "My App".email' in quoted
    bare = unsupported_dsql_reason("app.email_address", type_kind="domain")
    assert "CREATE SCHEMA IF NOT EXISTS app; CREATE DOMAIN app.email_address AS <base type>" in (
        bare
    ), bare


@pytest.mark.parametrize(
    "base, kind, ceiling",
    [
        ("character varying(70000)", "varchar", 65535),
        ("character(5000)", "char", 4096),
        ("bpchar(5000)", "char", 4096),
    ],
)
def test_a_domain_over_an_over_long_character_type_is_unsupported(
    base: str, kind: str, ceiling: int
) -> None:
    """Aurora DSQL refuses varchar above 65535 and char above 4096, so a domain over one
    cannot be created there as it is: Unsupported, not Review needed with a CREATE DOMAIN
    that would fail."""
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import SourceInventory

    column = _domain_col("v", "app.long_text", base, nullable=True)
    r = _convert_pg(column)
    (note,) = [w for w in r.warnings if w.column_name == "v"]
    assert note.classification is Classification.UNSUPPORTED, note
    assert note.message == (
        f"'app.long_text' is a domain over {base}, a declared length above the {ceiling} "
        f"bytes Aurora DSQL accepts for {kind}, so the domain cannot be created there as it "
        "is: change the column's type in Schema Conversion (for example to text) before "
        "you apply."
    )
    table = TableDef(name="app.t", columns=[_col("id", "bigint", False), column],
                     primary_key=["id"])
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table])
    )
    (item,) = report.items
    assert item.classification is Classification.UNSUPPORTED, item.concerns


@pytest.mark.parametrize("base", ["character varying(65535)", "character(4096)", "bpchar"])
def test_a_domain_over_a_character_type_at_the_ceiling_stays_creatable(base: str) -> None:
    r = _convert_pg(_domain_col("v", "app.v", base, nullable=True))
    (note,) = [w for w in r.warnings if w.column_name == "v"]
    assert note.classification is Classification.MANUAL, note
    assert f"CREATE DOMAIN app.v AS {base} CHECK (...)" in note.message, note.message


def test_a_unique_index_on_a_domain_over_text_is_emitted() -> None:
    """Live: CREATE UNIQUE INDEX ASYNC on a domain-over-text column builds. It was skipped
    with a note calling the domain a type Aurora DSQL does not support."""
    from dsql_migrator.core.models import IndexDef

    r = _convert_pg(
        _domain_col("email", "app.email_address", "text"),
        indexes=[IndexDef(name="ux_email", columns=["email"], unique=True)],
    )
    assert any(
        d.startswith("CREATE UNIQUE INDEX ASYNC") and "ux_email" in d for d in r.index_ddls
    ), r.index_ddls
    assert not any("NOT emitted" in w.message for w in r.warnings), r.warnings


def test_a_domain_over_a_type_aurora_dsql_lacks_stays_unsupported() -> None:
    r = _convert_pg(_domain_col("ea", "earth", "cube", nullable=True))
    (note,) = [w for w in r.warnings if w.column_name == "ea"]
    assert note.classification is Classification.UNSUPPORTED
    assert note.message == (
        "'earth' is a domain over cube, which Aurora DSQL does not support, so the domain "
        "cannot be created there: change the column's type in Schema Conversion (for "
        "example to text) before you apply."
    )


@pytest.mark.parametrize("base", ["jsonb", "bytea"])
def test_an_index_on_a_domain_over_an_unindexable_type_is_still_skipped(base: str) -> None:
    """Live: an index on a domain over jsonb or bytea is refused at CREATE, as on the base
    type. Lifting the domain exclusion must not emit it."""
    from dsql_migrator.core.models import IndexDef

    r = _convert_pg(
        _domain_col("v", "app.v", base),
        indexes=[IndexDef(name="ix_v", columns=["v"], unique=False)],
    )
    assert not any("ix_v" in d for d in r.index_ddls), r.index_ddls
    (skip,) = [w for w in r.warnings if "ix_v" in w.message]
    assert skip.classification is Classification.MANUAL
    # The index is named with the domain it is over, as the column's own note names it.
    assert f"ix_v (on v app.v (a domain over {base}))" in skip.message, skip.message
    if base == "bytea":
        # Live: for a domain the error names the domain, not bytea.
        assert '"datatype app.v is not supported in a key"' in skip.message, skip.message


def test_a_primary_key_on_a_domain_over_bytea_is_bytea_key() -> None:
    """Live: "datatype probe593.bin is not supported in a key" -- a domain over bytea is
    refused in a key as bytea is."""
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import SourceInventory

    key = _domain_col("k", "app.bin", "bytea")
    r = _convert_pg(key, _col("v", "text"), primary_key=("k",))
    (note,) = [w for w in r.warnings if "not supported in a key" in w.message]
    assert note.classification is Classification.UNSUPPORTED
    # Named by its domain (the user sees app.bin in the source DDL, not bytea), with the
    # error Aurora DSQL gives for a domain.
    assert "the primary key includes k app.bin (a domain over bytea), so" in note.message
    assert "k (bytea)" not in note.message, note.message
    assert '"datatype app.bin is not supported in a key"' in note.message, note.message
    table = TableDef(name="app.t", columns=[key, _col("v", "text")], primary_key=["k"])
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table])
    )
    (item,) = report.items
    assert item.classification is Classification.UNSUPPORTED
    (concern,) = [c for c in item.concerns if c.rule_id == "BYTEA_KEY"]
    assert concern.classification is Classification.UNSUPPORTED
    assert concern.risk == note.message  # Evaluation says what Schema Conversion says


def test_a_bytea_key_note_names_each_domain_and_keeps_the_plain_bytea_wording() -> None:
    """A key over a plain bytea column and a domain over bytea: each is named as it is
    declared, an index over a plain bytea column keeps its bare name, and a table with no
    domain keeps the wording it always had."""
    from dsql_migrator.core.models import IndexDef

    r = _convert_pg(
        _col("raw", "bytea", False),
        _domain_col("k", "app.bin", "bytea"),
        _col("blob", "bytea"),
        primary_key=("raw", "k"),
        indexes=[IndexDef(name="ix_blob", columns=["blob"], unique=False)],
    )
    (note,) = [w for w in r.warnings if "not supported in a key" in w.message]
    assert "the primary key includes raw (bytea), k app.bin (a domain over bytea), so" in (
        note.message
    ), note.message
    assert "secondary index(es) ix_blob are on bytea column(s)" in note.message, note.message
    plain = _convert_pg(
        _col("raw", "bytea", False),
        _col("blob", "bytea"),
        primary_key=("raw",),
        indexes=[IndexDef(name="ix_blob", columns=["blob"], unique=False)],
    )
    (note,) = [w for w in plain.warnings if "not supported in a key" in w.message]
    assert note.message.startswith(
        'Aurora DSQL cannot use a bytea column in a key ("datatype bytea is not supported '
        'in a key"): the primary key includes raw (bytea), so'
    ), note.message
    assert "domain" not in note.message


def test_a_primary_key_on_a_domain_over_jsonb_is_unindexable() -> None:
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.models import SourceInventory

    key = _domain_col("k", "app.doc", "jsonb")
    r = _convert_pg(key, primary_key=("k",))
    (note,) = [w for w in r.warnings if "cannot index json" in w.message]
    assert note.classification is Classification.UNSUPPORTED
    assert "the primary key includes k app.doc (a domain over jsonb)" in note.message
    table = TableDef(name="app.t", columns=[key], primary_key=["k"])
    report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
        SourceInventory(tables=[table])
    )
    (item,) = report.items
    assert any(
        c.rule_id == "PG_UNINDEXABLE_COLUMN" and c.classification is Classification.UNSUPPORTED
        for c in item.concerns
    ), item.concerns


def test_a_key_on_a_domain_over_integer_is_sized_by_its_base_type() -> None:
    """The CREATE names only the domain, which sized as an unknown type would be a false
    "up to ~1025 bytes" key-size note on a 4-byte key."""
    from dsql_migrator.core.models import IndexDef

    r = _convert_pg(
        _domain_col("id", "app.posint", "integer"),
        # The base as the introspector reads it, with the domain's own modifier
        # (test_introspector's test_a_domains_base_type_is_read_with_the_domains_own_modifier).
        _domain_col("code", "app.code", "character varying(20)"),
        indexes=[IndexDef(name="ix_code", columns=["code"], unique=True)],
    )
    assert any("ix_code" in d for d in r.index_ddls), r.index_ddls
    assert not any("bytes combined" in w.message for w in r.warnings), r.warnings


def test_a_domain_column_can_lead_a_composite_key_by_its_base_type() -> None:
    from dsql_migrator.core.converter import unkeyable_columns, validate_composite_leading_column
    from dsql_migrator.ui.schema_conversion_apply import composite_leading_candidates

    table = TableDef(
        name="app.t",
        columns=[
            _col("id", "bigint", False),
            _domain_col("tenant", "app.tenant_id", "integer"),
            _domain_col("doc", "app.doc", "jsonb"),
            _domain_col("blob", "app.bin", "bytea"),
            _domain_col("ea", "earth", "cube"),
        ],
        primary_key=["id"],
    )
    assert composite_leading_candidates(table, is_postgres=True) == ["tenant"]
    assert validate_composite_leading_column(table, "tenant", is_postgres=True) is None
    assert unkeyable_columns(table, is_postgres=True) == {
        "doc": "app.doc (a domain over jsonb)",
        "blob": "app.bin (a domain over bytea)",
        "ea": "earth",
    }
