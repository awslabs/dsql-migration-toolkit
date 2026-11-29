# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The applied-DDL readers the loader, the exclusion rule and the overlay share: generated
columns (structure, not a substring), identity columns, a NAMED primary key, PostgreSQL
identifier folding, the FK statements B3 reads, the NOT NULL / DEFAULT reader, the frozen
set_digest, and the column-text reader the conversion report describes a table with (its
parity with every other reader over the converter corpora)."""

import dataclasses
import hashlib
import os
import subprocess
import sys
from types import SimpleNamespace

from dsql_migrator.core.column_exclusion import (
    B2,
    B3,
    B4,
    build_exclusion_context,
    column_exclusion_verdict,
    set_digest,
)
import pytest
from sqlglot import exp

from dsql_migrator.core.converter import (
    PrimaryKeyStrategy,
    SchemaConverter,
    SchemaConvertOptions,
    TargetCheckText,
    fold_identifier,
    parse_target_column_constraints,
    parse_target_column_default_texts,
    parse_target_column_names,
    parse_target_column_texts,
    parse_target_column_types,
    parse_target_generated_columns,
    parse_target_identity_columns,
    parse_target_primary_key,
)
from dsql_migrator.core.models import (
    ColumnDef,
    ForeignKeyDef,
    SourceInventory,
    SourceType,
    TableDef,
)


def _pg_table(*extra):
    return TableDef(
        name="app.posts",
        columns=[
            ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="body", mysql_type="text", default="'Auto-generated'::text"),
            ColumnDef(name="doubled", mysql_type="integer", generated=True,
                      generated_kind="STORED", generated_expression="(id * 2)"),
            *extra,
        ],
        primary_key=["id"],
    )


def test_a_default_or_check_mentioning_generated_is_not_a_generated_column():
    ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(_pg_table()).target_ddl
    # Carried verbatim (pg_get_expr text) -- the reader must still see a DEFAULT, not the
    # word "generated" inside it.
    assert "DEFAULT 'Auto-generated'::text" in ddl
    assert parse_target_generated_columns(ddl) == {"doubled"}
    enum = ('CREATE TABLE t (id INT PRIMARY KEY, '
            "s TEXT CHECK (s IN ('generated', 'released')))")
    assert parse_target_generated_columns(enum) == set()
    hand = "CREATE TABLE t (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (id * 2) STORED)"
    assert parse_target_generated_columns(hand) == {"g"}


def test_every_real_generated_shape_is_still_found():
    # The pg_get_expr shapes the converter's own comments list as breaking sqlglot.
    exprs = ["(tags #>> '{a,b}'::text[])", "((tags -> 'a'::text) ->> 'b'::text)",
             "date_part('year'::text, d)", "((name IS NOT NULL))::integer",
             "CASE WHEN (qty > 0) THEN 'generated'::text ELSE 'as'::text END"]
    cols = [ColumnDef(name="id", mysql_type="integer", nullable=False),
            ColumnDef(name="tags", mysql_type="jsonb"), ColumnDef(name="d", mysql_type="date"),
            ColumnDef(name="name", mysql_type="text"), ColumnDef(name="qty", mysql_type="integer")]
    cols += [ColumnDef(name=f"g{i}", mysql_type="text", generated=True, generated_kind="STORED",
                       generated_expression=e) for i, e in enumerate(exprs)]
    ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        TableDef(name="app.x", columns=cols, primary_key=["id"])).target_ddl
    assert parse_target_generated_columns(ddl) == {f"g{i}" for i in range(len(exprs))}


def test_the_replace_path_now_loads_a_column_whose_default_says_generated():
    """The data-loss regression: the loader OMITTED 'body' and every recreated row got
    its DEFAULT instead of the source value."""
    from dsql_migrator.ui.data_migration._full_load_engine import BatchedTableMigrator

    from tests.test_ui_data_migration import _FakeExporter, _FakeImporter, _inputs

    table = _pg_table()
    conversion = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table)
    migrator = BatchedTableMigrator(
        dataclasses.replace(_inputs(), table_conversions={table.name: conversion}),
        exporter=_FakeExporter(),  # type: ignore[arg-type]
        importer_factory=lambda _i: _FakeImporter(),  # type: ignore[arg-type,return-value]
    )
    assert migrator.resolve_generated_columns(table, conversion, target_is_final=True) == {"doubled"}


def test_a_named_primary_key_is_read_and_protects_its_columns():
    ddl = 'CREATE TABLE "shop"."orders" ("tenant" TEXT, "id" INT, "note" TEXT, CONSTRAINT "pk_o" PRIMARY KEY ("tenant", "id"))'
    # The loader / CDC re-key keep the 0.1.561 reading (a named key is "unknown" there, so a
    # deployed pipeline's MessageKeyColumns cannot change); the exclusion rule reads it.
    assert parse_target_primary_key(ddl) == []
    assert parse_target_primary_key(ddl, for_exclusion=True) == ["tenant", "id"]
    unquoted = 'CREATE TABLE t (id BIGINT, CONSTRAINT PK_ORDERS PRIMARY KEY (ID))'
    assert parse_target_primary_key(unquoted, for_exclusion=True) == ["id"]  # folded
    assert parse_target_primary_key('CREATE TABLE t (ID INT PRIMARY KEY)') == ["ID"]  # as 0.1.561
    orders = TableDef(name="shop.orders", columns=[ColumnDef(name=c, mysql_type="text") for c in ("tenant", "id", "note")],
                      primary_key=["id"])
    ctx = build_exclusion_context(SourceInventory(tables=[orders]),
                                  {"shop.orders": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[], preserved_foreign_keys=[])})
    assert {f.code for f in column_exclusion_verdict("shop.orders", "tenant", ctx).findings} == {B2}


def test_identity_columns_are_read_through_the_cache_option():
    ddl = ('CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) PRIMARY KEY, '
           '"Seq" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 5 INCREMENT BY 2) NOT NULL, '
           'SeqB BIGINT generated by default as identity, '
           'g INT GENERATED ALWAYS AS (id + 1) STORED, h INT GENERATED ALWAYS AS (id + 2), '
           "x TEXT DEFAULT 'GENERATED')")
    assert parse_target_identity_columns(ddl) == frozenset({"id", "Seq", "seqb"})
    assert parse_target_identity_columns("garbage(") == frozenset()
    assert parse_target_identity_columns("SELECT 1") == frozenset()
    # The converter's own emission (a cached identity key) is read too.
    table = TableDef(name="shop.t", columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                     primary_key=["id"], auto_increment_column="id")
    emitted = SchemaConverter().convert_table(
        table, SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE)
    ).target_ddl
    assert "AS IDENTITY (CACHE" in emitted
    assert parse_target_identity_columns(emitted) == frozenset({"id"})


def test_a_non_key_identity_column_is_b4_and_a_key_identity_is_b2_only():
    ddl = ('CREATE TABLE "shop"."t" ("id" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) '
           'PRIMARY KEY, "seq" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536), "note" TEXT)')
    table = TableDef(name="shop.t", columns=[ColumnDef(name=c, mysql_type="text") for c in ("id", "seq", "note")],
                     primary_key=["id"])
    ctx = build_exclusion_context(
        SourceInventory(tables=[table]),
        {"shop.t": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[], preserved_foreign_keys=[])})
    assert {f.code for f in column_exclusion_verdict("shop.t", "seq", ctx).findings} == {B4}
    assert B4 not in {f.code for f in column_exclusion_verdict("shop.t", "id", ctx).findings}
    assert not column_exclusion_verdict("shop.t", "note", ctx).blocked


def test_unquoted_identifiers_fold_ascii_only_like_postgresql():
    assert fold_identifier("ÉTAT_Code") == "État_code"
    assert parse_target_column_names('CREATE TABLE t (ÉTAT TEXT, "Mixed" INT)') == frozenset({"État", "Mixed"})


def _fk_inventory(parent="shop.customers"):
    customers = TableDef(name=parent, columns=[ColumnDef(name=c, mysql_type="text") for c in ("id", "email")],
                         primary_key=["id"])
    orders = TableDef(
        name=parent.rsplit(".", 1)[0] + ".orders",
        columns=[ColumnDef(name=c, mysql_type="text") for c in ("id", "customer_id", "customer_email")],
        primary_key=["id"],
        foreign_keys=[ForeignKeyDef(name="orders_customer_fkey", columns=["customer_id"],
                                    referenced_table=parent, referenced_columns=["id"])])
    return SourceInventory(tables=[customers, orders]), orders


def test_b3_follows_an_edit_that_keeps_the_constraint_name():
    inv, orders = _fk_inventory()
    edited = ('ALTER TABLE "shop"."orders" ADD CONSTRAINT "orders_customer_fkey" FOREIGN KEY '
              '("customer_email") REFERENCES "shop"."customers" ("email") NOT VALID')
    ctx = build_exclusion_context(inv, {orders.name: SimpleNamespace(
        target_ddl="CREATE TABLE x (id INT)", foreign_key_ddls=[edited],
        preserved_foreign_keys=list(orders.foreign_keys))})
    assert {f.code for f in column_exclusion_verdict("shop.customers", "email", ctx).findings} == {B3}
    # The source key column is no longer referenced by what the FK pass runs.
    assert B3 not in {f.code for f in column_exclusion_verdict("shop.customers", "id", ctx).findings}


def test_b3_resolves_an_unqualified_parent_through_the_default_search_path():
    inv, orders = _fk_inventory("public.customers")
    ddl = "ALTER TABLE orders ADD CONSTRAINT fk_email FOREIGN KEY (customer_email) REFERENCES customers (email) NOT VALID"
    conv = {orders.name: SimpleNamespace(target_ddl="CREATE TABLE x (id INT)", foreign_key_ddls=[ddl],
                                         preserved_foreign_keys=[])}
    ctx = build_exclusion_context(inv, conv)
    assert {f.code for f in column_exclusion_verdict("public.customers", "email", ctx).findings} == {B3}
    # A one-part name that is not a migrated public table makes no claim.
    inv2, orders2 = _fk_inventory("shop.customers")
    ctx2 = build_exclusion_context(inv2, {orders2.name: conv[orders.name]})
    assert not column_exclusion_verdict("shop.customers", "email", ctx2).blocked


def test_the_size_probe_stops_when_a_transaction_cannot_be_ended():
    """A failed rollback means the next statement could run on a fresh, uncapped
    connection: stop and leave the rest not-determined."""
    from dsql_migrator.core.models import SourceType as ST

    from tests.test_prerequisite_probes import _SizeProbeConn, _size_probe

    conn = _SizeProbeConn(set())

    def _broken_rollback():
        raise RuntimeError("connection lost")

    conn.rollback = _broken_rollback  # type: ignore[method-assign]
    answer = _size_probe(ST.MYSQL, conn).oversized_values(
        "shop.docs", ["a", "b", "c"], limit_bytes=1024, timeout_seconds=5.0)
    assert answer == {"a": False}
    assert sum("SELECT EXISTS" in s for s in conn.statements) == 1


def test_set_digest_is_frozen_order_free_and_process_stable():
    assert set_digest([]) == hashlib.sha256(b"v1|").hexdigest()
    assert set_digest(["b", "a", "a"]) == set_digest(["a", "b"]) != set_digest(["a"])
    code = "from dsql_migrator.core.column_exclusion import set_digest; print(set_digest(['b','a']))"
    for seed in ("0", "123"):
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                             env={**os.environ, "PYTHONHASHSEED": seed}).stdout.strip()
        assert out == set_digest(["a", "b"]), seed


def test_constraint_reader_on_converter_output_and_edits():
    t = TableDef(name="app.items", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="integer", nullable=False, identity=True),
        ColumnDef(name="Status", mysql_type="varchar(16)", nullable=False, default="'active'::character varying"),
        ColumnDef(name="body", mysql_type="text", default="'Auto-generated'::text"),
        ColumnDef(name="doubled", mysql_type="integer", generated=True, generated_kind="STORED",
                  generated_expression="(id * 2)")])
    ddl = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(t).target_ddl
    c = parse_target_column_constraints(ddl)
    assert c["id"][0] is True and c["id"][1] is None           # identity PK (CACHE stripped)
    assert c["Status"][0] is True and c["Status"][1] is not None
    assert c["body"] == (False, "CAST('Auto-generated' AS TEXT)")  # a DEFAULT, not generated
    assert c["doubled"] == (False, None)                        # generated: no DEFAULT
    edited = "CREATE TABLE t (UserName TEXT DEFAULT 'x', a INT NULL)"
    assert parse_target_column_constraints(edited) == {"username": (False, "'x'"), "a": (False, None)}
    assert parse_target_column_constraints("garbage(") == {} == parse_target_column_constraints("SELECT 1")
    first = parse_target_column_constraints(edited)
    first["username"] = (True, "tampered")
    assert parse_target_column_constraints(edited)["username"] == (False, "'x'")  # cache safe


def test_set_digest_non_empty_encoding_is_pinned_to_literals():
    # Literals, not a recomputation: every stored ledger record carries this digest.
    assert set_digest(["b", "a", "a"]) == "300474fd65f391c1b1ea757d8ba66a7ccaebb95125eff1d0a4d196af846a7840"
    assert set_digest(["État", "a"]) == "c86d4162b05c32d8f317711d6514ba9435eedd6f366c9accba41b9663559cc26"
    assert set_digest(["A", "a"]) == "3caa6cc493bb105d90ea775a90402ac55a03730d7262c22d09815d27a194a926"
    assert set_digest(["A"]) != set_digest(["a"]) and set_digest(["a,b"]) != set_digest(["a", "b"])


def test_identity_read_survives_a_clause_followed_directly_by_a_token():
    for tail in ("(CACHE 1)NOT NULL", "(CACHE 65536)PRIMARY KEY", "NOT NULL", "PRIMARY KEY"):
        ddl = (f'CREATE TABLE "shop"."t" ("x" BIGINT GENERATED BY DEFAULT AS IDENTITY {tail}, '
               '"seq2" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 1), "note" TEXT)')
        assert parse_target_identity_columns(ddl) == frozenset({"x", "seq2"}), tail
    ddl = ('CREATE TABLE "shop"."t" ("id" BIGINT PRIMARY KEY, '
           '"seq" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)NOT NULL, '
           '"seq2" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 1), "note" TEXT)')
    table = TableDef(name="shop.t", columns=[ColumnDef(name=c, mysql_type="text") for c in ("id", "seq", "seq2", "note")],
                     primary_key=["id"])
    ctx = build_exclusion_context(
        SourceInventory(tables=[table]),
        {"shop.t": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[], preserved_foreign_keys=[])})
    for column in ("seq", "seq2"):
        assert {f.code for f in column_exclusion_verdict("shop.t", column, ctx).findings} == {B4}, column


def test_an_unquoted_generated_column_is_b4_under_its_stored_name():
    ddl = 'CREATE TABLE "app"."t" ("id" INT NOT NULL, "a" INT, "b" INT, Total INT GENERATED ALWAYS AS (a + b) STORED, PRIMARY KEY ("id"))'
    assert parse_target_generated_columns(ddl) == {"Total"}  # the loader's reading is unchanged
    assert parse_target_generated_columns(ddl, folded=True) == {"total"}
    table = TableDef(name="app.t", columns=[ColumnDef(name=c, mysql_type="integer") for c in ("id", "a", "b", "total")],
                     primary_key=["id"])
    ctx = build_exclusion_context(
        SourceInventory(tables=[table]),
        {"app.t": SimpleNamespace(target_ddl=ddl, foreign_key_ddls=[], preserved_foreign_keys=[])})
    assert {f.code for f in column_exclusion_verdict("app.t", "total", ctx).findings} == {B4}


def test_the_identity_strip_never_rewrites_a_string_literal():
    def default(text):
        return parse_target_column_constraints(f"CREATE TABLE t (id INT PRIMARY KEY, b8 VARCHAR(40) DEFAULT {text})")["b8"][1]

    assert default("'GENERATED ALWAYS AS IDENTITY (x)'") != default("''")
    assert default("'a GENERATED ALWAYS AS IDENTITY b'") != default("'a  b'")
    converted = SchemaConverter().convert_table(TableDef(
        name="shop.t", primary_key=["id"],
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False),
                 ColumnDef(name="b8", mysql_type="varchar(40)", default="GENERATED ALWAYS AS IDENTITY (x)")])).target_ddl
    assert "IDENTITY (x)" in parse_target_column_constraints(converted)["b8"][1]
    # The clause itself is still removed outside quotes, so the rest keeps parsing.
    assert parse_target_primary_key(
        'CREATE TABLE t ("id" BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) PRIMARY KEY, '
        "\"n\" TEXT DEFAULT 'GENERATED ALWAYS AS IDENTITY')") == ["id"]


# ---------------------------------------------------------------------------
# parse_target_column_texts: one token pass describing every column as written
# ---------------------------------------------------------------------------


def _columns(ddl):
    table = parse_target_column_texts(ddl)
    assert table is not None, ddl
    return {column.name: column for column in table.columns}


def test_f1_an_inline_primary_key_after_a_default_is_not_part_of_the_default():
    """sqlglot emits ``PRIMARY KEY`` as ONE token, and the default reader matched a clause
    head on the token's whole text: ``DEFAULT 0 PRIMARY KEY`` read as the default
    ``0 PRIMARY KEY`` (the exclusion note quoted it so)."""
    ddl = "CREATE TABLE t (id INT DEFAULT 0 PRIMARY KEY)"
    assert parse_target_column_default_texts(ddl) == {"id": "0"}
    (column,) = parse_target_column_texts(ddl).columns
    assert (column.name, column.type, column.inline_pk, column.default) == ("id", "INT", True, "0")
    assert not column.not_null and column.rejects_null()
    # A table-level PRIMARY KEY / FOREIGN KEY (each one token too) is a constraint, never a
    # column named "primary key".
    keyed = ("CREATE TABLE t (id INT, a INT DEFAULT 1, PRIMARY KEY (id), "
             "FOREIGN KEY (a) REFERENCES p (id))")
    assert list(_columns(keyed)) == ["id", "a"]
    assert parse_target_column_default_texts(keyed) == {"a": "1"}


def test_f2_a_column_of_a_table_level_key_is_not_null_on_the_target():
    ddl = "CREATE TABLE t (id INT, a INT, PRIMARY KEY (id))"
    # The overlay's reader sees neither word on the column (its documented scope).
    assert parse_target_column_constraints(ddl)["id"] == (False, None)
    key = parse_target_primary_key(ddl, for_exclusion=True)
    columns = _columns(ddl)
    assert columns["id"].rejects_null(key) is True
    assert columns["a"].rejects_null(key) is False
    # A named key, read and folded like the column names.
    named = 'CREATE TABLE t ("Tenant" TEXT, ID INT, note TEXT, CONSTRAINT pk_t PRIMARY KEY ("Tenant", Id))'
    key = parse_target_primary_key(named, for_exclusion=True)
    columns = _columns(named)
    assert [c.name for c in columns.values() if c.rejects_null(key)] == ["Tenant", "id"]
    # An identity is NOT NULL in PostgreSQL with no NOT NULL written.
    identity = _columns("CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, n INT NULL)")
    assert identity["id"].rejects_null() and not identity["n"].rejects_null()


def test_f3_the_target_type_is_the_ddl_text_with_its_parameters():
    table = TableDef(
        name="shop.p", primary_key=["id"], auto_increment_column="id",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False),
                 ColumnDef(name="price", mysql_type="decimal(10,2)"),
                 ColumnDef(name="code", mysql_type="varchar(40)", nullable=False, default="x")])
    ddl = SchemaConverter().convert_table(table).target_ddl
    # The Full Load's reader keeps only the base name.
    assert parse_target_column_types(ddl) == {"id": "bigint", "price": "decimal", "code": "varchar"}
    columns = _columns(ddl)
    assert columns["price"].type == "DECIMAL(10, 2)"
    assert columns["code"].type == "VARCHAR(40)"
    assert columns["code"].not_null and columns["code"].default == "'x'"
    assert columns["id"].type == "BIGINT"
    assert columns["id"].identity == "GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)"
    assert columns["id"].not_null and not columns["id"].inline_pk
    assert parse_target_primary_key(ddl, for_exclusion=True) == ["id"]


def test_the_column_text_reader_reads_every_clause_as_written():
    ddl = (
        'CREATE TABLE "app"."t" (\n'
        '  "id" BIGINT CONSTRAINT "pk_t" PRIMARY KEY,\n'
        '  w timestamp(6) with time zone NOT NULL DEFAULT now(),\n'
        '  tags INT[] DEFAULT ARRAY[1, 2],\n'
        '  v CHARACTER VARYING(40) COLLATE "C" NOT NULL,\n'
        '  q text COLLATE pg_catalog."default",\n'
        '  "x),""y" text DEFAULT \'a, ) b\' NOT NULL,\n'
        '  seq BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)NOT NULL,\n'
        '  "Seq2" BIGINT GENERATED ALWAYS AS IDENTITY,\n'
        '  g numeric(12, 2) GENERATED ALWAYS AS ((price * (qty)::numeric)) STORED,\n'
        "  cur text DEFAULT CASE WHEN (now() > '2020-01-01'::timestamptz) THEN 'KRW'::text ELSE NULL::text END NOT NULL,\n"
        "  multi text DEFAULT (\n    'a' ||\n    'b'\n  ),\n"
        "  s text CONSTRAINT s_chk CHECK (s IN ('a', 'b')) NO INHERIT CHECK (s <> ''),\n"
        '  r INT REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE SET NULL,\n'
        '  n INT NULL,\n'
        "  CONSTRAINT \"Positive\" CHECK (g > 0),\n"
        "  CHECK (w > '2000-01-01'),\n"
        '  UNIQUE (v)\n'
        ')'
    )
    table = parse_target_column_texts(ddl)
    assert table.checks == (
        TargetCheckText("Positive", "CHECK (g > 0)"),
        TargetCheckText(None, "CHECK (w > '2000-01-01')"),
    )
    c = {column.name: column for column in table.columns}
    assert list(c) == ["id", "w", "tags", "v", "q", 'x),"y', "seq", "Seq2", "g", "cur",
                       "multi", "s", "r", "n"]
    assert c["id"].inline_pk and not c["id"].not_null and c["id"].type == "BIGINT"
    assert (c["w"].type, c["w"].not_null, c["w"].default) == (
        "timestamp(6) with time zone", True, "now()")
    assert (c["tags"].type, c["tags"].default) == ("INT[]", "ARRAY[1, 2]")
    assert (c["v"].type, c["v"].collation, c["v"].not_null) == ("CHARACTER VARYING(40)", "C", True)
    assert c["q"].collation == "pg_catalog.default"
    assert (c['x),"y'].default, c['x),"y'].not_null) == ("'a, ) b'", True)
    assert c["seq"].identity == "GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)"
    assert c["seq"].not_null and c["seq"].default is None
    assert c["Seq2"].identity == "GENERATED ALWAYS AS IDENTITY" and not c["Seq2"].not_null
    assert (c["g"].type, c["g"].generated) == ("numeric(12, 2)", "((price * (qty)::numeric))")
    assert c["g"].identity is None and c["g"].default is None
    assert c["cur"].default == (
        "CASE WHEN (now() > '2020-01-01'::timestamptz) THEN 'KRW'::text ELSE NULL::text END")
    assert c["cur"].not_null
    assert c["multi"].default == "(\n    'a' ||\n    'b'\n  )"
    assert c["s"].checks == (TargetCheckText("s_chk", "CHECK (s IN ('a', 'b'))"),
                             TargetCheckText(None, "CHECK (s <> '')"))
    # A referential action's SET DEFAULT / SET NULL is no DEFAULT and no NULL clause.
    assert c["r"].default is None and c["r"].type == "INT"
    assert (c["n"].type, c["n"].not_null) == ("INT", False)
    assert parse_target_column_default_texts(ddl) == {
        name: column.default for name, column in c.items() if column.default is not None}


def test_the_default_reader_keeps_an_array_literal_and_ignores_a_referential_set_default():
    """A comma inside ``ARRAY[...]`` split the column list (the default read ``ARRAY[1``),
    and the DEFAULT of an inline FK's ``ON DELETE SET DEFAULT`` was read as the column's."""
    ddl = ("CREATE TABLE t (tags INT[] DEFAULT ARRAY[1, 2], "
           "r INT REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE CASCADE, z INT DEFAULT 1)")
    assert parse_target_column_default_texts(ddl) == {"tags": "ARRAY[1, 2]", "z": "1"}
    assert list(_columns(ddl)) == ["tags", "r", "z"]


@pytest.mark.parametrize("text", [
    "", "garbage(", "SELECT 1", "-- Not auto-converted", "CREATE TABLE t (a int",
    "CREATE TABLE t (a int])", "CREATE TABLE t (LIKE other INCLUDING ALL)",
    "CREATE TABLE t AS SELECT f(1) AS a", "CREATE VIEW v AS SELECT (1) AS a",
    "CREATE TABLE t (a DEFAULT 1)",
])
def test_an_unreadable_text_gives_none(text):
    assert parse_target_column_texts(text) is None
    assert parse_target_column_default_texts(text) == {}


def test_the_reader_is_uncached_and_returns_immutable_facts():
    ddl = "CREATE TABLE t (id INT PRIMARY KEY)"
    first = parse_target_column_texts(ddl)
    assert first == parse_target_column_texts(ddl) and first is not parse_target_column_texts(ddl)
    with pytest.raises(dataclasses.FrozenInstanceError):
        first.columns[0].type = "TEXT"  # type: ignore[misc]


# Hand edits on top of the converter corpora: every clause the corpora never emit.
_HAND_DDLS = [
    "CREATE TABLE t (id INT DEFAULT 0 PRIMARY KEY, b BOOLEAN NOT NULL DEFAULT false)",
    "CREATE TABLE t (id INT, a INT, PRIMARY KEY (id))",
    'CREATE TABLE "s"."t" ("tenant" TEXT, "id" INT, CONSTRAINT "pk" PRIMARY KEY ("tenant", "id"))',
    "CREATE TABLE t (a int CONSTRAINT pk PRIMARY KEY, b text DEFAULT NULL, c int NULL)",
    ('CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY (CACHE 65536) PRIMARY KEY, '
     '"Seq" BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 5 INCREMENT BY 2) NOT NULL, '
     'SeqB BIGINT generated by default as identity, '
     'g INT GENERATED ALWAYS AS (id + 1) STORED, h INT GENERATED ALWAYS AS (id + 2), '
     "x TEXT DEFAULT 'GENERATED')"),
    ('CREATE TABLE "app"."t" ("id" INT NOT NULL, "a" INT, Total INT GENERATED ALWAYS AS '
     '(a + 1) STORED, PRIMARY KEY ("id"))'),
    ("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(40) COLLATE \"C\", "
     "w timestamp(6) with time zone, n numeric(10,\n 2), j JSONB DEFAULT '{}'::jsonb, "
     "e interval hour to second(3), m mood, i INT[] DEFAULT ARRAY[1, 2], "
     "CONSTRAINT ck CHECK (n > 0))"),
    ('CREATE TABLE "s"."t" ("id" bigint NOT NULL, '
     "\"cur\" text DEFAULT CASE WHEN (now() > '2020-01-01'::timestamptz) THEN 'KRW'::text "
     "ELSE NULL::text END NOT NULL, "
     '"nested" text DEFAULT (CASE WHEN true THEN CASE WHEN false THEN NULL END END), '
     '"x),""y" int DEFAULT 5, PRIMARY KEY ("id"))'),
]


def _type_kind(type_text):
    """The base type name the way parse_target_column_types spells it; a text sqlglot
    cannot build (an enum's own name, say) is compared as written."""
    try:
        spelled = exp.DataType.build(type_text, dialect="postgres").sql(dialect="postgres")
        spelled = spelled.split("(", 1)[0].strip().lower()
    except Exception:  # noqa: BLE001 - the text fallback
        spelled = " ".join(type_text.lower().split())
    return "interval" if spelled.startswith("interval") else spelled


def _corpus_ddls():
    from tests.test_evaluation_conversion_parity import _MYSQL_CORPUS, _PG_CORPUS
    from tests.test_regression_corpus import _load_inventory

    pg_generated = [  # the pg_get_expr shapes that break sqlglot's rendering
        "(tags #>> '{a,b}'::text[])", "date_part('year'::text, d)",
        "CASE WHEN (qty > 0) THEN 'generated'::text ELSE 'as'::text END"]
    generated = TableDef(name="app.gen", primary_key=["id"], columns=[
        ColumnDef(name="id", mysql_type="integer", nullable=False, identity=True),
        ColumnDef(name="tags", mysql_type="jsonb"), ColumnDef(name="d", mysql_type="date"),
        ColumnDef(name="qty", mysql_type="integer", default="0"),
        *(ColumnDef(name=f"g{i}", mysql_type="text", generated=True, generated_kind="STORED",
                    generated_expression=e) for i, e in enumerate(pg_generated))])
    corpora = (
        (SourceType.MYSQL, list(_MYSQL_CORPUS) + list(_load_inventory().tables)),
        (SourceType.POSTGRES, [*_PG_CORPUS, generated, _pg_table()]),
    )
    for source_type, tables in corpora:
        converter = SchemaConverter(source_type=source_type)
        for strategy in (None, PrimaryKeyStrategy.KEEP_INTEGER, PrimaryKeyStrategy.IDENTITY_WITH_CACHE):
            options = SchemaConvertOptions(**({"primary_key_strategy": strategy} if strategy else {}))
            for table in tables:
                yield converter.convert_table(table, options).target_ddl
    yield from _HAND_DDLS


def test_the_column_text_reader_agrees_with_every_other_reader_over_the_corpora():
    """Parity with the six readers. The one documented difference is NOT NULL: the overlay's
    reader sees an explicit NOT NULL or an inline key, and :meth:`rejects_null` adds an
    identity and a column of a table-level (or named) key."""
    seen = {"identity": 0, "generated": 0, "default": 0, "collation": 0, "inline_pk": 0,
            "key_member": 0, "checks": 0}
    ddls = list(_corpus_ddls())
    assert len(ddls) > 150
    for ddl in ddls:
        table = parse_target_column_texts(ddl)
        assert table is not None, ddl
        columns = {c.name: c for c in table.columns}
        assert set(columns) == parse_target_column_names(ddl), ddl
        types = parse_target_column_types(ddl)
        constraints = parse_target_column_constraints(ddl)
        identity = parse_target_identity_columns(ddl)
        key = parse_target_primary_key(ddl, for_exclusion=True)
        assert {n for n, c in columns.items() if c.identity} == identity, ddl
        assert {n for n, c in columns.items() if c.generated} == parse_target_generated_columns(
            ddl, folded=True), ddl
        inline = [n for n, c in columns.items() if c.inline_pk]
        if inline:
            assert key == inline, ddl
        for name, column in columns.items():
            # parse_target_column_types keys an unquoted name as written.
            written = next(k for k in types if fold_identifier(k) == name or k == name)
            assert _type_kind(column.type) == types[written], (ddl, name)
            not_null, default_sql = constraints[name]
            assert (column.not_null or column.inline_pk) == not_null, (ddl, name)
            assert column.rejects_null(key) == (not_null or name in identity or name in key), (ddl, name)
            assert (column.default is not None) == (default_sql is not None), (ddl, name)
            seen["key_member"] += name in key and not not_null
            for fact in ("identity", "generated", "default", "collation", "inline_pk", "checks"):
                seen[fact] += bool(getattr(column, fact))
    # Not vacuous: every fact is exercised.
    assert all(seen.values()), seen
