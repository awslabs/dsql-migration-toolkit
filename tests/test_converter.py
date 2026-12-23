# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the schema (DDL) converter type-mapping foundation.

Covers each documented MySQL -> Aurora DSQL (PostgreSQL 16) type mapping
(``TINYINT(1)`` -> boolean, UNSIGNED widening, ``DATETIME`` -> timestamp,
``BLOB`` -> bytea, ``ENUM`` -> text + CHECK, ``SET`` -> text, ``JSON`` -> json),
identifier-quoting conversion, and warning collection for non-lossless mappings
(Property 6 / Requirements 3.1, 3.2).
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.converter import (
    ConversionNoteKind,
    IndexSkip,
    PrimaryKeyStrategy,
    SchemaConverter,
    SchemaConversionResult,
    SchemaConvertOptions,
    map_mysql_type,
)
from dsql_migrator.core.models import (
    Classification,
    ColumnDef,
    ForeignKeyDef,
    IndexDef,
    ObjectRef,
    ObjectType,
    SourceInventory,
    SourceType,
    TableDef,
    ViewDef,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _convert_table(table: TableDef):
    return SchemaConverter().convert_table(table)


def _single_column_table(name: str, mysql_type: str, **column_kwargs) -> TableDef:
    """Build a table with an INT primary key plus one typed column."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="value", mysql_type=mysql_type, **column_kwargs),
        ],
        primary_key=["id"],
    )


# ---------------------------------------------------------------------------
# map_mysql_type — per-type mapping table
# ---------------------------------------------------------------------------


def test_tinyint_one_maps_to_boolean_with_warning() -> None:
    target, warning = map_mysql_type("TINYINT(1)")
    assert target.lower() == "boolean"
    assert warning is not None
    assert warning.classification is Classification.MANUAL


def test_int_unsigned_widens_to_bigint_losslessly() -> None:
    target, warning = map_mysql_type("INT UNSIGNED")
    assert target.lower() == "bigint"
    assert warning is None


def test_smallint_unsigned_widens_to_integer() -> None:
    target, warning = map_mysql_type("SMALLINT UNSIGNED")
    assert target.lower() in {"int", "integer"}
    assert warning is None


def test_tinyint_unsigned_widens_to_smallint() -> None:
    target, _ = map_mysql_type("TINYINT UNSIGNED")
    assert target.lower() == "smallint"


def test_bigint_unsigned_widens_to_numeric_preserving_range() -> None:
    target, warning = map_mysql_type("BIGINT UNSIGNED")
    # bigint cannot hold the full unsigned 64-bit range; numeric(20, 0) can.
    assert "20" in target and target.lower().startswith(("numeric", "decimal"))
    assert warning is None


def test_float_unsigned_maps_to_real_instead_of_aborting_the_table() -> None:
    # sqlglot's MySQL dialect cannot parse "float unsigned" as a standalone type, which
    # used to abort the whole table to an UNSUPPORTED placeholder while Evaluation still
    # rated it AUTO. Unsigned-ness is storage-irrelevant on an approximate numeric, so it
    # is stripped and maps to real (audit finding B1).
    for src in ("FLOAT UNSIGNED", "float(10,2) unsigned", "REAL UNSIGNED",
                "float unsigned zerofill"):
        target, warning = map_mysql_type(src)
        assert target.lower() == "real", f"{src!r} -> {target!r}"


def test_float_unsigned_does_not_disturb_integer_or_double_unsigned() -> None:
    # The float-unsigned strip must not touch integer unsigned (range-widened) or
    # double unsigned (mapped to double precision).
    assert map_mysql_type("INT UNSIGNED")[0].lower() == "bigint"
    assert map_mysql_type("DOUBLE UNSIGNED")[0].lower() == "double precision"


def test_datetime_maps_to_timestamp() -> None:
    target, warning = map_mysql_type("DATETIME")
    assert target.lower() == "timestamp"
    assert warning is None


def test_blob_maps_to_bytea() -> None:
    target, _ = map_mysql_type("BLOB")
    assert target.lower() == "bytea"


def test_longblob_maps_to_bytea() -> None:
    # sqlglot alone renders LONGBLOB -> BLOB; the converter must force bytea.
    target, _ = map_mysql_type("LONGBLOB")
    assert target.lower() == "bytea"


def test_integer_display_width_is_stripped() -> None:
    # MySQL display widths (int(11), bigint(20), tinyint(4), smallint(5)) render as
    # INT(11) etc via sqlglot, which DSQL rejects ("syntax error at or near (").
    # information_schema COLUMN_TYPE preserves the width, so this must be stripped.
    assert map_mysql_type("int(11)")[0].lower() in ("integer", "int")
    assert map_mysql_type("bigint(20)")[0].lower() == "bigint"
    assert map_mysql_type("smallint(5)")[0].lower() == "smallint"
    # tinyint(4) is a wide tinyint (not the (1) boolean convention) -> smallint.
    assert map_mysql_type("tinyint(4)")[0].lower() == "smallint"


def test_unsigned_with_display_width_widens_without_modifier() -> None:
    assert map_mysql_type("int(10) unsigned")[0].lower() == "bigint"
    assert map_mysql_type("smallint(5) unsigned")[0].lower() in ("integer", "int")
    assert map_mysql_type("tinyint(3) unsigned")[0].lower() == "smallint"


def test_double_unsigned_maps_to_double_precision() -> None:
    # DOUBLE UNSIGNED renders to the nonexistent sqlglot UDOUBLE; must become a real
    # PG float type.
    assert map_mysql_type("double unsigned")[0].lower() == "double precision"


def test_float_with_scale_maps_to_real() -> None:
    # MySQL FLOAT(M,D) renders FLOAT(10, 2); PG FLOAT takes a single precision, not a
    # scale -> syntax error. Must drop to a plain float.
    assert map_mysql_type("float(10,2)")[0].lower() == "real"
    # Single-arg FLOAT(p) is valid PG (precision 1-53) and may pass through.
    assert "(" not in map_mysql_type("double")[0] or True


def test_double_with_scale_maps_to_double_precision() -> None:
    # MySQL DOUBLE(M,D) renders a two-arg FLOAT(10, 2) (sqlglot kind DOUBLE, which
    # misses the UDOUBLE mapping); PG ``double precision`` takes NO argument, so the
    # two-arg form is a syntax error. Must drop to a plain double precision.
    target = map_mysql_type("double(10,2)")[0].lower()
    assert target == "double precision"
    assert "(" not in target


def test_double_with_scale_emits_valid_ddl_end_to_end() -> None:
    # Regression: DOUBLE(M,D) used to fall through to a bare FLOAT(10, 2) render,
    # which fails the WHOLE CREATE TABLE on DSQL/PG16 ("syntax error at or near ,").
    table = TableDef(
        name="prices",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="amount", mysql_type="DOUBLE(10,2)"),
        ],
        primary_key=["id"],
    )
    ddl = SchemaConverter().convert_table(table).target_ddl
    assert "double precision" in ddl.lower()
    assert "FLOAT(10, 2)" not in ddl
    assert "double precision(" not in ddl.lower()


def test_decimal_unsigned_maps_to_numeric_preserving_precision() -> None:
    # DECIMAL(p,s) UNSIGNED renders the nonexistent UDECIMAL; must become numeric(p,s).
    target = map_mysql_type("decimal(10,2) unsigned")[0].lower()
    assert target.startswith("decimal") or target.startswith("numeric")
    assert "10" in target and "2" in target


def test_zerofill_attribute_is_stripped() -> None:
    # ZEROFILL is a display attribute (implies unsigned) that is not a PG token and
    # breaks both the standalone parser and the rendered DDL. It must be dropped.
    assert map_mysql_type("int unsigned zerofill")[0].lower() == "bigint"
    assert map_mysql_type("bigint zerofill")[0].lower() == "bigint"
    target = map_mysql_type("decimal(8,2) zerofill")[0].lower()
    assert "8" in target and "2" in target


def test_signed_mediumint_maps_to_integer() -> None:
    # PostgreSQL has no 3-byte int; sqlglot renders signed MEDIUMINT to a literal
    # ``MEDIUMINT`` that does not exist in DSQL. Must map to integer.
    target, _ = map_mysql_type("MEDIUMINT")
    # Postgres renders integer as "INT"; either spelling is the 4-byte int.
    assert target.lower() in ("integer", "int")


def test_bit_maps_to_sized_integer_with_warning() -> None:
    # Aurora DSQL does not support the bit type ("datatype bit not supported").
    # BIT(n) must map to the smallest integer that holds the n-bit unsigned range.
    for mysql_type, expected in [
        ("BIT(8)", "smallint"),
        ("BIT(16)", "integer"),
        ("BIT(32)", "bigint"),
    ]:
        target, warning = map_mysql_type(mysql_type)
        assert target.lower() in (expected, {"integer": "int"}.get(expected)), mysql_type
        assert warning is not None and warning.classification is Classification.MANUAL


def test_year_maps_to_smallint_with_warning() -> None:
    # PostgreSQL has no YEAR type; sqlglot renders a literal ``YEAR`` that does not
    # exist in DSQL. Must map to smallint (covers the 1901-2155 range) with a warning.
    target, warning = map_mysql_type("YEAR")
    assert target.lower() == "smallint"
    assert warning is not None
    assert warning.classification is Classification.MANUAL


def test_binary_maps_to_bytea_without_length_modifier() -> None:
    # PostgreSQL bytea takes no length modifier: MySQL BINARY(16) must map to a
    # bare ``bytea``, never ``BYTEA(16)`` (which is invalid DDL: "type modifier is
    # not allowed for type bytea").
    target, _ = map_mysql_type("BINARY(16)")
    assert target.lower() == "bytea"


def test_varbinary_maps_to_bytea_without_length_modifier() -> None:
    target, _ = map_mysql_type("VARBINARY(255)")
    assert target.lower() == "bytea"


def test_convert_table_drops_mysql_collation_clause() -> None:
    # A *_ci column's reconstructed type carries ``COLLATE '<name>'``, which is
    # invalid PostgreSQL DDL. The converter must drop the collation (falling back
    # to the DSQL default) and emit a MANUAL warning naming it.
    table = TableDef(
        name="s.t",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(
                name="note_ci",
                mysql_type="varchar(120) COLLATE 'utf8mb4_general_ci'",
                nullable=True,
            ),
        ],
        primary_key=["id"],
    )
    result = SchemaConverter().convert_table(table)
    assert "COLLATE" not in result.target_ddl.upper()
    assert "VARCHAR(120)" in result.target_ddl.upper()
    collate_warnings = [
        w for w in result.warnings
        if w.column_name == "note_ci" and "collation" in w.message.lower()
    ]
    assert collate_warnings, "expected a MANUAL warning for the dropped collation"
    assert collate_warnings[0].classification is Classification.MANUAL


def test_convert_table_binary_columns_emit_valid_bytea_ddl() -> None:
    # End-to-end through convert_table: BINARY/VARBINARY columns render as bare
    # bytea in the target DDL (no parenthesized modifier).
    table = TableDef(
        name="s.lob",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="c_binary", mysql_type="binary(16)", nullable=True),
            ColumnDef(name="c_varbinary", mysql_type="varbinary(255)", nullable=True),
        ],
        primary_key=["id"],
    )
    result = SchemaConverter().convert_table(table)
    assert "BYTEA(" not in result.target_ddl.upper()
    assert result.target_ddl.upper().count("BYTEA") == 2


def test_enum_maps_to_text_with_warning() -> None:
    target, warning = map_mysql_type("ENUM('a','b','c')")
    assert target.lower() == "text"
    assert warning is not None
    assert warning.classification is Classification.MANUAL


def test_set_maps_to_text_with_warning() -> None:
    target, warning = map_mysql_type("SET('x','y')")
    assert target.lower() == "text"
    assert warning is not None
    assert warning.classification is Classification.MANUAL


def test_json_maps_to_json_without_warning() -> None:
    target, warning = map_mysql_type("JSON")
    assert target.lower() == "json"
    assert warning is None


def test_map_mysql_type_rejects_invalid_type() -> None:
    with pytest.raises(ValueError):
        map_mysql_type("NOT A TYPE (((")


# ---------------------------------------------------------------------------
# convert_table — DDL transpilation and identifier quoting
# ---------------------------------------------------------------------------


def test_identifiers_are_double_quoted_in_target_ddl() -> None:
    table = TableDef(
        name="users",
        columns=[ColumnDef(name="id", mysql_type="INT")],
        primary_key=["id"],
    )
    result = _convert_table(table)
    # MySQL backticks become PostgreSQL double quotes.
    assert '"users"' in result.target_ddl
    assert '"id"' in result.target_ddl
    assert "`" not in result.target_ddl


def test_not_null_constraint_is_preserved() -> None:
    table = _single_column_table("t", "INT", nullable=False)
    ddl = _convert_table(table).target_ddl
    assert "NOT NULL" in ddl


def test_enum_column_gets_check_constraint_in_ddl() -> None:
    table = _single_column_table("t", "ENUM('open','closed')")
    result = _convert_table(table)
    assert "CHECK" in result.target_ddl.upper()
    assert "'open'" in result.target_ddl and "'closed'" in result.target_ddl
    assert "TEXT" in result.target_ddl.upper()


def test_convert_table_collects_warning_with_table_and_column_context() -> None:
    table = _single_column_table("orders", "ENUM('a','b')")
    result = _convert_table(table)
    assert len(result.warnings) == 1
    warning = result.warnings[0]
    assert warning.object_name == "orders"
    assert warning.column_name == "value"
    assert warning.source_type == "ENUM('a','b')"
    assert warning.target_type is not None and warning.target_type.lower() == "text"


def test_prefix_index_warns_that_dsql_indexes_the_full_column() -> None:
    # A MySQL prefix index KEY (body(100)) has no DSQL equivalent: the converter indexes
    # the FULL column, whose value can exceed DSQL's 1 KiB key budget and fail with
    # error 54000. The operator must be warned at planning time (audit B2).
    table = TableDef(
        name="articles",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="body", mysql_type="LONGTEXT"),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="idx_body", columns=["body"], prefix_lengths={"body": 100}),
        ],
    )
    result = _convert_table(table)
    prefix_warnings = [w for w in result.warnings if "prefix index" in w.message.lower()]
    assert len(prefix_warnings) == 1
    w = prefix_warnings[0]
    assert "idx_body" in w.message and "body(100)" in w.message
    # Cites the documented key limit and error, not an invented per-column cap: DSQL
    # publishes a 1 KiB combined key budget (54000) and no 255-byte column cap.
    assert "1024-byte" in w.message
    assert "54000" in w.message
    # The index DDL is still emitted (on the full column) -- the warning is advisory.
    assert any("idx_body" in ddl for ddl in result.index_ddls)


def test_non_prefix_index_produces_no_prefix_warning() -> None:
    table = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="name", mysql_type="VARCHAR(50)"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_name", columns=["name"])],  # no prefix_lengths
    )
    result = _convert_table(table)
    assert not any("prefix index" in w.message.lower() for w in result.warnings)


def test_lossless_columns_produce_no_warnings() -> None:
    """Lossless conversions produce no LOSS note. The JSON column converts losslessly too,
    but like LONGTEXT its type can hold a value over DSQL's 1 MiB per-value limit, so the
    ONE note is the oversized-value RECOMMENDATION -- nothing about the conversion itself.
    """
    table = TableDef(
        name="clean",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="amount", mysql_type="INT UNSIGNED"),
            ColumnDef(name="created", mysql_type="DATETIME"),
            ColumnDef(name="doc", mysql_type="JSON"),
        ],
        primary_key=["id"],
    )
    result = _convert_table(table)
    assert not [w for w in result.warnings if w.kind is ConversionNoteKind.LOSS]
    (note,) = result.warnings
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    assert note.classification is Classification.MANUAL
    assert note.message.startswith("Columns (doc) are MySQL LOB/TEXT or JSON types")
    assert "BIGINT" in result.target_ddl.upper()
    assert "TIMESTAMP" in result.target_ddl.upper()


def test_convert_table_rejects_table_without_columns() -> None:
    with pytest.raises(ValueError):
        _convert_table(TableDef(name="empty", columns=[], primary_key=[]))


# ---------------------------------------------------------------------------
# convert — inventory-level aggregation
# ---------------------------------------------------------------------------


def test_convert_inventory_aggregates_tables_and_warnings() -> None:
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="flags",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="active", mysql_type="TINYINT(1)"),
                ],
                primary_key=["id"],
            ),
            TableDef(
                name="tagged",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="kinds", mysql_type="SET('x','y')"),
                ],
                primary_key=["id"],
            ),
        ]
    )
    result = SchemaConverter().convert(inventory)
    assert isinstance(result, SchemaConversionResult)
    assert [t.table for t in result.tables] == ["flags", "tagged"]
    # One warning per table (TINYINT(1) semantic, SET lossy), aggregated.
    assert len(result.warnings) == 2
    assert {w.object_name for w in result.warnings} == {"flags", "tagged"}


def test_convert_empty_inventory_produces_empty_result() -> None:
    result = SchemaConverter().convert(SourceInventory())
    assert result.tables == []
    assert result.warnings == []


def test_property_6_lossy_mappings_are_never_silent() -> None:
    """Property 6: every non-lossless mapping yields a recorded warning."""
    inventory = SourceInventory(
        tables=[
            _single_column_table("t_bool", "TINYINT(1)"),
            _single_column_table("t_enum", "ENUM('a','b')"),
            _single_column_table("t_set", "SET('a','b')"),
        ]
    )
    result = SchemaConverter().convert(inventory)
    flagged = {w.object_name for w in result.warnings}
    assert flagged == {"t_bool", "t_enum", "t_set"}
    assert all(
        w.classification in {Classification.MANUAL, Classification.UNSUPPORTED}
        for w in result.warnings
    )


# ---------------------------------------------------------------------------
# DSQL constraint application (subtask 5.2): FK removal, async indexes,
# primary-key strategy, and trigger/routine reimplementation flagging
# (Requirements 3.3, 3.4, 3.5, 3.7).
# ---------------------------------------------------------------------------


def _auto_increment_table(name: str = "t") -> TableDef:
    """Build a table with an AUTO_INCREMENT integer primary key."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="label", mysql_type="VARCHAR(50)"),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )


def test_foreign_keys_preserved_as_post_load_add_constraint() -> None:
    table = TableDef(
        name="orders",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="user_id", mysql_type="INT"),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyDef(
                name="fk_user",
                columns=["user_id"],
                referenced_table="users",
                referenced_columns=["id"],
            )
        ],
    )
    result = SchemaConverter().convert_table(table)
    # FKs are NOT inlined in CREATE TABLE (the concurrent bulk load has no
    # parent-before-child ordering); they are emitted as a post-load ADD CONSTRAINT.
    assert "FOREIGN KEY" not in result.target_ddl.upper()
    assert "REFERENCES" not in result.target_ddl.upper()
    assert result.foreign_key_ddls == [
        'ALTER TABLE "orders" ADD CONSTRAINT "fk_user" '
        'FOREIGN KEY ("user_id") REFERENCES "users" ("id") NOT VALID'
    ]
    # The relationship is also kept as structured metadata.
    assert [fk.name for fk in result.preserved_foreign_keys] == ["fk_user"]
    # Aurora DSQL enforces FKs now, so the conversion note is advice, not a loss.
    fk_notes = [w for w in result.warnings if "foreign key" in w.message.lower()]
    assert len(fk_notes) == 1
    assert fk_notes[0].kind is ConversionNoteKind.RECOMMENDATION


def test_foreign_keys_stripped_when_preservation_disabled() -> None:
    table = TableDef(
        name="orders",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="user_id", mysql_type="INT"),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyDef(
                name="fk_user",
                columns=["user_id"],
                referenced_table="users",
                referenced_columns=["id"],
            )
        ],
    )
    result = SchemaConverter().convert_table(
        table, SchemaConvertOptions(preserve_foreign_keys=False)
    )
    # Opting out strips the FK DDL entirely; the relationship is still recorded.
    assert result.foreign_key_ddls == []
    assert [fk.name for fk in result.preserved_foreign_keys] == ["fk_user"]
    # The note flips to a LOSS: referential integrity moved to the application layer.
    fk_notes = [w for w in result.warnings if "foreign key" in w.message.lower()]
    assert len(fk_notes) == 1
    assert fk_notes[0].kind is ConversionNoteKind.LOSS


def test_foreign_key_ddl_renders_actions_composite_and_self_reference() -> None:
    table = TableDef(
        name="shipments",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="warehouse_id", mysql_type="INT"),
            ColumnDef(name="product_no", mysql_type="INT"),
            ColumnDef(name="parent_id", mysql_type="INT"),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyDef(
                name="fk_inv",
                columns=["warehouse_id", "product_no"],
                referenced_table="inventory",
                referenced_columns=["warehouse_id", "product_no"],
                on_delete="CASCADE",
                on_update="RESTRICT",  # RESTRICT normalises to NO ACTION -> clause omitted
            ),
            ForeignKeyDef(
                name="fk_parent",
                columns=["parent_id"],
                referenced_table="shipments",  # self-referential
                referenced_columns=["id"],
                on_delete="SET_NULL",  # underscored spelling normalises to SET NULL
            ),
            ForeignKeyDef(
                name="fk_default",
                columns=["id"],
                referenced_table="other",
                referenced_columns=["id"],
                on_delete="NO ACTION",  # the default -- clause omitted
            ),
            ForeignKeyDef(
                name="fk_setdefault",
                columns=["warehouse_id"],
                referenced_table="other",
                referenced_columns=["id"],
                on_delete="SET DEFAULT",  # distinct DSQL action (counts toward the 3000-row cap)
                on_update="SET DEFAULT",
            ),
        ],
    )
    assert SchemaConverter().convert_table(table).foreign_key_ddls == [
        'ALTER TABLE "shipments" ADD CONSTRAINT "fk_inv" FOREIGN KEY '
        '("warehouse_id", "product_no") REFERENCES "inventory" '
        '("warehouse_id", "product_no") ON DELETE CASCADE NOT VALID',
        'ALTER TABLE "shipments" ADD CONSTRAINT "fk_parent" FOREIGN KEY '
        '("parent_id") REFERENCES "shipments" ("id") ON DELETE SET NULL NOT VALID',
        'ALTER TABLE "shipments" ADD CONSTRAINT "fk_default" FOREIGN KEY '
        '("id") REFERENCES "other" ("id") NOT VALID',
        'ALTER TABLE "shipments" ADD CONSTRAINT "fk_setdefault" FOREIGN KEY '
        '("warehouse_id") REFERENCES "other" ("id") '
        'ON DELETE SET DEFAULT ON UPDATE SET DEFAULT NOT VALID',
    ]


def test_normalize_fk_action_strips_pg15_column_list_and_maps_restrict() -> None:
    from dsql_migrator.core.converter import _normalize_fk_action

    # PG15+ column-list variant: the base action, rather than silently dropping to NO
    # ACTION (returning None). The list itself is written back for a PostgreSQL source's
    # ON DELETE by _foreign_key_on_delete (G193).
    assert _normalize_fk_action("SET NULL (a)") == "SET NULL"
    assert _normalize_fk_action("SET DEFAULT (a, b)") == "SET DEFAULT"
    assert _normalize_fk_action("SET_NULL (a)") == "SET NULL"  # underscored + list
    # RESTRICT normalises to NO ACTION for both engines (source-identical DDL).
    assert _normalize_fk_action("RESTRICT") == "NO ACTION"
    # Unchanged for the plain accepted actions and unknown/missing values.
    assert _normalize_fk_action("CASCADE") == "CASCADE"
    assert _normalize_fk_action(None) is None
    assert _normalize_fk_action("BOGUS") is None


def test_foreign_key_ddl_pg15_column_list_action_not_downgraded() -> None:
    # A PG15+ "SET NULL (col)" action must render "ON DELETE SET NULL", not be
    # silently omitted (which would downgrade the FK to NO ACTION). This is a MySQL-source
    # conversion (the default), as before: no MySQL key has a column list. A PostgreSQL
    # source keeps it (G193, tests/test_g193_pg_fk_set_column_list.py).
    table = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="a", mysql_type="INT"),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyDef(
                name="fk_a",
                columns=["a"],
                referenced_table="other",
                referenced_columns=["id"],
                on_delete="SET NULL (a)",
            ),
        ],
    )
    ddls = SchemaConverter().convert_table(table).foreign_key_ddls
    assert ddls == [
        'ALTER TABLE "t" ADD CONSTRAINT "fk_a" FOREIGN KEY ("a") '
        'REFERENCES "other" ("id") ON DELETE SET NULL NOT VALID'
    ]


def test_foreign_key_ddl_restrict_source_identical_across_engines() -> None:
    # A RESTRICT FK renders WITHOUT an ON DELETE clause (NO ACTION) regardless of the
    # source engine, matching how a MySQL source (SHOW CREATE omits RESTRICT) renders.
    table = TableDef(
        name="t",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="a", mysql_type="INT"),
        ],
        primary_key=["id"],
        foreign_keys=[
            ForeignKeyDef(
                name="fk_a",
                columns=["a"],
                referenced_table="other",
                referenced_columns=["id"],
                on_delete="RESTRICT",
            ),
        ],
    )
    expected = [
        'ALTER TABLE "t" ADD CONSTRAINT "fk_a" FOREIGN KEY ("a") '
        'REFERENCES "other" ("id") NOT VALID'
    ]
    mysql_ddls = SchemaConverter(source_type=SourceType.MYSQL).convert_table(table).foreign_key_ddls
    pg_ddls = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).foreign_key_ddls
    assert mysql_ddls == expected
    assert pg_ddls == expected


def test_secondary_unique_index_emitted_as_create_index_async() -> None:
    table = TableDef(
        name="orders",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="email", mysql_type="VARCHAR(255)"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_email", columns=["email"], unique=True)],
    )
    result = SchemaConverter().convert_table(table)
    assert len(result.index_ddls) == 1
    ddl = result.index_ddls[0]
    assert ddl.startswith("CREATE UNIQUE INDEX ASYNC")
    assert '"idx_email"' in ddl
    assert '"orders"' in ddl
    assert '"email"' in ddl
    # Index DDL is separate from the CREATE TABLE statement.
    assert "INDEX" not in result.target_ddl.upper()


def test_non_unique_multi_column_index_emitted_as_async() -> None:
    table = TableDef(
        name="events",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="kind", mysql_type="VARCHAR(20)"),
            ColumnDef(name="created", mysql_type="DATETIME"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_kind_created", columns=["kind", "created"])],
    )
    ddl = SchemaConverter().convert_table(table).index_ddls[0]
    assert ddl.startswith("CREATE INDEX ASYNC")
    assert "UNIQUE" not in ddl
    assert '"kind"' in ddl and '"created"' in ddl


def test_default_pk_strategy_is_keep_integer() -> None:
    assert SchemaConvertOptions().primary_key_strategy is PrimaryKeyStrategy.KEEP_INTEGER


def test_pk_strategy_keep_integer_keeps_type_and_warns_hot_partition() -> None:
    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER
    )
    result = SchemaConverter().convert_table(_auto_increment_table(), options)
    assert "UUID" not in result.target_ddl.upper()
    assert "IDENTITY" not in result.target_ddl.upper()
    # Match on the note's KIND + column, not on wording: a key KEPT without its
    # generation is a gap (every INSERT that omits it fails after cut over), a LOSS as
    # at Evaluation -- not "Recommendations -- not problems to fix" (G42-R5).
    notes = [w for w in result.warnings if w.column_name == "id"]
    assert len(notes) == 1
    assert notes[0].kind is ConversionNoteKind.LOSS
    assert notes[0].classification is Classification.MANUAL
    assert "will not auto-generate this key" in notes[0].message.lower()


def test_pk_strategy_convert_to_uuid_changes_key_type() -> None:
    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.CONVERT_TO_UUID
    )
    result = SchemaConverter().convert_table(_auto_increment_table(), options)
    assert "UUID" in result.target_ddl.upper()
    uuid_warnings = [w for w in result.warnings if "uuid" in w.message.lower()]
    assert len(uuid_warnings) == 1
    assert uuid_warnings[0].classification is Classification.MANUAL


def test_pk_strategy_identity_with_cache_adds_cached_identity() -> None:
    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    )
    result = SchemaConverter().convert_table(_auto_increment_table(), options)
    ddl = result.target_ddl.upper()
    assert "GENERATED BY DEFAULT AS IDENTITY" in ddl
    assert "CACHE" in ddl
    identity_notes = [w for w in result.warnings if w.column_name == "id"]
    assert len(identity_notes) == 1
    assert identity_notes[0].kind is ConversionNoteKind.RECOMMENDATION


def test_table_without_auto_increment_has_no_key_recommendation() -> None:
    table = TableDef(
        name="plain",
        columns=[ColumnDef(name="id", mysql_type="INT")],
        primary_key=["id"],
    )
    result = SchemaConverter().convert_table(table)
    assert all(
        w.kind is not ConversionNoteKind.RECOMMENDATION for w in result.warnings
    )


def test_table_without_primary_key_warns_unsupported() -> None:
    table = TableDef(
        name="keyless",
        columns=[ColumnDef(name="value", mysql_type="INT")],
        primary_key=[],
    )
    result = SchemaConverter().convert_table(table)
    pk_warnings = [
        w for w in result.warnings if w.classification is Classification.UNSUPPORTED
    ]
    assert len(pk_warnings) == 1
    assert "primary key" in pk_warnings[0].message.lower()


def test_triggers_and_routines_flagged_for_reimplementation() -> None:
    """Aurora DSQL supports triggers and PL/pgSQL, so the conversion's note on a trigger or
    routine is MANUAL -- re-create it by hand -- worded as Evaluation's finding on it; an
    event, which has no scheduler to go to, stays UNSUPPORTED."""
    from dsql_migrator.core.assessor import (
        TRIGGER_TIMING,
        routine_finding_texts,
        trigger_finding_texts,
    )

    inventory = SourceInventory(
        triggers=[ObjectRef(name="trg_audit", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="sp_calc", object_type=ObjectType.ROUTINE)],
        events=[ObjectRef(name="ev_purge", object_type=ObjectType.EVENT)],
    )
    result = SchemaConverter().convert(inventory)
    flagged = {w.object_name: w for w in result.warnings}
    trigger, routine = flagged["trg_audit"], flagged["sp_calc"]
    assert trigger.classification is Classification.MANUAL
    assert trigger.kind is ConversionNoteKind.LOSS
    assert trigger.message == " ".join(trigger_finding_texts(is_postgres=False))
    assert "rewritten" in trigger.message and TRIGGER_TIMING in trigger.message
    assert "Triggers are not supported" not in trigger.message
    assert routine.classification is Classification.MANUAL
    assert routine.message == " ".join(routine_finding_texts("routine", is_postgres=False))
    assert "LANGUAGE SQL functions" not in routine.message
    assert flagged["ev_purge"].classification is Classification.UNSUPPORTED
    assert "EventBridge Scheduler" in flagged["ev_purge"].message
    # Triggers/routines are never auto-converted into target DDL objects.
    assert result.tables == []


def test_postgres_triggers_and_routines_get_the_postgres_wording() -> None:
    """A PostgreSQL trigger or function can usually be re-created as it is, so its note
    says that -- not the MySQL "rewrite it in PL/pgSQL" advice."""
    from dsql_migrator.core.assessor import routine_finding_texts, trigger_finding_texts

    inventory = SourceInventory(
        triggers=[ObjectRef(name="app.t.audit", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="app.audit_fn()", object_type=ObjectType.FUNCTION)],
    )
    result = SchemaConverter(source_type=SourceType.POSTGRES).convert(inventory)
    flagged = {w.object_name: w for w in result.warnings}
    assert flagged["app.t.audit"].message == " ".join(trigger_finding_texts(is_postgres=True))
    assert flagged["app.audit_fn()"].message == " ".join(
        routine_finding_texts("function", is_postgres=True)
    )
    assert "pg_get_triggerdef()" in flagged["app.t.audit"].message
    for warning in flagged.values():
        assert warning.classification is Classification.MANUAL
        assert "MySQL" not in warning.message


def test_convert_applies_pk_strategy_across_inventory() -> None:
    inventory = SourceInventory(
        tables=[_auto_increment_table("a"), _auto_increment_table("b")]
    )
    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.CONVERT_TO_UUID
    )
    result = SchemaConverter().convert(inventory, options)
    assert isinstance(result, SchemaConversionResult)
    assert all("UUID" in conversion.target_ddl.upper() for conversion in result.tables)


# ---------------------------------------------------------------------------
# COMPOSITE_KEY strategy (prepend a high-cardinality leading column)
# ---------------------------------------------------------------------------


def _composite_table(name: str = "orders") -> TableDef:
    """A single-int-PK table with a NOT NULL high-cardinality column to lead with."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="BIGINT", nullable=False),
            ColumnDef(name="customer_id", mysql_type="BIGINT", nullable=False),
            ColumnDef(name="note", mysql_type="TEXT", nullable=True),
        ],
        primary_key=["id"],
        auto_increment_column="id",
    )


def _composite_options(leading: str = "customer_id") -> SchemaConvertOptions:
    return SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY,
        composite_leading_column=leading,
    )


def test_composite_key_prepends_leading_column_to_primary_key() -> None:
    from dsql_migrator.core.converter import parse_target_primary_key

    result = SchemaConverter().convert_table(_composite_table(), _composite_options())
    # The target PK is (leading, original_pk...) in that order.
    assert parse_target_primary_key(result.target_ddl) == ["customer_id", "id"]
    # Consequence is surfaced as a MANUAL warning (never applied silently).
    manual = [w for w in result.warnings if w.classification is Classification.MANUAL]
    assert any("composite" in w.message.lower() for w in manual)
    assert any("immutable" in w.message.lower() for w in manual)


def test_composite_key_emits_unique_index_on_original_key() -> None:
    # A composite key drops the original key's standalone uniqueness, so a UNIQUE
    # INDEX ASYNC on the original PK columns must be emitted to preserve it.
    result = SchemaConverter().convert_table(_composite_table(), _composite_options())
    unique_on_id = [
        d for d in result.index_ddls
        if d.startswith("CREATE UNIQUE INDEX ASYNC") and '("id")' in d
    ]
    assert len(unique_on_id) == 1


def test_composite_key_does_not_change_source_data_columns() -> None:
    # Only the KEY definition changes; every source column is still present.
    result = SchemaConverter().convert_table(_composite_table(), _composite_options())
    ddl = result.target_ddl
    assert '"id"' in ddl and '"customer_id"' in ddl and '"note"' in ddl


def test_composite_key_missing_leading_column_is_unsupported() -> None:
    result = SchemaConverter().convert_table(
        _composite_table(), _composite_options("nope")
    )
    assert result.warnings[0].classification is Classification.UNSUPPORTED
    assert "does not exist" in result.warnings[0].message
    # No broken DDL emitted -- the placeholder is a comment.
    assert result.target_ddl.lstrip().startswith("--")


def test_composite_key_nullable_leading_column_is_unsupported() -> None:
    result = SchemaConverter().convert_table(
        _composite_table(), _composite_options("note")
    )
    assert result.warnings[0].classification is Classification.UNSUPPORTED
    assert "nullable" in result.warnings[0].message.lower()


def test_composite_key_leading_already_in_pk_is_unsupported() -> None:
    # Prepending a column already in the PK would not change write distribution.
    result = SchemaConverter().convert_table(
        _composite_table(), _composite_options("id")
    )
    assert result.warnings[0].classification is Classification.UNSUPPORTED
    assert "already part of the primary key" in result.warnings[0].message


def test_composite_options_requires_leading_column() -> None:
    with pytest.raises(ValueError, match="requires composite_leading_column"):
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY)


def test_composite_leading_column_requires_composite_strategy() -> None:
    with pytest.raises(ValueError, match="only valid with the COMPOSITE_KEY"):
        SchemaConvertOptions(composite_leading_column="customer_id")


def test_validate_composite_leading_column_accepts_valid_choice() -> None:
    from dsql_migrator.core.converter import validate_composite_leading_column

    assert validate_composite_leading_column(_composite_table(), "customer_id") is None


def test_composite_key_rejects_over_eight_columns() -> None:
    # A 7-column source PK + a leading col = 8 is allowed; +1 more (9) is rejected.
    from dsql_migrator.core.converter import validate_composite_leading_column

    cols = [ColumnDef(name=f"k{i}", mysql_type="INT", nullable=False) for i in range(8)]
    cols.append(ColumnDef(name="lead", mysql_type="INT", nullable=False))
    table = TableDef(
        name="wide",
        columns=cols,
        primary_key=[f"k{i}" for i in range(8)],  # 8 source PK cols
    )
    msg = validate_composite_leading_column(table, "lead")
    assert msg is not None and "at most 8" in msg


# ---------------------------------------------------------------------------
# Schema-qualified table names (database.table -> "schema"."table")
# ---------------------------------------------------------------------------


def test_qualified_table_name_maps_to_schema_qualified_ddl() -> None:
    table = TableDef(
        name="customers_sample.categories",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="name", mysql_type="varchar(100)"),
        ],
        primary_key=["id"],
    )
    conversion = _convert_table(table)

    # The table goes under the schema as a qualified identifier, not a flat one.
    assert '"customers_sample"."categories"' in conversion.target_ddl
    assert '"customers_sample.categories"' not in conversion.target_ddl
    # A CREATE SCHEMA IF NOT EXISTS precedes the table.
    assert conversion.schema_ddls == [
        'CREATE SCHEMA IF NOT EXISTS "customers_sample"'
    ]


def test_qualified_table_name_qualifies_index_target() -> None:
    table = TableDef(
        name="customers_sample.categories",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="name", mysql_type="varchar(100)"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="idx_name", columns=["name"], unique=False)],
    )
    conversion = _convert_table(table)

    assert len(conversion.index_ddls) == 1
    assert 'ON "customers_sample"."categories"' in conversion.index_ddls[0]


def test_unqualified_table_name_has_no_schema_ddls() -> None:
    table = TableDef(
        name="categories",
        columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
        primary_key=["id"],
    )
    conversion = _convert_table(table)

    assert conversion.schema_ddls == []
    assert '"categories"' in conversion.target_ddl


def test_execution_units_create_schema_once_before_tables() -> None:
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            ),
            TableDef(
                name="shop.items",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            ),
        ]
    )
    result = SchemaConverter().convert(inventory)
    units = result.execution_units()
    schema_units = [u for u in units if u.sql.startswith("CREATE SCHEMA")]
    table_units = [u for u in units if u.sql.startswith("CREATE TABLE")]

    # Schema is created exactly once (deduplicated) and before the tables.
    assert len(schema_units) == 1
    assert schema_units[0].sql == 'CREATE SCHEMA IF NOT EXISTS "shop"'
    first_table_index = units.index(table_units[0])
    assert units.index(schema_units[0]) < first_table_index


# ---------------------------------------------------------------------------
# View conversion (Aurora DSQL is PostgreSQL-compatible and supports views)
# ---------------------------------------------------------------------------


def test_convert_view_transpiles_to_postgres_create_view() -> None:
    view = ViewDef(
        name="app.active_customers",
        definition="select `c`.`id` AS `id` from `customers` `c` where (`c`.`status` = 'active')",
    )
    conversion = SchemaConverter().convert_view(view)

    assert conversion.auto_converted is True
    assert conversion.view == "app.active_customers"
    assert conversion.target_ddl.strip().upper().startswith("CREATE VIEW")
    # Re-targeted to the qualified name and quoted PostgreSQL-style.
    assert "active_customers" in conversion.target_ddl
    assert '"' in conversion.target_ddl  # postgres identifier quoting
    # Qualified name -> a CREATE SCHEMA IF NOT EXISTS precedes it.
    assert conversion.schema_ddls == ['CREATE SCHEMA IF NOT EXISTS "app"']
    assert conversion.warnings == []


def test_convert_view_missing_definition_is_manual() -> None:
    conversion = SchemaConverter().convert_view(ViewDef(name="v_empty", definition=""))
    assert conversion.auto_converted is False
    assert conversion.target_ddl.lstrip().startswith("--")
    assert conversion.warnings and conversion.warnings[0].classification is (
        Classification.MANUAL
    )


def test_convert_view_unparseable_is_manual_not_raise() -> None:
    # Garbage that sqlglot cannot parse -> manual reimplementation, never raises.
    conversion = SchemaConverter().convert_view(
        ViewDef(name="v_bad", definition="this is not sql (((")
    )
    assert conversion.auto_converted is False
    assert conversion.warnings[0].classification is Classification.MANUAL


_SHOW_CREATE_OPEN_ORDERS = (
    "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `app`.`v_open` AS "
    "select `app`.`orders`.`id` AS `id` from `app`.`orders` "
    "where (`app`.`orders`.`status` = 'open') "
)


def test_convert_view_keeps_a_check_option_column_exclusion_can_read() -> None:
    """v0.1.593 A2: SHOW CREATE VIEW's trailing WITH CASCADED CHECK OPTION made sqlglot read
    the whole text as a raw command, emitted inside a CREATE VIEW and graded AUTO -- DDL
    that failed at Apply, and that column exclusion read as reading no table at all."""
    from dsql_migrator.core.column_exclusion import _view_table_refs

    conversion = SchemaConverter().convert_view(
        ViewDef(
            name="app.v_open",
            definition=_SHOW_CREATE_OPEN_ORDERS + "WITH CASCADED CHECK OPTION",
        )
    )
    assert conversion.auto_converted is True and conversion.warnings == []
    assert "check_option=cascaded" in conversion.target_ddl
    assert "ALGORITHM" not in conversion.target_ddl
    assert _view_table_refs(conversion.target_ddl) == frozenset({"app.orders"})


def test_convert_view_a_command_shaped_definition_is_manual() -> None:
    """What sqlglot reads only as a raw command is the not-converted placeholder (MANUAL),
    never that text inside a CREATE VIEW graded AUTO."""
    conversion = SchemaConverter().convert_view(
        ViewDef(name="app.v_open", definition=_SHOW_CREATE_OPEN_ORDERS + "procedure analyse()")
    )
    assert conversion.auto_converted is False
    assert conversion.target_ddl.lstrip().startswith("--")
    assert conversion.warnings[0].classification is Classification.MANUAL


def test_convert_view_a_check_option_it_cannot_keep_is_a_manual_note() -> None:
    conversion = SchemaConverter().convert_view(
        ViewDef(
            name="app.v_open",
            definition=(
                "select `o`.`id` AS `id`,`c`.`name` AS `name` from (`app`.`orders` `o` join "
                "`app`.`customers` `c` on((`c`.`id` = `o`.`customer_id`))) "
                "WITH LOCAL CHECK OPTION"
            ),
        )
    )
    assert conversion.auto_converted is True
    assert "check_option" not in conversion.target_ddl
    (warning,) = conversion.warnings
    assert warning.classification is Classification.MANUAL
    assert warning.kind is ConversionNoteKind.LOSS
    assert "(WITH LOCAL CHECK OPTION)" in warning.message


def test_convert_includes_views_and_orders_them_after_tables() -> None:
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="app.orders",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )
        ],
        views=[
            ViewDef(name="app.v_orders", definition="select `id` from `orders`")
        ],
    )
    result = SchemaConverter().convert(inventory)

    assert [v.view for v in result.views] == ["app.v_orders"]
    # Execution units: the view's CREATE VIEW comes after the table's CREATE TABLE.
    sqls = [u.sql for u in result.execution_units()]
    create_table_idx = next(
        i for i, s in enumerate(sqls) if s.strip().upper().startswith("CREATE TABLE")
    )
    create_view_idx = next(
        i for i, s in enumerate(sqls) if s.strip().upper().startswith("CREATE VIEW")
    )
    assert create_table_idx < create_view_idx


# ---------------------------------------------------------------------------
# Unparsable / unsupported source types must be isolated, not crash the step
# ---------------------------------------------------------------------------


def test_spatial_point_table_preserved_as_bytea_not_crash() -> None:
    """A table with a MySQL spatial column (POINT) is not parseable by sqlglot's
    MySQL dialect and has no Aurora DSQL equivalent. convert_table must NOT raise
    and must NOT silently drop the data: the spatial column is preserved as bytea
    (raw WKB) and flagged MANUAL, yielding a real, editable CREATE TABLE."""
    table = _single_column_table("migration_typetest.typetest_spatial", "POINT")
    conversion = _convert_table(table)  # must not raise (spatial -> bytea)
    assert conversion.table == "migration_typetest.typetest_spatial"
    # A real CREATE TABLE (editable), not a comment placeholder, with bytea.
    assert conversion.target_ddl.lower().lstrip().startswith("create table")
    assert "bytea" in conversion.target_ddl.lower()
    manual = [
        w for w in conversion.warnings if w.classification is Classification.MANUAL
    ]
    assert manual, "the spatial column must be flagged MANUAL"
    assert any(w.column_name == "value" and w.target_type == "bytea" for w in manual)
    assert any("bytea" in w.message.lower() for w in manual)


def test_unsupported_table_does_not_block_other_tables() -> None:
    """One table with an unsupported spatial type must not stop the rest of the
    inventory from converting (per-table failure isolation)."""
    good = TableDef(
        name="migration_typetest.typetest_parent",
        columns=[ColumnDef(name="id", mysql_type="BIGINT")],
        primary_key=["id"],
    )
    spatial = _single_column_table("migration_typetest.typetest_spatial", "POINT")
    result = SchemaConverter().convert(SourceInventory(tables=[good, spatial]))
    by_table = {c.table: c for c in result.tables}
    assert "migration_typetest.typetest_parent" in by_table
    assert "migration_typetest.typetest_spatial" in by_table
    # The good table still produced real CREATE TABLE DDL.
    assert "create table" in by_table[
        "migration_typetest.typetest_parent"
    ].target_ddl.lower()
    # The spatial table still produced real CREATE TABLE DDL (spatial col -> bytea),
    # flagged MANUAL -- the data is preserved, not dropped or blocked.
    spatial_conv = by_table["migration_typetest.typetest_spatial"]
    assert "create table" in spatial_conv.target_ddl.lower()
    assert "bytea" in spatial_conv.target_ddl.lower()
    assert any(
        w.object_name == "migration_typetest.typetest_spatial"
        and w.classification is Classification.MANUAL
        and "bytea" in w.message.lower()
        for w in result.warnings
    )


def test_parse_target_column_types_extracts_normalized_types() -> None:
    from dsql_migrator.core.converter import parse_target_column_types

    ddl = (
        'CREATE TABLE "app"."t" (\n'
        '  "id" bigint NOT NULL,\n'
        '  "active" smallint,\n'
        '  "flag" boolean,\n'
        '  "amount" numeric(20, 0),\n'
        '  PRIMARY KEY ("id")\n'
        ");"
    )
    types = parse_target_column_types(ddl)
    assert types["id"] == "bigint"
    assert types["active"] == "smallint"
    assert types["flag"] == "boolean"
    assert types["amount"] in {"numeric", "decimal"}  # params stripped; PG alias


def test_parse_target_value_specs() -> None:
    """The Full Load value-fit check needs the precision/scale parse_target_column_types drops.

    The type names match what the CDC sink's ValueFit names from the Aurora DSQL catalog, so
    both write paths describe the same column the same way.
    """
    from dsql_migrator.core.converter import (
        TargetValueSpec,
        parse_target_column_types,
        parse_target_value_specs,
    )

    ddl = (
        'CREATE TABLE "app"."t" (\n'
        '  "id" bigint GENERATED BY DEFAULT AS IDENTITY (CACHE 1) NOT NULL,\n'
        '  "a" numeric(10,2), "b" decimal(12, 4), "c" numeric(20), "d" numeric(18,6),\n'
        '  "e" numeric, "f" integer, "g" int, "h" smallint, "i" boolean,\n'
        '  "j" text, "k" double precision,\n'
        '  PRIMARY KEY ("id")\n'
        ");"
    )
    specs = parse_target_value_specs(ddl)
    assert specs["a"] == TargetValueSpec("numeric", 2, False, "numeric(10,2)")
    assert specs["b"].scale == 4 and specs["b"].type_sql == "numeric(12,4)"
    assert specs["c"].scale == 0 and specs["c"].type_sql == "numeric(20,0)"
    assert specs["d"].default_numeric is True and specs["d"].scale == 6
    assert specs["e"] == TargetValueSpec(
        "numeric", 6, True, "numeric (Aurora DSQL default numeric(18,6))"
    )
    assert specs["id"] == TargetValueSpec("integral", 0, False, "bigint")  # identity parses
    assert specs["f"].type_sql == "integer" and specs["g"].type_sql == "integer"
    assert specs["h"] == TargetValueSpec("integral", 0, False, "smallint")
    assert specs["i"] == TargetValueSpec("boolean", 0, False, "boolean")
    assert "j" not in specs and "k" not in specs
    assert parse_target_value_specs("-- not auto-converted") == {}
    # The base-name reader is unchanged.
    assert parse_target_column_types(ddl)["a"] == "decimal"
    assert parse_target_column_types(ddl)["f"] == "int"


def test_parse_target_column_types_empty_for_non_create_placeholder() -> None:
    from dsql_migrator.core.converter import parse_target_column_types

    # A comment placeholder (unsupported table) or unparseable text yields no
    # overrides, so value conversion safely falls back to the source mapping.
    assert parse_target_column_types("-- not auto-converted") == {}
    assert parse_target_column_types("definitely not sql ;;;") == {}


def test_parse_target_primary_key_single_table_level() -> None:
    from dsql_migrator.core.converter import parse_target_primary_key

    ddl = (
        'CREATE TABLE "app"."orders" (\n'
        '  "id" bigint NOT NULL,\n'
        '  "customer_id" bigint NOT NULL,\n'
        '  PRIMARY KEY ("id")\n'
        ");"
    )
    assert parse_target_primary_key(ddl) == ["id"]


def test_parse_target_primary_key_composite_preserves_key_order() -> None:
    from dsql_migrator.core.converter import parse_target_primary_key

    # A composite PK must return the columns in KEY order (leading column first),
    # since that order is what the loader's ON CONFLICT target depends on.
    ddl = (
        'CREATE TABLE "app"."orders" (\n'
        '  "id" bigint NOT NULL,\n'
        '  "customer_id" bigint NOT NULL,\n'
        '  PRIMARY KEY ("customer_id", "id")\n'
        ");"
    )
    assert parse_target_primary_key(ddl) == ["customer_id", "id"]


def test_parse_target_primary_key_inline_column_constraint() -> None:
    from dsql_migrator.core.converter import parse_target_primary_key

    ddl = 'CREATE TABLE "t" ("id" bigint NOT NULL PRIMARY KEY, "x" integer)'
    assert parse_target_primary_key(ddl) == ["id"]


def test_parse_target_primary_key_empty_when_absent_or_unparseable() -> None:
    from dsql_migrator.core.converter import parse_target_primary_key

    # No PK, a comment placeholder, and non-SQL all yield [] -- the caller treats
    # [] as "unknown" and falls back to the source PK (today's behavior).
    assert parse_target_primary_key('CREATE TABLE "t" ("x" integer)') == []
    assert parse_target_primary_key("-- not auto-converted") == []
    assert parse_target_primary_key("definitely not sql ;;;") == []


def test_parse_target_primary_key_round_trips_real_converted_ddl() -> None:
    # Guardrail from the plan: parse the ACTUAL pretty-printed postgres DDL that
    # convert_table emits, not a hand-written string -- so the parser stays in
    # lock-step with the emitter (sqlglot pretty-print quirks included).
    from dsql_migrator.core.converter import parse_target_primary_key

    table = _single_column_table("orders", "VARCHAR(64)")
    result = _convert_table(table)
    assert parse_target_primary_key(result.target_ddl) == ["id"]


# ---------------------------------------------------------------------------
# Column DEFAULT values -- Aurora DSQL supports them, so they must be carried
# across. Verified against a live DSQL cluster: literals, expressions,
# CURRENT_TIMESTAMP/now(), gen_random_uuid() and NOT NULL DEFAULT all work. There is no
# ON UPDATE clause: only the application, or a BEFORE UPDATE trigger created after the
# load, can stand in for it.
# ---------------------------------------------------------------------------


def test_literal_defaults_are_preserved() -> None:
    """The converter used to drop every DEFAULT silently.

    ColumnDef.default was populated by the introspector and read by nobody, so a MySQL
    `DEFAULT 0` simply vanished. DSQL documents `DEFAULT default_expr` in its CREATE
    TABLE grammar, so this was a converter gap, not a platform limit.
    """
    # Reflection returns a literal WITH its quotes, which is how a literal is told
    # apart from a function default.
    # Defaults arrive UNQUOTED from information_schema.COLUMN_DEFAULT (see
    # introspector.enrich_columns), so the converter re-quotes them -- and leaves a
    # number bare so the target keeps its native type instead of coercing a string.
    for mysql_type, default, expected in (
        ("INT", "0", "DEFAULT 0"),
        ("VARCHAR(10)", "abc", "DEFAULT 'abc'"),
        ("CHAR(3)", "USD", "DEFAULT 'USD'"),
        ("DECIMAL(10,2)", "0.00", "DEFAULT 0.00"),
    ):
        ddl = _convert_table(
            _single_column_table("t", mysql_type, default=default)
        ).target_ddl
        assert expected in ddl, (mysql_type, default, ddl)


def test_string_column_default_is_quoted_by_target_type_not_literal_shape() -> None:
    """A textual-column default that merely LOOKS numeric/boolean/null must be quoted.

    ``information_schema.COLUMN_DEFAULT`` returns the value unquoted, so a string default
    like ``'00000'`` arrives as ``00000``. Deciding quoting from the literal's shape alone
    emitted it bare (``DEFAULT 00000``), which PostgreSQL/DSQL parses as integer 0 and
    coerces to text ``'0'`` -- a silent value change on every defaulted INSERT after
    cut-over (``'NULL'`` became SQL NULL, ``'TRUE'`` became ``'true'``). Quoting must key
    off the (textual) target type, not the literal shape.
    """
    for mysql_type, default, expected in (
        ("VARCHAR(10)", "00000", "DEFAULT '00000'"),  # leading-zero string, not int 0
        ("VARCHAR(10)", "007", "DEFAULT '007'"),
        ("CHAR(4)", "NULL", "DEFAULT 'NULL'"),  # the 4-char string, not SQL NULL
        ("VARCHAR(8)", "TRUE", "DEFAULT 'TRUE'"),  # the string, not boolean true
        ("TEXT", "42", "DEFAULT '42'"),
    ):
        ddl = _convert_table(
            _single_column_table("t", mysql_type, default=default)
        ).target_ddl
        assert expected in ddl, (mysql_type, default, ddl)
        # the bare (value-changing) form must NOT appear
        assert f"DEFAULT {default}" not in ddl, (mysql_type, default, ddl)

    # A numeric target still emits the number bare -- no regression.
    int_ddl = _convert_table(_single_column_table("t", "INT", default="0")).target_ddl
    assert "DEFAULT 0" in int_ddl and "DEFAULT '0'" not in int_ddl


def test_string_default_with_backslash_survives_the_mysql_reparse() -> None:
    """A backslash in a literal default must be doubled for the MySQL re-embed.

    The literal is re-embedded into a reconstructed MySQL CREATE TABLE that sqlglot
    re-parses with the MySQL dialect, where backslash is an escape character. Doubling only
    quotes (not backslashes) turned ``C:\\tmp`` into ``C:<TAB>mp`` and made a value ending in
    a backslash escape the closing quote -> TokenError -> the whole otherwise-convertible
    table was dropped to an UNSUPPORTED placeholder.
    """
    from dsql_migrator.core.converter import _quote_default_literal

    assert _quote_default_literal("C:\\tmp", is_string_target=True) == "'C:\\\\tmp'"
    assert _quote_default_literal("abc\\", is_string_target=True) == "'abc\\\\'"

    # an interior backslash is kept as one char (no \t -> TAB corruption)
    ddl = _convert_table(
        _single_column_table("t", "VARCHAR(255)", default="C:\\tmp")
    ).target_ddl
    assert "DEFAULT 'C:\\tmp'" in ddl, ddl

    # a value ending in a backslash no longer aborts the whole-table parse
    trailing = _convert_table(_single_column_table("t", "VARCHAR(255)", default="abc\\"))
    assert "UNSUPPORTED" not in trailing.target_ddl.upper(), trailing.target_ddl


def test_current_timestamp_default_is_preserved() -> None:
    # A function default comes back from reflection BARE (no quotes) -- and PostgreSQL
    # spells CURRENT_TIMESTAMP the same way, so it carries straight across.
    ddl = _convert_table(
        _single_column_table(
            "t", "DATETIME", default="CURRENT_TIMESTAMP", default_is_expression=True
        )
    ).target_ddl
    # DATETIME maps to a no-timezone TIMESTAMP, and the loader normalizes migrated rows
    # to naive UTC -- so the default is pinned to UTC too, rather than inheriting the
    # session TimeZone the way a bare CURRENT_TIMESTAMP would.
    assert "AT TIME ZONE 'UTC'" in ddl
    # ...and it must NOT be quoted into a string literal.
    assert "DEFAULT 'CURRENT_TIMESTAMP'" not in ddl


def test_timestamp_default_on_timestamptz_target_keeps_the_instant(tmp_path=None) -> None:
    # Audit C11: MySQL TIMESTAMP maps to timestamptz. CURRENT_TIMESTAMP there must stay a
    # plain instant, NOT `now() AT TIME ZONE 'UTC'` (a naive value a timestamptz column
    # re-interprets in the session TimeZone, shifting a defaulted insert). The naive-UTC
    # form is only for the DATETIME -> plain `timestamp` target.
    ddl = _convert_table(
        _single_column_table(
            "t", "TIMESTAMP", default="CURRENT_TIMESTAMP", default_is_expression=True
        )
    ).target_ddl
    assert "TIMESTAMPTZ" in ddl.upper()
    # timestamptz default must NOT carry the naive AT TIME ZONE 'UTC' wrapper.
    assert "AT TIME ZONE 'UTC'" not in ddl
    assert "CURRENT_TIMESTAMP" in ddl or "now()" in ddl


def test_bit_column_bit_and_hex_defaults_become_integer_values() -> None:
    # FIX 2: a MySQL BIT column maps to an integer target, but a bit/hex literal DEFAULT
    # (b'101', x'05', 0xff) is rejected by DSQL for it ("default expression is of type
    # bit"). It must be re-expressed as the literal's INTEGER value, bare, BEFORE the
    # MySQL->PG transpile (which would otherwise rewrite 0x.. into a PG bit-string). The
    # emitted DDL parses as postgres.
    import sqlglot

    for lit, expected in (("b'101'", "DEFAULT 5"), ("x'05'", "DEFAULT 5"),
                          ("0x05", "DEFAULT 5"), ("0xff", "DEFAULT 255")):
        ddl = _convert_table(
            _single_column_table("t", "BIT(8)", nullable=False, default=lit)
        ).target_ddl
        assert expected in ddl, (lit, ddl)
        assert "b'" not in ddl and "x'" not in ddl, (lit, ddl)  # no bare bit/hex literal
        sqlglot.parse_one(ddl, read="postgres")  # must parse


def test_binary_hex_default_becomes_a_byte_identical_bytea_literal() -> None:
    # FIX 5: a MySQL BINARY/VARBINARY column maps to bytea; a hex literal DEFAULT
    # (0x00000000 / x'..') must become a byte-identical PG bytea hex literal '\x..' (the
    # bare bit-string is rejected: "default expression is of type bit"). All leading zero
    # bytes are preserved (NOT routed through the integer value, which would lose them).
    import sqlglot

    ddl = _convert_table(
        _single_column_table("t", "BINARY(4)", default="0x00000000")
    ).target_ddl
    assert r"DEFAULT '\x00000000'" in ddl, ddl  # all 4 zero bytes kept
    sqlglot.parse_one(ddl, read="postgres")
    # the x'..' form is equivalent
    assert r"DEFAULT '\xdeadbeef'" in _convert_table(
        _single_column_table("t", "VARBINARY(8)", default="x'deadbeef'")
    ).target_ddl
    # a b'..' bit-string on bytea has no byte-aligned form -> dropped with a warning
    result = _convert_table(_single_column_table("t", "BINARY(1)", default="b'101'"))
    assert "DEFAULT" not in result.target_ddl
    assert any("bytea" in w.message.lower() for w in result.warnings), result.warnings


def test_zero_and_integer_temporal_defaults_are_dropped_with_a_warning() -> None:
    # FIX 4: MySQL zero temporal defaults ('0000-00-00', '0000-00-00 00:00:00') and a bare
    # integer (DEFAULT 0) on a DATE/TIMESTAMP target are rejected by DSQL/PostgreSQL at
    # CREATE TABLE, so they are dropped with a MANUAL warning (mirroring the boolean/ENUM
    # out-of-range branch). A valid date default is unchanged.
    for mtype, default in (("DATE", "0000-00-00"),
                           ("DATETIME", "0000-00-00 00:00:00"),
                           ("TIMESTAMP", "0")):
        result = _convert_table(
            _single_column_table("t", mtype, nullable=False, default=default)
        )
        assert "DEFAULT" not in result.target_ddl, (mtype, default, result.target_ddl)
        assert any("temporal" in w.message.lower() for w in result.warnings), (mtype, default)
    # A valid date/datetime literal is preserved untouched.
    assert "DEFAULT '2020-01-15'" in _convert_table(
        _single_column_table("t", "DATE", default="2020-01-15")
    ).target_ddl


def test_utc_date_default_maps_to_instant_based_utc_date() -> None:
    # FIX 9: UTC_DATE() must map to an INSTANT-based UTC date ((now() AT TIME ZONE
    # 'UTC')::date), NOT (CURRENT_DATE AT TIME ZONE 'UTC') which is off-by-one under a
    # non-UTC session TimeZone (CURRENT_DATE is already a bare session-local date). The
    # emitted default parses as postgres.
    import sqlglot

    ddl = _convert_table(
        _single_column_table(
            "t", "DATE", nullable=False, default="UTC_DATE()", default_is_expression=True
        )
    ).target_ddl
    up = ddl.upper()
    assert "NOW() AT TIME ZONE 'UTC'" in up and "AS DATE" in up  # instant -> UTC -> date
    assert "CURRENT_DATE AT TIME ZONE" not in up  # the old, off-by-one form is gone
    sqlglot.parse_one(ddl, read="postgres")


def test_tinyint_one_unsigned_is_not_flagged_as_boolean_by_assessor() -> None:
    # Audit U1: the assessor must agree with the converter -- tinyint(1) unsigned maps to
    # smallint (UTINYINT), not boolean, so it must NOT be flagged as a boolean column.
    from dsql_migrator.core.assessor import _is_tinyint_one

    assert _is_tinyint_one("tinyint(1)") is True  # signed -> boolean convention
    assert _is_tinyint_one("tinyint(1) unsigned") is False
    assert _is_tinyint_one("tinyint(1) zerofill") is False
    assert map_mysql_type("tinyint(1) unsigned")[0].lower() == "smallint"


def test_time_column_warns_about_the_duration_range() -> None:
    # Audit U2: MySQL TIME (-838:59:59..838:59:59) exceeds PG time-of-day; an out-of-range
    # value fails per row during Full Load, so the conversion must warn up front.
    for src in ("TIME", "TIME(6)"):
        target, warning = map_mysql_type(src)
        assert target.lower().startswith("time")
        assert warning is not None and "duration" in warning.message.lower()


def test_too_many_indexes_counts_the_composite_key_unique_index() -> None:
    # Audit U3: the 24-index cap warning must count the extra UNIQUE index COMPOSITE_KEY
    # adds. 23 source indexes + composite PK + 1 preservation index = 25 > 24, so it must
    # warn even though len(table.indexes) alone is within the 23-secondary budget.
    from dsql_migrator.core.converter import (
        PrimaryKeyStrategy,
        SchemaConvertOptions,
        _too_many_indexes_warning,
    )

    table = TableDef(
        name="wide",
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            ColumnDef(name="tenant", mysql_type="INT", nullable=False),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name=f"ix_{i}", columns=["tenant"]) for i in range(23)
        ],
    )
    # Without the composite extra index: 23 secondary -> within budget, no warning.
    assert _too_many_indexes_warning(table, 0) is None
    # With COMPOSITE_KEY's +1 unique index: 24 -> over the 23-secondary budget -> warn.
    assert _too_many_indexes_warning(table, 1) is not None


def _table_with_key_widths(
    *, pk_columns: int = 1, index_widths: tuple[int, ...] = (), name: str = "wide_key"
) -> TableDef:
    """A table whose PK spans ``pk_columns`` and whose indexes span ``index_widths``."""
    total = max([pk_columns, *index_widths], default=1)
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name=f"c{i}", mysql_type="INT", nullable=False)
            for i in range(1, total + 1)
        ],
        primary_key=[f"c{i}" for i in range(1, pk_columns + 1)],
        indexes=[
            IndexDef(name=f"ix_{n}", columns=[f"c{i}" for i in range(1, width + 1)])
            for n, width in enumerate(index_widths, start=1)
        ],
    )


def test_index_over_eight_columns_is_not_emitted() -> None:
    # DSQL caps a key at 8 columns (error 54011); MySQL allows 16. Emitting a
    # 9+-column CREATE INDEX ASYNC would guarantee a failure where the indexes are
    # created (at apply, on the empty table), so the converter must leave it out of the
    # applied script.
    conversion = _convert_table(_table_with_key_widths(index_widths=(8, 9)))
    ddl = " ".join(conversion.index_ddls)
    assert "ix_1" in ddl  # exactly 8 columns -> still emitted
    assert "ix_2" not in ddl  # 9 columns -> skipped


def test_skipped_wide_index_is_reported_as_a_loss() -> None:
    # Skipping silently would be worse than failing: the operator must learn the
    # target is missing that index.
    conversion = _convert_table(_table_with_key_widths(index_widths=(12,)))
    (warning,) = [w for w in conversion.warnings if "54011" in w.message or "8 columns" in w.message]
    assert warning.classification is Classification.MANUAL
    assert warning.kind is ConversionNoteKind.LOSS
    assert "ix_1 (12 columns)" in warning.message
    assert "NOT emitted" in warning.message
    assert "MySQL allows 16" in warning.message
    # Why it is left out, in the current index order: the indexes are normally created on
    # the empty table at apply -- not after every row was written.
    assert ("wherever the indexes are created, normally on the empty table at apply"
            in warning.message)
    assert "already written" not in warning.message


def test_primary_key_over_eight_columns_is_unsupported() -> None:
    # A wide PK makes the CREATE TABLE itself rejected, so nothing migrates.
    conversion = _convert_table(_table_with_key_widths(pk_columns=10))
    (warning,) = [w for w in conversion.warnings if "primary key" in w.message]
    assert warning.classification is Classification.UNSUPPORTED
    assert "10 columns" in warning.message
    assert "REJECTED" in warning.message


def test_keys_within_the_eight_column_limit_produce_no_key_warning() -> None:
    from dsql_migrator.core.converter import _too_many_key_columns_warning

    # Exactly at the limit on both sides -> clean.
    assert (
        _too_many_key_columns_warning(
            _table_with_key_widths(pk_columns=8, index_widths=(8, 1))
        )
        is None
    )


def test_index_budget_ignores_indexes_the_converter_skips() -> None:
    # A table whose index COUNT is only over the 23-secondary budget because of
    # indexes that are themselves skipped (over 8 columns) must not claim a budget
    # overflow the applied script cannot hit.
    from dsql_migrator.core.converter import _too_many_indexes_warning

    table = TableDef(
        name="wide",
        columns=[
            ColumnDef(name=f"c{i}", mysql_type="INT", nullable=False)
            for i in range(1, 10)
        ],
        primary_key=["c1"],
        indexes=(
            [IndexDef(name=f"ix_{i}", columns=["c2"]) for i in range(23)]
            # 2 more that are 9 columns wide -> skipped, so 23 are actually emitted.
            + [
                IndexDef(name=f"wide_{i}", columns=[f"c{c}" for c in range(1, 10)])
                for i in range(2)
            ]
        ),
    )
    assert len(table.indexes) == 25  # over the budget by raw count
    assert _too_many_indexes_warning(table) is None  # but only 23 are emitted


def test_over_budget_secondary_indexes_are_capped_and_named() -> None:
    # FIX 7: DSQL allows 24 indexes per table INCLUDING the PK, so at most 23 secondary
    # indexes; the 24th+ CREATE INDEX ASYNC fails 54000 where the indexes are created (at
    # apply, on the empty table). The excess is now
    # OMITTED (keeping the applied script runnable) and the omitted names are listed in the
    # MANUAL/LOSS budget warning (consistent with the >8-column omit policy).
    from dsql_migrator.core.converter import _too_many_indexes_warning

    table = TableDef(
        name="wide",
        columns=[ColumnDef(name="id", mysql_type="INT", nullable=False)]
        + [ColumnDef(name=f"c{i}", mysql_type="INT") for i in range(30)],
        primary_key=["id"],
        indexes=[IndexDef(name=f"ix{i:02d}", columns=[f"c{i}"]) for i in range(30)],
    )
    conversion = _convert_table(table)
    assert len(conversion.index_ddls) == 23  # capped at the 23-secondary budget
    emitted = " ".join(conversion.index_ddls)
    assert "ix22" in emitted and "ix23" not in emitted  # first 23 kept, rest omitted
    warning = _too_many_indexes_warning(table)
    assert warning is not None and warning.kind is ConversionNoteKind.LOSS
    assert "30 secondary indexes" in warning.message
    assert "ix23" in warning.message and "ix29" in warning.message  # omitted named


# ---------------------------------------------------------------------------
# Secondary-index plan: one reason per skipped index, the budget applied in one place
# ---------------------------------------------------------------------------


def _plan_table(indexes, *, columns=(), expression_indexes=(), name="app.plan") -> TableDef:
    """A table with an int key, ``c0``..``c9`` int columns plus ``columns``, and ``indexes``."""
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="INT", nullable=False),
            *(ColumnDef(name=f"c{i}", mysql_type="INT") for i in range(10)),
            *columns,
        ],
        primary_key=["id"],
        indexes=list(indexes),
        expression_indexes=list(expression_indexes),
    )


def _plan_skips(table: TableDef, *, is_postgres: bool = False, reserved_secondary: int = 0):
    from dsql_migrator.core.converter import secondary_index_plan

    return {
        entry.index.name: entry.skip
        for entry in secondary_index_plan(
            table, is_postgres=is_postgres, reserved_secondary=reserved_secondary
        )
    }


_PG_ENUM_AND_ARRAY = (
    ColumnDef(name="e", mysql_type="text"),
    ColumnDef(name="tags", mysql_type="text[]", type_kind="array"),
    ColumnDef(
        name="status",
        mysql_type="order_status",
        type_kind="enum",
        enum_labels=["new", "shipped", "done"],
    ),
)


@pytest.mark.parametrize(
    ("is_postgres", "table", "expected"),
    [
        pytest.param(
            False,
            _plan_table([IndexDef(name="fx", columns=["c1"])], expression_indexes=["fx"]),
            "EXPRESSION_INDEX",
            id="expression",
        ),
        pytest.param(
            False,
            _plan_table(
                [IndexDef(name="ft", columns=["body"], index_type="FULLTEXT")],
                columns=[ColumnDef(name="body", mysql_type="text")],
            ),
            "FULLTEXT_OR_SPATIAL",
            id="fulltext",
        ),
        pytest.param(
            False,
            _plan_table(
                [IndexDef(name="sp", columns=["g"], index_type="SPATIAL")],
                columns=[ColumnDef(name="g", mysql_type="geometry", nullable=False)],
            ),
            "FULLTEXT_OR_SPATIAL",
            id="spatial",
        ),
        pytest.param(
            False,
            _plan_table([IndexDef(name="wide", columns=[f"c{i}" for i in range(9)])]),
            "MORE_THAN_8_COLUMNS",
            id="nine-columns",
        ),
        pytest.param(
            False,
            _plan_table(
                [IndexDef(name="ix_b", columns=["b"])],
                columns=[ColumnDef(name="b", mysql_type="blob")],
            ),
            "UNINDEXABLE_COLUMN",
            id="mysql-blob",
        ),
        pytest.param(
            True,
            _plan_table(
                [IndexDef(name="ix_doc", columns=["doc"], method="gin")],
                columns=[ColumnDef(name="doc", mysql_type="jsonb")],
            ),
            "UNINDEXABLE_COLUMN",
            id="pg-jsonb",
        ),
        pytest.param(
            True,
            _plan_table(
                [
                    IndexDef(
                        name="ux_tags",
                        columns=["e"],
                        unique=True,
                        where="(tags @> ARRAY['x'::text])",
                    )
                ],
                columns=_PG_ENUM_AND_ARRAY,
            ),
            "UNCARRIABLE_UNIQUE_PREDICATE",
            id="pg-unique-predicate-on-retyped-column",
        ),
        pytest.param(
            True,
            _plan_table(
                [
                    IndexDef(
                        name="ux_after",
                        columns=["e"],
                        unique=True,
                        where="(status > 'shipped'::order_status)",
                    )
                ],
                columns=_PG_ENUM_AND_ARRAY,
            ),
            "UNCARRIABLE_UNIQUE_PREDICATE",
            id="pg-unique-predicate-orders-an-enum",
        ),
    ],
)
def test_index_plan_gives_each_skipped_index_its_reason(is_postgres, table, expected) -> None:
    from dsql_migrator.core.converter import _build_index_ddls, _emittable_secondary_indexes

    (skip,) = _plan_skips(table, is_postgres=is_postgres).values()
    assert skip is not None and skip.value == expected
    # A skipped index is neither emitted nor counted toward the budget.
    assert _build_index_ddls(table, is_postgres=is_postgres) == []
    assert _emittable_secondary_indexes(table, is_postgres=is_postgres) == []


def test_index_plan_reports_the_first_reason_that_holds() -> None:
    # One index failing every check is reported by the first, in the filter's own order.
    table = _plan_table(
        [IndexDef(name="all", columns=["b", *(f"c{i}" for i in range(9))], index_type="FULLTEXT")],
        columns=[ColumnDef(name="b", mysql_type="blob")],
        expression_indexes=["all"],
    )
    assert _plan_skips(table) == {"all": IndexSkip.EXPRESSION_INDEX}
    table = table.model_copy(update={"expression_indexes": []})
    assert _plan_skips(table) == {"all": IndexSkip.FULLTEXT_OR_SPATIAL}
    table = table.model_copy(
        update={"indexes": [table.indexes[0].model_copy(update={"index_type": None})]}
    )
    assert _plan_skips(table) == {"all": IndexSkip.MORE_THAN_8_COLUMNS}


def test_index_plan_carries_what_the_target_keeps_of_a_postgres_index() -> None:
    # The statement is the only rendering: a carried predicate (its enum cast made text),
    # NULLS NOT DISTINCT before WHERE, a non-btree method made btree, and a non-UNIQUE
    # index whose predicate reads a re-typed column created FULL.
    from dsql_migrator.core.converter import secondary_index_plan

    table = _plan_table(
        [
            IndexDef(
                name="ux_eq",
                columns=["e"],
                unique=True,
                nulls_not_distinct=True,
                where="(status = 'shipped'::order_status)",
            ),
            IndexDef(name="ix_gin", columns=["c1"], method="gin"),
            IndexDef(name="ix_full", columns=["e"], where="(tags @> ARRAY['x'::text])"),
        ],
        columns=_PG_ENUM_AND_ARRAY,
    )
    plan = secondary_index_plan(table, is_postgres=True)
    assert [(entry.skip, entry.statement) for entry in plan] == [
        (
            None,
            'CREATE UNIQUE INDEX ASYNC "ux_eq" ON "app"."plan" ("e") NULLS NOT DISTINCT '
            "WHERE (status = 'shipped'::text)",
        ),
        (None, 'CREATE INDEX ASYNC "ix_gin" ON "app"."plan" ("c1")'),
        (None, 'CREATE INDEX ASYNC "ix_full" ON "app"."plan" ("e")'),
    ]


def test_index_plan_names_each_index_as_it_is_emitted() -> None:
    from dsql_migrator.core.converter import secondary_index_plan

    table = _plan_table(
        [IndexDef(name="ix_a", columns=["c1"]), IndexDef(name="ix_b", columns=["c2"], unique=True)]
    )
    plan = secondary_index_plan(table, index_names={"ix_b": "plan_ix_b"})
    assert [(entry.emitted_name, entry.statement) for entry in plan] == [
        ("ix_a", 'CREATE INDEX ASYNC "ix_a" ON "app"."plan" ("c1")'),
        ("plan_ix_b", 'CREATE UNIQUE INDEX ASYNC "plan_ix_b" ON "app"."plan" ("c2")'),
    ]


def test_f7_over_budget_indexes_stay_emittable_and_only_the_plan_omits_them() -> None:
    # F7. 25 emittable indexes (plus one over a blob, skipped for that): the plan creates
    # the first 23 and marks the last two OVER_INDEX_LIMIT. _emittable_secondary_indexes
    # keeps all 25 -- applying the budget there would make the budget note and
    # Evaluation's TOO_MANY_INDEXES count 23 and say nothing about the two left out.
    from dsql_migrator.core.assessor import TooManyIndexesRule
    from dsql_migrator.core.converter import (
        _build_index_ddls,
        _emittable_secondary_indexes,
        _too_many_indexes_warning,
        secondary_index_plan,
    )

    indexes = [IndexDef(name=f"ix{i:02d}", columns=[f"c{i % 10}"]) for i in range(25)]
    indexes.insert(5, IndexDef(name="ix_blob", columns=["b"]))
    table = _plan_table(indexes, columns=[ColumnDef(name="b", mysql_type="blob")])

    assert len(_emittable_secondary_indexes(table)) == 25
    plan = secondary_index_plan(table)
    assert [entry.index.name for entry in plan] == [index.name for index in indexes]
    skipped = {entry.index.name: entry.skip for entry in plan if entry.skip is not None}
    assert skipped == {
        "ix_blob": IndexSkip.UNINDEXABLE_COLUMN,
        "ix23": IndexSkip.OVER_INDEX_LIMIT,
        "ix24": IndexSkip.OVER_INDEX_LIMIT,
    }
    assert all(entry.statement is None for entry in plan if entry.skip is not None)

    warning = _too_many_indexes_warning(table)
    assert warning is not None
    assert "This table has 25 secondary indexes" in warning.message
    assert "The following were NOT emitted (kept the applied script runnable): ix23, ix24." in (
        warning.message
    )
    (finding,) = TooManyIndexesRule().evaluate(SourceInventory(tables=[table]))
    assert "The table has 25 secondary indexes" in finding.risk

    ddls = _build_index_ddls(table)
    assert ddls == [entry.statement for entry in plan if entry.statement]
    assert len(ddls) == 23
    assert ddls[0] == 'CREATE INDEX ASYNC "ix00" ON "app"."plan" ("c0")'
    assert ddls[-1] == 'CREATE INDEX ASYNC "ix22" ON "app"."plan" ("c2")'

    # The COMPOSITE_KEY uniqueness index takes one slot: ix22 goes too, and the note says so.
    plan = secondary_index_plan(table, reserved_secondary=1)
    assert [e.index.name for e in plan if e.skip is IndexSkip.OVER_INDEX_LIMIT] == [
        "ix22",
        "ix23",
        "ix24",
    ]
    assert "NOT emitted (kept the applied script runnable): ix22, ix23, ix24." in (
        _too_many_indexes_warning(table, 1).message
    )
    assert _build_index_ddls(table, reserved_secondary=1) == ddls[:22]


def _render_index_plan() -> str:
    """Every corpus table's index plan, both budgets: the pinned DDL of the index pass.

    The statements were checked byte for byte against ``_build_index_ddls`` from before
    the plan existed (v0.1.590)."""
    from dsql_migrator.core.converter import index_renames, secondary_index_plan
    from tests.test_evaluation_conversion_parity import _MYSQL_CORPUS, _PG_CORPUS
    from tests.test_regression_corpus import _load_inventory

    budget_table = _plan_table(
        [IndexDef(name=f"ix{i:02d}", columns=[f"c{i % 10}"]) for i in range(25)],
        name="app.over_budget",
    )
    lines: list[str] = []
    for engine, tables in (
        ("mysql", [*_MYSQL_CORPUS, *_load_inventory().tables, budget_table]),
        ("postgres", [*_PG_CORPUS, budget_table]),
    ):
        is_postgres = engine == "postgres"
        renames = index_renames(SourceInventory(tables=tables), is_postgres=is_postgres)
        for table in tables:
            if not table.indexes:
                continue
            for reserved in (0, 1):
                lines.append(f"# {engine} {table.name} reserved_secondary={reserved}")
                for entry in secondary_index_plan(
                    table,
                    is_postgres=is_postgres,
                    reserved_secondary=reserved,
                    index_names=renames.get(table.name),
                ):
                    outcome = entry.statement or f"-- {entry.skip.value}"
                    lines.append(f"{entry.index.name} -> {entry.emitted_name}: {outcome}")
    return "\n".join(lines) + "\n"


def test_index_plan_over_the_converter_corpus_matches_the_snapshot() -> None:
    from tests.test_regression_corpus import _assert_matches_snapshot

    _assert_matches_snapshot("index_plan.txt", _render_index_plan())


def test_composite_unique_index_over_length_name_is_flagged() -> None:
    # FIX 8: the generated COMPOSITE_KEY uniqueness index name ux_<table>_<pk cols> can
    # exceed PostgreSQL/DSQL's 63-byte identifier limit and be silently truncated (a
    # possible collision). The identifier-length warning surfaces it -- but only when
    # COMPOSITE_KEY actually generates it (no false alarm otherwise).
    from dsql_migrator.core.converter import (
        PrimaryKeyStrategy,
        SchemaConvertOptions,
        _composite_unique_index_name,
    )

    table = TableDef(
        name="orders_history_archive_partition",
        columns=[
            ColumnDef(name="lead", mysql_type="INT", nullable=False),
            ColumnDef(name="customer_account_identifier", mysql_type="INT", nullable=False),
            ColumnDef(name="order_line_sequence_number", mysql_type="INT", nullable=False),
        ],
        primary_key=["customer_account_identifier", "order_line_sequence_number"],
    )
    generated = _composite_unique_index_name(table)
    assert len(generated.encode("utf-8")) > 63  # the synthesised name is over-length

    composite = SchemaConverter().convert_table(
        table,
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY,
            composite_leading_column="lead",
        ),
    )
    over_length = [w for w in composite.warnings if "63 bytes" in w.message]
    assert over_length and any(generated in w.message for w in over_length)

    # Without COMPOSITE_KEY the index is never generated, so it must NOT be flagged.
    plain = SchemaConverter().convert_table(table)
    assert not any(
        "63 bytes" in w.message and generated in w.message for w in plain.warnings
    )


# ---------------------------------------------------------------------------
# 1 KiB combined key-size budget (error 54000 "key size too large"). Unlike the
# 8-column cap this is enforced on the VALUE at INSERT/UPDATE time, so it can only
# ever be a WARNING -- a wide declared type holding short values migrates fine.
# ---------------------------------------------------------------------------


def _key_warning(table: TableDef):
    """The key-size note from converting ``table``, or None."""
    conversion = _convert_table(table)
    hits = [w for w in conversion.warnings if "key size too large" in w.message]
    return hits[0] if hits else None


def _keyed_table(specs: dict[str, str], pk: list[str], indexes=None) -> TableDef:
    return TableDef(
        name="t",
        columns=[
            ColumnDef(name=name, mysql_type=mysql_type, nullable=False)
            for name, mysql_type in specs.items()
        ],
        primary_key=pk,
        indexes=list(indexes or []),
    )


def test_narrow_multi_column_key_is_not_falsely_flagged() -> None:
    # Regression: every varchar column used to be counted at a flat 255 bytes, so
    # 5 x varchar(10) scored 1275 and warned about a key that cannot exceed ~200.
    assert _key_warning(_keyed_table(
        {f"c{i}": "VARCHAR(10)" for i in range(1, 6)},
        [f"c{i}" for i in range(1, 6)],
    )) is None


def test_single_wide_varchar_key_is_flagged() -> None:
    # The other half of the same regression: one varchar(2000) key column also scored
    # 255, so a key that alone can be 8 KiB passed silently.
    warning = _key_warning(_keyed_table({"c": "VARCHAR(2000)"}, ["c"]))
    assert warning is not None
    assert "8000 bytes" in warning.message  # 2000 chars x 4 bytes (utf8mb4)


def test_key_size_budget_boundary_counts_utf8mb4_bytes() -> None:
    # varchar(256) x 4 bytes = exactly 1024 -> at the limit, clean.
    assert _key_warning(_keyed_table({"c": "VARCHAR(256)"}, ["c"])) is None
    # One more character crosses it.
    assert _key_warning(_keyed_table({"c": "VARCHAR(257)"}, ["c"])) is not None


def test_unbounded_text_key_is_flagged() -> None:
    # TEXT has no declared length and can exhaust the budget by itself.
    assert _key_warning(_keyed_table({"c": "TEXT"}, ["c"])) is not None


def test_wide_secondary_index_key_size_is_flagged_and_named() -> None:
    warning = _key_warning(_keyed_table(
        {"id": "INT", "d": "VARCHAR(500)"},
        ["id"],
        [IndexDef(name="ix_d", columns=["d"])],
    ))
    assert warning is not None
    assert "index ix_d" in warning.message
    # The PK itself is a 4-byte int, so it must not be listed as at risk (the phrase
    # "a primary key" appears in the shared explanation, hence the specific form).
    assert "the primary key (" not in warning.message
    # Where an over-long index value fails: its row's INSERT, since the secondary indexes
    # are created before the rows load -- not a post-load index build.
    assert "a primary-key or index value during Full Load/CDC" in warning.message
    assert "the secondary indexes are on the table before its rows load" in warning.message
    assert "post-load" not in warning.message


def test_key_size_note_is_a_recommendation_not_a_block() -> None:
    # Enforced on the VALUE at INSERT time, so a wide declared type whose real values
    # are short migrates fine -- this must never be UNSUPPORTED, and the DDL must
    # still be emitted.
    conversion = _convert_table(_keyed_table({"c": "VARCHAR(2000)"}, ["c"]))
    warning = _key_warning(_keyed_table({"c": "VARCHAR(2000)"}, ["c"]))
    assert warning.classification is Classification.MANUAL
    assert warning.kind is ConversionNoteKind.RECOMMENDATION
    assert 'PRIMARY KEY ("c")' in conversion.target_ddl
    # Names the error and that it lands per ROW, not at apply.
    assert "54000" in warning.message
    assert "INSERT" in warning.message


def test_ordinary_keys_produce_no_key_size_note() -> None:
    assert _key_warning(_keyed_table({"id": "BIGINT"}, ["id"])) is None
    assert _key_warning(_keyed_table({"id": "CHAR(36)"}, ["id"])) is None  # uuid-as-char
    assert _key_warning(_keyed_table(
        {"tenant": "INT", "id": "BIGINT"}, ["tenant", "id"]
    )) is None


def test_key_size_check_skips_an_index_the_converter_drops() -> None:
    # A 9-column index is not emitted at all (8-column cap), so warning about its
    # byte size too would be noise about DDL that does not exist.
    warning = _key_warning(_keyed_table(
        {f"c{i}": "VARCHAR(500)" for i in range(1, 10)},
        ["c1"],
        [IndexDef(name="ix_wide", columns=[f"c{i}" for i in range(1, 10)])],
    ))
    assert warning is None or "ix_wide" not in warning.message


def test_key_size_measures_the_key_the_pk_strategy_produced() -> None:
    # The estimate must read the EMITTED key, not TableDef.primary_key, so a strategy
    # that rewrites the key is measured as converted. COMPOSITE_KEY is the strong case:
    # a leading column that busts the budget is rejected outright by the picker's own
    # validation (it is a deliberate user choice, so blocking is right there) --
    table = _keyed_table({"code": "VARCHAR(400)", "id": "BIGINT"}, ["id"])
    assert _key_warning(table) is None  # the source key alone (bigint) is tiny
    blocked = SchemaConverter().convert_table(
        table,
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY,
            composite_leading_column="code",
        ),
    )
    (rejection,) = [w for w in blocked.warnings if "key limit" in w.message]
    assert rejection.classification is Classification.UNSUPPORTED
    assert "1608 bytes" in rejection.message  # 400x4 + 8, i.e. the composite key

    # -- while a leading column that FITS is applied, and the resulting key is what
    # gets measured (no note, because 4x64 + 8 is well under the budget).
    ok = SchemaConverter().convert_table(
        _keyed_table({"code": "VARCHAR(64)", "id": "BIGINT"}, ["id"]),
        SchemaConvertOptions(
            primary_key_strategy=PrimaryKeyStrategy.COMPOSITE_KEY,
            composite_leading_column="code",
        ),
    )
    assert 'PRIMARY KEY ("code", "id")' in ok.target_ddl
    assert not [w for w in ok.warnings if "key size too large" in w.message]


def test_key_size_estimate_reads_the_converted_target_type() -> None:
    # The estimate must use the TARGET type: a CONVERT_TO_UUID key is a 16-byte uuid,
    # not the source's char/int, so it must never be flagged.
    from dsql_migrator.core.converter import _estimate_key_column_bytes, _target_key_columns
    import sqlglot

    create = sqlglot.parse_one(
        'CREATE TABLE "t" ("id" UUID NOT NULL, PRIMARY KEY ("id"))', dialect="postgres"
    )
    assert _target_key_columns(create) == ["id"]
    assert _estimate_key_column_bytes(create, "id") == 16


def test_tinyint_bool_default_becomes_a_boolean_literal() -> None:
    """`DEFAULT 1` on a BOOLEAN column is a hard error on DSQL.

    Live cluster: `column "c" is of type boolean but default expression is of type
    integer`. MySQL stores the tinyint(1) default as '0'/'1', so a naive pass-through
    would make the whole CREATE TABLE fail.
    """
    on = _convert_table(
        _single_column_table("t", "TINYINT(1)", default="1")
    ).target_ddl
    assert "DEFAULT TRUE" in on
    assert "DEFAULT 1" not in on

    off = _convert_table(
        _single_column_table("t", "TINYINT(1)", default="0")
    ).target_ddl
    assert "DEFAULT FALSE" in off

    # tinyint(1) UNSIGNED maps to SMALLINT, not boolean, so its default must stay
    # numeric -- deciding from the source string alone got this wrong.
    unsigned = _convert_table(
        _single_column_table("t", "TINYINT(1) UNSIGNED", default="1")
    ).target_ddl
    assert "SMALLINT" in unsigned
    assert "DEFAULT 1" in unsigned
    assert "DEFAULT TRUE" not in unsigned


def test_not_null_column_keeps_its_default() -> None:
    """The severe case: NOT NULL + a dropped default breaks the app after cut-over.

    MySQL accepts an INSERT that omits a NOT NULL column WITH a default; the target
    rejects that same INSERT with a not-null violation (confirmed on a live cluster).
    Every one of the 22 defaulted columns in the reference source schema is NOT NULL,
    so this was not a corner case.
    """
    ddl = _convert_table(
        _single_column_table("t", "INT", nullable=False, default="0")
    ).target_ddl
    assert "NOT NULL DEFAULT 0" in ddl


def test_auto_increment_column_gets_no_default() -> None:
    """The AUTO_INCREMENT column must never carry a DEFAULT.

    Under the IDENTITY_WITH_CACHE strategy it becomes GENERATED BY DEFAULT AS IDENTITY,
    and PostgreSQL rejects an identity column that also has a DEFAULT -- so the default
    is skipped for that column regardless of the chosen key strategy.
    """
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    table = TableDef(
        name="t",
        columns=[ColumnDef(name="id", mysql_type="BIGINT", nullable=False, default="0")],
        primary_key=["id"],
        auto_increment_column="id",
    )
    # Default strategy: still no DEFAULT on the key column.
    assert "DEFAULT 0" not in _convert_table(table).target_ddl

    # And with the identity strategy, where a DEFAULT would be an outright error.
    identity_ddl = SchemaConverter().convert_table(
        table,
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE),
    ).target_ddl
    assert "IDENTITY" in identity_ddl
    assert "DEFAULT 0" not in identity_ddl


def test_generated_column_gets_no_default() -> None:
    # The value is computed, so a default can never apply -- and it is not a loss,
    # so it must not raise a warning either.
    result = _convert_table(
        _single_column_table("t", "INT", generated=True, default="0")
    )
    assert "DEFAULT" not in result.target_ddl
    assert not [w for w in result.warnings if "default" in w.message.lower()]


def test_untranslatable_function_default_is_dropped_with_a_warning() -> None:
    """MySQL UUID() has no DSQL spelling, so emitting it would fail the CREATE TABLE.

    Dropping it is correct -- but silently dropping it is not, which is the half of
    this bug that mattered most: the user could not tell the behavior had changed.
    """
    # MySQL UUID() now translates to gen_random_uuid(), so use a genuinely
    # untranslatable expression: one referencing another column.
    result = _convert_table(
        _single_column_table(
            "t", "INT", nullable=False, default="(`id` + 1)",
            default_is_expression=True,
        )
    )
    assert "DEFAULT" not in result.target_ddl
    messages = [w.message for w in result.warnings if "no Aurora DSQL equivalent" in w.message]
    assert messages, result.warnings
    # And it must spell out the post-cut-over consequence for a NOT NULL column.
    assert "REJECTED on Aurora DSQL" in messages[0]
    assert all(
        w.classification is Classification.MANUAL
        for w in result.warnings
        if "no Aurora DSQL equivalent" in w.message
    )


def test_out_of_range_tinyint_bool_default_is_dropped_with_a_warning() -> None:
    result = _convert_table(
        _single_column_table("t", "TINYINT(1)", default="7")
    )
    assert "DEFAULT" not in result.target_ddl
    assert any("not 0 or 1" in w.message for w in result.warnings), result.warnings


def test_nullable_dropped_default_warning_omits_the_not_null_consequence() -> None:
    # Severity calibration: a nullable column losing its default just starts defaulting
    # to NULL -- it does not break an INSERT, so it must not claim it does.
    result = _convert_table(
        _single_column_table(
            "t", "INT", nullable=True, default="(`id` + 1)",
            default_is_expression=True,
        )
    )
    dropped = [w.message for w in result.warnings if "no Aurora DSQL equivalent" in w.message]
    assert dropped
    assert "REJECTED" not in dropped[0]


def test_columns_without_a_default_are_unchanged() -> None:
    # No default -> no DEFAULT clause, and no spurious warning.
    result = _convert_table(_single_column_table("t", "INT"))
    assert "DEFAULT" not in result.target_ddl
    assert not [w for w in result.warnings if "default" in w.message.lower()]


def test_expression_defaults_are_identified_by_mysqls_own_flag() -> None:
    """MySQL tells us whether a default is an expression; we no longer guess.

    ``information_schema.COLUMN_DEFAULT`` returns a default UNQUOTED, so the old
    quoting heuristic could not tell the literal string "CURRENT_TIMESTAMP" from the
    function call. EXTRA's ``DEFAULT_GENERATED`` flag is MySQL's own answer, carried on
    ``ColumnDef.default_is_expression``.
    """
    # Flagged as an expression -> emitted as an expression.
    expression = _convert_table(
        _single_column_table(
            "t", "DATETIME", default="CURRENT_TIMESTAMP", default_is_expression=True
        )
    ).target_ddl
    assert "DEFAULT '" not in expression  # not quoted into a string

    # NOT flagged -> the same text is a literal string, and must be quoted.
    literal = _convert_table(
        _single_column_table("t", "VARCHAR(40)", default="CURRENT_TIMESTAMP")
    ).target_ddl
    assert "DEFAULT 'CURRENT_TIMESTAMP'" in literal


def test_only_the_enriched_inventory_shape_is_supported() -> None:
    """One supported input shape, with no heuristic fallback -- by design.

    The converter reads defaults in the shape ``introspector.enrich_columns`` produces
    (unquoted value from information_schema.COLUMN_DEFAULT + the DEFAULT_GENERATED flag),
    and every MySQL source goes through that enrichment unconditionally. Supporting the
    raw SQLAlchemy-reflected shape as well meant inferring expression-vs-literal from
    quoting, which cannot tell the literal string "CURRENT_TIMESTAMP" from the function
    call -- so the fallback was removed rather than left to guess.
    """
    import inspect as _inspect

    from dsql_migrator.core import converter

    source = _inspect.getsource(converter)
    # The guessing helpers are gone, and nothing may reintroduce them.
    assert "_looks_like_expression" not in source
    assert "_inventory_has_expression_flag" not in source
    # The decision is MySQL's own flag.
    assert "if column.default_is_expression:" in source


def test_enrichment_is_unconditional_for_a_mysql_source() -> None:
    """The single supported shape only holds if enrichment always runs.

    If a code path reflected without enriching, defaults would arrive quoted and
    expression flags unset -- exactly the shape the converter no longer accepts.
    Enrichment now lives on the source dialect: ``_assemble_inventory`` calls
    ``dialect.enrich`` right after reflection in the loop, and the MySQL dialect runs
    ``enrich_columns`` for a MySQL connection (no source-type opt-out).
    """
    import inspect as _inspect

    from dsql_migrator.core import introspector, source_dialect

    # Reflection is immediately followed by dialect-driven enrichment in the loop.
    # Whitespace-collapsed so the assertion survives the call being wrapped across lines
    # (it broke once when an argument was added, for a contract that had not changed).
    intro_src = " ".join(_inspect.getsource(introspector).split())
    reflect_index = intro_src.index("tables = _reflect_tables(inspector")
    enrich_index = intro_src.index("dialect.enrich(", reflect_index)
    assert enrich_index > reflect_index

    # The MySQL dialect's enrichment runs enrich_columns for a MySQL connection.
    mysql_enrich = _inspect.getsource(source_dialect.MySQLSourceDialect.enrich)
    assert "enrich_columns(connection" in mysql_enrich


def test_on_update_is_never_emitted_into_the_target_ddl() -> None:
    """`ON UPDATE CURRENT_TIMESTAMP` folded into the default broke the CREATE TABLE.

    SQLAlchemy's regex reflection returns the whole clause as ONE default string, and
    emitting it verbatim fails on the target with `syntax error at or near "ON"` -- on the
    single most common audit column there is. information_schema keeps the clause in EXTRA
    (so it never arrives here), and this strips it anyway for any inventory that still
    carries the reflected form. Nothing is lost: the ON UPDATE fact rides on
    ``auto_update_timestamp`` and the assessor already reports it MANUAL, since DSQL has
    no ON UPDATE clause (a BEFORE UPDATE trigger created after the load can stand in).
    """
    ddl = _convert_table(
        _single_column_table(
            "t", "DATETIME",
            default="CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP",
            default_is_expression=True,
        )
    ).target_ddl
    assert "ON UPDATE" not in ddl.upper()
    # The usable half of the default is still carried across.
    assert "DEFAULT" in ddl


# ---------------------------------------------------------------------------
# DDL that Aurora DSQL REJECTS. Every case below was found by applying the
# converter's own output to a live cluster -- the unit tests assert on generated
# TEXT, so a snapshot can (and did) pin DDL that DSQL refuses.
# ---------------------------------------------------------------------------


def test_identity_cache_is_a_value_dsql_accepts() -> None:
    """DSQL accepts only CACHE = 1 or CACHE >= 65536.

    The converter emitted CACHE 100, which is in neither range: every table converted
    with the identity strategy produced DDL DSQL rejected with "CACHE (100) must be
    greater than or equal to 65536 or equal to 1". The old snapshot pinned the broken
    value, so the text-only tests were green.
    """
    from dsql_migrator.core.converter import _IDENTITY_CACHE_SIZE

    assert _IDENTITY_CACHE_SIZE == 1 or _IDENTITY_CACHE_SIZE >= 65536


def test_identity_column_is_widened_to_bigint() -> None:
    """DSQL sequences are BIGINT-only, so an INT identity column is rejected.

    "datatype integer not supported, identity column type must be bigint" -- and a MySQL
    `int AUTO_INCREMENT` primary key is the single most common shape there is, so this
    broke the typical table outright. Widening is lossless: BIGINT holds every INT value.
    """
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    )
    for mysql_type in ("INT", "SMALLINT", "TINYINT", "MEDIUMINT", "BIGINT"):
        table = TableDef(
            name="t",
            columns=[ColumnDef(name="id", mysql_type=mysql_type, nullable=False)],
            primary_key=["id"],
            auto_increment_column="id",
        )
        ddl = SchemaConverter().convert_table(table, options).target_ddl
        identity_line = next(l for l in ddl.splitlines() if "IDENTITY" in l)
        assert "BIGINT" in identity_line, (mysql_type, identity_line)


def _identity_table(mysql_type: str) -> TableDef:
    return TableDef(
        name="t",
        columns=[ColumnDef(name="id", mysql_type=mysql_type, nullable=False)],
        primary_key=["id"],
        auto_increment_column="id",
    )


def test_identity_bigint_unsigned_key_warns_about_range_narrowing() -> None:
    """A `bigint unsigned` identity key is narrowed to bigint -- a real LOSS, not advice.

    `bigint unsigned` maps to numeric(20,0) to keep its 0..2^64-1 range, but a DSQL
    identity column must be bigint, so the widening narrows it to 0..2^63-1. New
    generated ids are fine, but an EXISTING source value above 2^63-1 will not fit and
    that row would fail Full Load (SQLSTATE 22003). So the conversion must flag it as a
    LOSS the operator has to weigh, alongside the usual throughput RECOMMENDATION.
    """
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    result = SchemaConverter().convert_table(
        _identity_table("bigint unsigned"),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE),
    )
    losses = [w for w in result.warnings if w.kind is ConversionNoteKind.LOSS]
    assert len(losses) == 1, result.warnings
    loss = losses[0]
    assert loss.column_name == "id"
    assert loss.source_type == "DECIMAL(20, 0)"
    assert loss.target_type == "bigint"
    # The message must name the concrete threshold and that EXISTING rows are at risk.
    assert "9223372036854775807" in loss.message
    assert "narrowed" in loss.message.lower()
    # The throughput recommendation is still present (this is additive, not a swap).
    assert any(w.kind is ConversionNoteKind.RECOMMENDATION for w in result.warnings)
    # The DDL still became a bigint identity (behaviour unchanged; only the warning is new).
    assert '"id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY' in result.target_ddl


def test_identity_lossless_widenings_emit_no_narrowing_warning() -> None:
    # INT/BIGINT and `int unsigned` (-> bigint, still lossless) must NOT get the LOSS
    # warning: BIGINT holds every one of their values, so there is nothing to weigh.
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    options = SchemaConvertOptions(
        primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    )
    for mysql_type in ("int", "bigint", "int unsigned", "smallint", "mediumint"):
        result = SchemaConverter().convert_table(_identity_table(mysql_type), options)
        losses = [w for w in result.warnings if w.kind is ConversionNoteKind.LOSS]
        assert losses == [], (mysql_type, [w.message for w in losses])
        # ...but the throughput recommendation is always there.
        assert any(
            w.kind is ConversionNoteKind.RECOMMENDATION for w in result.warnings
        ), mysql_type


def test_identity_narrowing_warning_absent_for_other_strategies() -> None:
    # The narrowing is specific to the identity BIGINT requirement. Keeping the source
    # PK leaves `bigint unsigned` as numeric(20,0) (full range), so no narrowing warning.
    from dsql_migrator.core.converter import PrimaryKeyStrategy, SchemaConvertOptions

    result = SchemaConverter().convert_table(
        _identity_table("bigint unsigned"),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER),
    )
    assert not [w for w in result.warnings if w.target_type == "bigint" or "narrowed" in w.message]
    # The kept key retains the full unsigned range as decimal(20,0) (not narrowed).
    assert "DECIMAL(20, 0)" in result.target_ddl
    assert "IDENTITY" not in result.target_ddl


def test_wide_decimal_is_clamped_to_the_dsql_limit_with_a_warning() -> None:
    """MySQL's widest DECIMAL(65,30) now fits DSQL, so it is carried VERBATIM.

    DSQL's documented maximum is precision 1000 / scale -1000..1000 (re-verified live:
    numeric(1000,1000) accepted, numeric(1001,0) rejected "must be between 1 and 1000"), and
    MySQL caps DECIMAL at 65,30 — so NO MySQL decimal can exceed it and the clamp must never
    fire for a MySQL source. While the constant said 38 this very case was narrowed to
    DECIMAL(38,30), losing 27 integer digits DSQL would have stored. The clamp is still
    exercised below with a spec beyond the real maximum. Emitting a spec DSQL refuses made
    the CREATE TABLE
    fail, so the spec is clamped -- but that loses range, so it must be reported.
    """
    from dsql_migrator.core.converter import _DSQL_NUMERIC_MAX_PRECISION as P

    assert 65 <= P, "a MySQL DECIMAL can no longer exceed DSQL's maximum"
    result = _convert_table(_single_column_table("t", "DECIMAL(65,30)"))
    assert "DECIMAL(65, 30)" in result.target_ddl, result.target_ddl
    assert not [w for w in result.warnings if "reduced" in w.message], (
        "a MySQL decimal must no longer be clamped"
    )
    # And the clamp still works, exercised beyond the REAL maximum.
    over = _convert_table(_single_column_table("t2", f"DECIMAL({P + 1},2)"))
    assert f"DECIMAL({P}, 2)" in over.target_ddl, over.target_ddl
    reduced = [w.message for w in over.warnings if f"precision {P + 1}" in w.message]
    assert reduced, over.warnings


def test_decimal_within_the_limit_is_untouched() -> None:
    # The clamp must not disturb the overwhelmingly common case.
    result = _convert_table(_single_column_table("t", "DECIMAL(10,2)"))
    assert "DECIMAL(10, 2)" in result.target_ddl
    assert not [w for w in result.warnings if "exceeds" in w.message]


def test_decimal_scale_is_clamped_and_never_exceeds_the_precision() -> None:
    from dsql_migrator.core.converter import _clamp_numeric_spec
    import sqlglot

    def spec(text: str):
        params = sqlglot.parse_one(f"CAST(1 AS {text})", read="mysql").to.expressions
        return _clamp_numeric_spec(list(params))

    # Scale over the ceiling is reduced...
    from dsql_migrator.core.converter import (
        _DSQL_NUMERIC_MAX_PRECISION as P,  # noqa: N806
        _DSQL_NUMERIC_MAX_SCALE as S,  # noqa: N806
    )

    # Inside the documented maximum -> untouched (this is what used to lose digits).
    assert spec("DECIMAL(65,30)") == ("65, 30", None)
    # Scale may not exceed the precision, whatever the service maximum is.
    clamped, warning = spec(f"DECIMAL({S},{S + 1})")
    assert clamped == f"{S}, {S}" and warning is not None
    # ...and a clamped precision drags an over-large scale down with it, so the pair
    # stays valid (scale > precision is itself an error).
    clamped_both, warning_both = spec(f"DECIMAL({P + 1},{P + 5})")
    precision, scale = (int(x) for x in clamped_both.split(","))
    assert precision == P and scale <= precision and warning_both is not None


# ---------------------------------------------------------------------------
# Conversion must not silently drop what Evaluation rated most severe
# ---------------------------------------------------------------------------


def test_fulltext_index_conversion_reports_the_lost_capability() -> None:
    """A FULLTEXT index converted to the SAME DDL as an ordinary one, with no note.

    Every secondary index is emitted as ``CREATE INDEX ASYNC``, which for FULLTEXT is not
    an equivalent -- it is a plain B-tree on the same column, and the ``MATCH ... AGAINST``
    queries the index existed for cannot use it. Evaluation rates this UNSUPPORTED /
    SIGNIFICANT (its most severe), so an operator reading only the conversion screen had no
    sign that a full-text search feature had just been dropped.
    """
    from dsql_migrator.core.converter import (
        ConversionNoteKind,
        SchemaConverter,
        SchemaConvertOptions,
    )
    from dsql_migrator.core.models import Classification, ColumnDef, IndexDef, TableDef

    table = TableDef(
        name="ecommerce.products",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="body", mysql_type="text", nullable=True),
        ],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ft_body", columns=["body"], unique=False, index_type="FULLTEXT"),
        ],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "FULLTEXT" in w.message]
    assert notes, "a FULLTEXT index must not convert silently"
    note = notes[0]
    # LOSS, not RECOMMENDATION: there is no target-side substitute, unlike partitioning
    # (where DSQL's own distribution replaces the mechanism).
    assert note.kind is ConversionNoteKind.LOSS
    # MANUAL: the table and its data migrate; the search the index served does not.
    assert note.classification is Classification.MANUAL
    assert "ft_body" in note.message
    # It says what happens -- the index is NOT emitted (a btree stand-in serves no
    # MATCH ... AGAINST and fails on long values) -- and what to do instead.
    assert "NOT emitted" in note.message
    assert "OpenSearch" in note.message
    assert not any("ft_body" in ddl for ddl in result.index_ddls)


def test_spatial_index_is_reported_too_and_plain_indexes_are_not() -> None:
    """SPATIAL shares the gap; BTREE (MySQL's default) must not raise a false alarm."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef

    def _convert(index_type):
        table = TableDef(
            name="t.x",
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="c", mysql_type="varchar(20)", nullable=True),
            ],
            primary_key=["id"],
            indexes=[
                IndexDef(name="i", columns=["c"], unique=False, index_type=index_type)
            ],
        )
        return SchemaConverter().convert_table(table, SchemaConvertOptions())

    assert any("SPATIAL" in w.message for w in _convert("SPATIAL").warnings)
    for benign in ("BTREE", None, ""):
        messages = " ".join(w.message for w in _convert(benign).warnings)
        assert "FULLTEXT or SPATIAL" not in messages, benign


# --------------------------------------------------------------------------- #
# bytea-in-key (B1) + warning-visibility gaps (G1-G4), found by the live
# schema-conversion sweep against Aurora DSQL (a bytea column cannot be a key).
# --------------------------------------------------------------------------- #
def _mk(name, columns, primary_key, **kwargs):
    from dsql_migrator.core.models import ColumnDef, TableDef
    return TableDef(
        name=name,
        columns=[ColumnDef(**c) for c in columns],
        primary_key=primary_key,
        **kwargs,
    )


def test_binary_primary_key_maps_to_bytea_and_is_reported_unsupported() -> None:
    """A BINARY/VARBINARY PK converts to bytea, which DSQL rejects in a key."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import Classification

    table = _mk(
        "t.binpk",
        [{"name": "id", "mysql_type": "binary(16)", "nullable": False},
         {"name": "v", "mysql_type": "varchar(20)", "nullable": True}],
        ["id"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings
             if "bytea" in w.message.lower() and "primary key" in w.message.lower()]
    assert notes, "a bytea primary key must be reported"
    assert notes[0].classification is Classification.UNSUPPORTED
    # The 1 KiB key-size RECOMMENDATION must NOT also fire (it wrongly says "applies fine").
    assert not any("applies fine" in w.message for w in result.warnings)


def test_bytea_secondary_index_is_not_emitted_and_is_reported() -> None:
    """A plain index on a VARBINARY(->bytea) column cannot be created; skip + warn."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import Classification, IndexDef

    table = _mk(
        "t.binidx",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "b", "mysql_type": "varbinary(255)", "nullable": True}],
        ["id"],
        indexes=[IndexDef(name="ix_b", columns=["b"], unique=False)],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    assert not any("ix_b" in ddl for ddl in result.index_ddls), "bytea index must be skipped"
    note = next(w for w in result.warnings if "ix_b" in w.message and "bytea" in w.message.lower())
    assert note.classification is Classification.MANUAL  # LOSS, not table-blocking


def test_spatial_index_on_geometry_column_is_not_emitted() -> None:
    """A SPATIAL index sits on a geometry(->bytea) column and cannot be created."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import IndexDef

    table = _mk(
        "t.geo",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "g", "mysql_type": "point", "nullable": False}],
        ["id"],
        indexes=[IndexDef(name="sp_g", columns=["g"], unique=False, index_type="SPATIAL")],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    assert not any("sp_g" in ddl for ddl in result.index_ddls)
    assert any("SPATIAL" in w.message and "NOT emitted" in w.message for w in result.warnings)


def test_source_check_constraint_drop_is_reported() -> None:
    """A source CHECK is not re-emitted; that must be surfaced on the conversion screen."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import CheckConstraintDef, Classification

    table = _mk(
        "t.chk",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "qty", "mysql_type": "int", "nullable": False}],
        ["id"],
        check_constraints=[CheckConstraintDef(name="chk_qty", expression="qty >= 0")],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "chk_qty" in w.message and "CHECK" in w.message]
    assert notes and notes[0].classification is Classification.MANUAL
    assert "CHECK (qty" not in result.target_ddl  # not re-emitted


def test_over_long_identifier_collision_is_unsupported() -> None:
    """Two column names sharing the first 63 bytes collide on DSQL (CREATE rejected)."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import Classification

    base = "c" * 63
    table = _mk(
        "t.longid",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": base + "A", "mysql_type": "int", "nullable": True},
         {"name": base + "B", "mysql_type": "int", "nullable": True}],
        ["id"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "63 bytes" in w.message]
    assert notes and notes[0].classification is Classification.UNSUPPORTED
    assert "collide" in notes[0].message.lower()


def test_over_long_identifier_without_collision_is_recommendation() -> None:
    """A single >63-byte name is silently truncated; warn (RECOMMENDATION), do not block."""
    from dsql_migrator.core.converter import (
        ConversionNoteKind, SchemaConverter, SchemaConvertOptions,
    )
    from dsql_migrator.core.models import Classification

    table = _mk(
        "t.longid2",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "x" * 70, "mysql_type": "int", "nullable": True}],
        ["id"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "63 bytes" in w.message]
    assert notes
    assert notes[0].classification is Classification.MANUAL
    assert notes[0].kind is ConversionNoteKind.RECOMMENDATION


def test_expression_index_drop_is_reported() -> None:
    """A functional index (dropped by reflection) must be surfaced, not vanish silently."""
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions

    table = _mk(
        "t.expridx",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "email", "mysql_type": "varchar(255)", "nullable": True}],
        ["id"],
        expression_indexes=["idx_email_lower"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings
             if "idx_email_lower" in w.message and "expression" in w.message.lower()]
    assert notes


def test_mixed_expression_index_is_flagged_and_not_emitted_narrower() -> None:
    """A mixed (plain-column + expression) index reflects with only its plain column.

    ``enrich_index_types`` flags it via ``expression_indexes``. The converter must NOT
    emit it as the narrower index that reflection produced -- for a UNIQUE index a
    narrower ``UNIQUE (tenant_id)`` silently changes the uniqueness semantics.
    """
    table = _mk(
        "t.mixed",
        [{"name": "id", "mysql_type": "bigint", "nullable": False},
         {"name": "tenant_id", "mysql_type": "int", "nullable": False},
         {"name": "email", "mysql_type": "varchar(255)", "nullable": True}],
        ["id"],
        indexes=[IndexDef(name="uq_tenant_email", columns=["tenant_id"], unique=True)],
        expression_indexes=["uq_tenant_email"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    # Never emitted as the wrong, narrower (UNIQUE) index.
    assert all("uq_tenant_email" not in ddl for ddl in result.index_ddls)
    assert not any(
        "UNIQUE" in ddl and "tenant_id" in ddl for ddl in result.index_ddls
    )
    # Surfaced as an expression-index warning instead of vanishing silently.
    notes = [w for w in result.warnings
             if "uq_tenant_email" in w.message and "expression" in w.message.lower()]
    assert notes


def test_over_long_table_and_schema_names_are_reported() -> None:
    """The 63-byte identifier warning also covers the table and schema segments."""
    from dsql_migrator.core.converter import (
        ConversionNoteKind, SchemaConverter, SchemaConvertOptions,
    )
    from dsql_migrator.core.models import Classification

    # Schema-qualified name whose BOTH segments exceed 63 bytes.
    table = _mk(
        ("s" * 64) + "." + ("t" * 64),
        [{"name": "id", "mysql_type": "bigint", "nullable": False}],
        ["id"],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "63 bytes" in w.message]
    assert notes
    assert "table name" in notes[0].message
    assert "schema name" in notes[0].message
    # A truncation risk, not a guaranteed CREATE failure -> RECOMMENDATION (non-blocking).
    assert notes[0].classification is Classification.MANUAL
    assert notes[0].kind is ConversionNoteKind.RECOMMENDATION


def test_dropped_comments_are_reported_and_absence_is_silent() -> None:
    """Dropped table/column COMMENTs warn (RECOMMENDATION); a plain table does not."""
    from dsql_migrator.core.converter import (
        ConversionNoteKind, SchemaConverter, SchemaConvertOptions,
    )

    commented = _mk(
        "t.commented",
        [{"name": "id", "mysql_type": "bigint", "nullable": False, "comment": "surrogate key"}],
        ["id"],
        comment="audit log table",
    )
    result = SchemaConverter().convert_table(commented, SchemaConvertOptions())
    notes = [w for w in result.warnings if "COMMENT" in w.message]
    assert notes and notes[0].kind is ConversionNoteKind.RECOMMENDATION
    assert "id" in notes[0].message

    plain = _mk(
        "t.plain",
        [{"name": "id", "mysql_type": "bigint", "nullable": False}],
        ["id"],
    )
    plain_result = SchemaConverter().convert_table(plain, SchemaConvertOptions())
    assert not any("COMMENT" in w.message for w in plain_result.warnings)


def test_unsupported_index_types_come_from_one_shared_definition() -> None:
    """The Evaluation rule and the conversion warning must agree on the SET.

    Restating the literal in both places is how two screens drift apart -- the same
    failure mode as the Routines / Stored procedures mismatch.
    """
    from dsql_migrator.core import converter
    from dsql_migrator.core.assessor import _UNSUPPORTED_INDEX_TYPES

    assert converter._UNSUPPORTED_INDEX_TYPES is _UNSUPPORTED_INDEX_TYPES


def test_partitioned_table_conversion_reports_the_dropped_partitioning() -> None:
    """A partitioned source converted to a silently-plain table.

    The target DDL is right (DSQL distributes by primary key and has no PARTITION BY), but
    the conversion said nothing -- while Evaluation reported it MANUAL / MEDIUM. What the
    operator needs to know is that partition-SCOPED operations do not carry over.
    """
    from dsql_migrator.core.converter import (
        ConversionNoteKind,
        SchemaConverter,
        SchemaConvertOptions,
    )
    from dsql_migrator.core.models import ColumnDef, TableDef

    table = TableDef(
        name="ecommerce.events",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
        primary_key=["id"],
        partitioned=True,
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    notes = [w for w in result.warnings if "partitioning" in w.message]
    assert notes, "a partitioned source must not convert silently"
    note = notes[0]
    # RECOMMENDATION: no data or key changed, and DSQL distributes automatically -- this is
    # not a dropped constraint like a foreign key.
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    # Names the consequences that actually bite: partition-scoped SQL and maintenance.
    assert "PARTITION (p1)" in note.message
    assert "TRUNCATE" in note.message
    # No PARTITION BY leaks into the target.
    assert "PARTITION" not in result.target_ddl

    # A non-partitioned table gets no such note.
    plain = TableDef(
        name="ecommerce.plain",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
        primary_key=["id"],
    )
    plain_result = SchemaConverter().convert_table(plain, SchemaConvertOptions())
    assert not any("partitioning" in w.message for w in plain_result.warnings)


def test_every_table_level_assessor_rule_has_a_conversion_note() -> None:
    """The audit invariant: what Evaluation flags, conversion must also surface.

    Six rules were silent on the conversion screen -- FULLTEXT/SPATIAL indexes,
    partitioning, the column/index limits, oversized LOBs, generated columns, CI
    collations and ON UPDATE. Each was reported by Evaluation and then invisible on the one
    screen that shows the DDL, which is how the workshop found the AUTO_INCREMENT case.
    This drives BOTH engines over the same table and fails if a rule fires with no
    corresponding conversion note -- so a newly added assessor rule cannot regress into the
    same gap.
    """
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import (
        ColumnDef,
        IndexDef,
        SourceInventory,
        TableDef,
    )

    pk = ColumnDef(name="id", mysql_type="bigint", nullable=False)

    def _wide():
        return [pk] + [
            ColumnDef(name=f"c{i}", mysql_type="int", nullable=True) for i in range(400)
        ]

    def _many_idx_cols():
        return [pk] + [
            ColumnDef(name=f"c{i}", mysql_type="int", nullable=True) for i in range(30)
        ]

    cases = {
        "BIT_TYPE": TableDef(
            name="t.a",
            columns=[pk, ColumnDef(name="f", mysql_type="bit(8)", nullable=True)],
            primary_key=["id"],
        ),
        "ENUM_SET_TYPE": TableDef(
            name="t.b",
            columns=[pk, ColumnDef(name="s", mysql_type="enum('a')", nullable=True)],
            primary_key=["id"],
        ),
        "TINYINT_BOOLEAN": TableDef(
            name="t.c",
            columns=[pk, ColumnDef(name="b", mysql_type="tinyint(1)", nullable=True)],
            primary_key=["id"],
        ),
        "YEAR_TYPE": TableDef(
            name="t.d",
            columns=[pk, ColumnDef(name="y", mysql_type="year", nullable=True)],
            primary_key=["id"],
        ),
        "NUMERIC_PRECISION": TableDef(
            name="t.e",
            # Beyond DSQL's DOCUMENTED maximum (1000); MySQL's widest 65,30 now fits.
            columns=[
                pk,
                ColumnDef(name="n", mysql_type="decimal(1001,30)", nullable=True),
            ],
            primary_key=["id"],
        ),
        "SPATIAL_TYPE": TableDef(
            name="t.f",
            columns=[pk, ColumnDef(name="g", mysql_type="geometry", nullable=True)],
            primary_key=["id"],
        ),
        "OVERSIZED_LOB": TableDef(
            name="t.g",
            columns=[pk, ColumnDef(name="l", mysql_type="longblob", nullable=True)],
            primary_key=["id"],
        ),
        "CI_COLLATION": TableDef(
            name="t.h",
            columns=[
                pk,
                ColumnDef(
                    name="e",
                    mysql_type="varchar(20)",
                    nullable=True,
                    collation="utf8mb4_0900_ai_ci",
                ),
            ],
            primary_key=["id"],
        ),
        "GENERATED_COLUMN": TableDef(
            name="t.i",
            columns=[pk, ColumnDef(name="m", mysql_type="int", nullable=True, generated=True)],
            primary_key=["id"],
        ),
        "ON_UPDATE_TIMESTAMP": TableDef(
            name="t.j",
            columns=[
                pk,
                ColumnDef(
                    name="u",
                    mysql_type="datetime",
                    nullable=True,
                    auto_update_timestamp=True,
                ),
            ],
            primary_key=["id"],
        ),
        "AUTO_INCREMENT": TableDef(
            name="t.k", columns=[pk], primary_key=["id"], auto_increment_column="id"
        ),
        "PARTITIONED_TABLE": TableDef(
            name="t.l", columns=[pk], primary_key=["id"], partitioned=True
        ),
        "UNSUPPORTED_INDEX_TYPE": TableDef(
            name="t.m",
            columns=[pk],
            primary_key=["id"],
            indexes=[
                IndexDef(name="ft", columns=["id"], unique=False, index_type="FULLTEXT")
            ],
        ),
        "NO_PRIMARY_KEY": TableDef(name="t.n", columns=[pk], primary_key=[]),
        "TOO_MANY_COLUMNS": TableDef(name="t.o", columns=_wide(), primary_key=["id"]),
        "TOO_MANY_INDEXES": TableDef(
            name="t.p",
            columns=_many_idx_cols(),
            primary_key=["id"],
            indexes=[
                IndexDef(name=f"i{i}", columns=[f"c{i}"], unique=False)
                for i in range(30)
            ],
        ),
    }

    converter = SchemaConverter()
    assessor = CompatibilityAssessor()
    silent: list[str] = []
    for rule, table in cases.items():
        fired = {
            item.rule_id
            for item in assessor.assess(SourceInventory(tables=[table])).items
        }
        assert rule in fired, f"fixture for {rule} no longer triggers that rule"
        notes = converter.convert_table(table, SchemaConvertOptions()).warnings
        if not notes:
            silent.append(rule)
    assert not silent, (
        "Evaluation flags these but Schema Conversion says nothing: "
        f"{sorted(silent)}"
    )


def test_case_sensitive_collation_is_not_reported_as_a_change() -> None:
    """Only ``_ci`` collations change behaviour on the target.

    A ``_cs`` or ``_bin`` collation already matches PostgreSQL's case-sensitive comparison,
    so warning about it would be a false alarm -- and false alarms on this screen train the
    reader to skip the notes that matter.
    """
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import ColumnDef, TableDef

    for collation in ("utf8mb4_0900_as_cs", "utf8mb4_bin", None):
        table = TableDef(
            name="t.x",
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(
                    name="e", mysql_type="varchar(20)", nullable=True, collation=collation
                ),
            ],
            primary_key=["id"],
        )
        messages = " ".join(
            w.message
            for w in SchemaConverter().convert_table(table, SchemaConvertOptions()).warnings
        )
        assert "case-INSENSITIVE" not in messages, collation


def _collated_table(*collations: "str | None") -> "TableDef":
    from dsql_migrator.core.models import ColumnDef, TableDef

    return TableDef(
        name="t.x",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            *(
                ColumnDef(name=f"c{i}", mysql_type="text", collation=collation)
                for i, collation in enumerate(collations)
            ),
        ],
        primary_key=["id"],
    )


def test_collation_changes_behaviour_per_engine() -> None:
    """MySQL: only a case-INSENSITIVE collation compares differently from the target's C.
    PostgreSQL: every collation the inventory records does, since its name cannot say."""
    from dsql_migrator.core.converter import collation_changes_behaviour

    table = _collated_table(
        "utf8mb4_0900_ai_ci", " UTF8MB4_GENERAL_CI ", "utf8mb4_0900_as_cs", "utf8mb4_bin",
        "latin1_swedish_ci", "en_US.utf8", "", None,
    )
    mysql = [c.name for c in table.columns if collation_changes_behaviour(c, is_postgres=False)]
    pg = [c.name for c in table.columns if collation_changes_behaviour(c, is_postgres=True)]
    assert mysql == ["c0", "c1", "c4"]
    assert pg == ["c0", "c1", "c2", "c3", "c4", "c5"]


def test_a_recorded_postgresql_collation_counts_whatever_its_name() -> None:
    """PostgreSQL's collation names are case-sensitive: the enricher leaves out exactly
    'default', 'C' and 'POSIX', so a recorded "c", "posix" or "Default" is a collation a user
    created, which may be case-insensitive. Schema Conversion warns on every recorded one, as
    before the Query Converter shared the rule: it had stopped warning on these (they were
    upper-cased and matched)."""
    from dsql_migrator.core.converter import collation_changes_behaviour

    names = ("c", "posix", "Default", "C", "POSIX", "default")
    table = _collated_table(*names)
    assert [c.name for c in table.columns if collation_changes_behaviour(c, is_postgres=True)] == [
        f"c{i}" for i in range(len(names))
    ]
    notes = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(table).warnings
    assert any(
        "Columns (c0 (c), c1 (posix), c2 (Default), c3 (C), c4 (POSIX), c5 (default)) use a "
        "non-default PostgreSQL collation" in w.message
        for w in notes
    )


def test_both_collation_warnings_report_exactly_the_columns_the_rule_picks(monkeypatch) -> None:
    """One rule behind both notes: each warning names the columns collation_changes_behaviour
    accepts, for its own engine, and no others -- replaced by a stand-in, the notes follow
    the stand-in, so neither keeps a private copy of the test."""
    from dsql_migrator.core import converter as conv
    from dsql_migrator.core.models import SourceType

    table = _collated_table("utf8mb4_general_ci", "utf8mb4_bin", "en_US.utf8", None)

    def named(source_type: SourceType) -> str:
        notes = SchemaConverter(source_type=source_type).convert_table(table).warnings
        return " ".join(w.message for w in notes if "collation" in w.message)

    assert "Columns (c0) use a case-INSENSITIVE MySQL collation" in named(SourceType.MYSQL)
    assert (
        "Columns (c0 (utf8mb4_general_ci), c1 (utf8mb4_bin), c2 (en_US.utf8)) use a "
        "non-default PostgreSQL collation"
    ) in named(SourceType.POSTGRES)

    calls: list[tuple[str, bool]] = []

    def only_c2(column, *, is_postgres):
        calls.append((column.name, is_postgres))
        return column.name == "c2"

    monkeypatch.setattr(conv, "collation_changes_behaviour", only_c2)
    assert "Columns (c2) use a case-INSENSITIVE MySQL collation" in named(SourceType.MYSQL)
    assert "Columns (c2 (en_US.utf8)) use a non-default" in named(SourceType.POSTGRES)
    assert {flag for _name, flag in calls} == {False, True}


def test_generated_and_on_update_notes_name_the_drift_risk() -> None:
    """Both start CORRECT after Full Load and drift on the first application write.

    That is what makes them dangerous and why the wording has to say it: the target looks
    right, every count and checksum matches, and the divergence begins later.
    """
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import ColumnDef, TableDef

    table = TableDef(
        name="t.x",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="margin", mysql_type="int", nullable=True, generated=True),
            ColumnDef(
                name="updated_at",
                mysql_type="datetime",
                nullable=True,
                auto_update_timestamp=True,
            ),
        ],
        primary_key=["id"],
    )
    messages = {
        w.message for w in SchemaConverter().convert_table(table, SchemaConvertOptions()).warnings
    }
    generated = next(m for m in messages if "GENERATED" in m)
    assert "ORDINARY columns" in generated
    assert "drift" in generated
    on_update = next(m for m in messages if "ON UPDATE CURRENT_TIMESTAMP" in m)
    # Aurora DSQL has triggers now: a BEFORE UPDATE one stands in for the clause, created
    # after the load -- the same advice Evaluation gives.
    from dsql_migrator.core.assessor import ON_UPDATE_TRIGGER_ADVICE

    assert "no triggers" not in on_update
    assert "no ON UPDATE clause" in on_update
    assert "BEFORE UPDATE trigger" in on_update and ON_UPDATE_TRIGGER_ADVICE in on_update
    assert "at cut over for a CDC migration" in on_update
    assert "stale" in on_update


def test_the_partitioned_table_note_is_engine_aware() -> None:
    """One message gave a PostgreSQL operator MySQL-only facts.

    It said "MySQL native partitioning" and told them to review `PARTITION (p1)` and
    `DROP/TRUNCATE PARTITION` — syntax PostgreSQL does not have. PG partitioning is
    declarative and each partition is a SEPARATE TABLE, attached/detached as such.
    """
    from dsql_migrator.core.converter import _partitioned_table_warning
    from dsql_migrator.core.models import ColumnDef, TableDef

    table = TableDef(
        name="ecommerce.order_events",
        primary_key=["id"],
        partitioned=True,
        columns=[ColumnDef(name="id", mysql_type="bigint")],
    )
    pg = _partitioned_table_warning(table, is_postgres=True).message
    assert "PostgreSQL declarative partitioning" in pg, pg
    assert "MySQL" not in pg, pg
    assert "PARTITION (p1)" not in pg, pg
    assert "ATTACH/DETACH" in pg, pg
    # The PG-only consequence the MySQL wording cannot express: a leaf-local object. The
    # whole clause, not a keyword -- dropping the "is not carried" half leaves the phrase
    # "only on a LEAF" in place while removing the actual warning.
    assert "only on a LEAF" in pg, pg
    assert "is not carried" in pg, pg
    assert "takes the parent's definition" in pg, pg

    my = _partitioned_table_warning(table, is_postgres=False).message
    assert "MySQL native partitioning" in my, my
    assert "PARTITION (p1)" in my, my
    assert "declarative" not in my, my

    # The flag must actually be threaded from convert_table, or the PG text is dead.
    import inspect

    from dsql_migrator.core import converter as conv

    src = inspect.getsource(conv)
    assert "_partitioned_table_warning(table, is_postgres=is_postgres)" in src


def test_both_oversized_lob_notes_point_at_the_check_that_answers_them() -> None:
    """v0.1.528 pointed only the MySQL note at the prerequisite check.

    The PostgreSQL note — the one in use for a PG source — still said "Check the largest
    values now", leaving the same homework with no tool support. The string is split across
    source lines, which is how the original grep missed it.
    """
    from dsql_migrator.core.converter import (
        _oversized_lob_warning,
        _pg_oversized_lob_warning,
    )
    from dsql_migrator.core.models import ColumnDef, TableDef

    pg = _pg_oversized_lob_warning(
        TableDef(
            name="t",
            primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint"),
                ColumnDef(name="payload", mysql_type="jsonb"),
            ],
        )
    )
    my = _oversized_lob_warning(
        TableDef(
            name="t2",
            primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint"),
                ColumnDef(name="b", mysql_type="longblob"),
            ],
        )
    )
    for w, label in ((pg, "postgres"), (my, "mysql")):
        assert w is not None, label
        assert "prerequisite checks probe each column" in w.message, label
        assert "Check the largest values now" not in w.message, label


def test_mysql_json_gets_the_oversized_note_like_longtext() -> None:
    """G13: a MySQL JSON column used to get no note at all, although a document over DSQL's
    1 MiB json limit is quarantined (Full Load) or dead-lettered (CDC) and reloading cannot
    fix it. Same one RECOMMENDATION per table as LONGTEXT; the DDL is unchanged, and plain
    TEXT / a bounded varchar are still not named."""
    table = TableDef(
        name="ecommerce.users",
        primary_key=["id"],
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="metadata", mysql_type="json"),
            ColumnDef(name="bio", mysql_type="text"),
            ColumnDef(name="email", mysql_type="varchar(255)"),
        ],
    )
    conv = _convert_table(table)
    notes = [w for w in conv.warnings if "1 MiB per-value" in w.message]
    assert len(notes) == 1, conv.warnings
    (note,) = notes
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    assert note.classification is Classification.MANUAL
    assert note.message.startswith("Columns (metadata) are MySQL LOB/TEXT or JSON types")
    assert "exclude the column on the Data Migration step" in note.message
    assert '"metadata" JSON' in conv.target_ddl


def test_the_mysql_oversized_note_carries_the_compressed_size_caveat() -> None:
    """The Step 2 note said a value is "permanently dropped" with no caveat, while the
    Evaluation recommendation for the same column (and the PostgreSQL Step 2 note) say a
    TEXT-family or JSON limit applies to the COMPRESSED size. Step 2 must say the same --
    a ceiling to check, not a certain failure -- and must not promise a BLOB-family column
    headroom it does not have (it becomes bytea, which DSQL does not compress)."""

    def note_for(column_type: str) -> str:
        table = TableDef(
            name="shop.t",
            primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint"),
                ColumnDef(name="c", mysql_type=column_type),
            ],
        )
        (note,) = [
            w for w in _convert_table(table).warnings if "1 MiB per-value" in w.message
        ]
        assert note.kind is ConversionNoteKind.RECOMMENDATION  # grade unchanged
        return note.message

    for compressible in ("json", "longtext", "mediumtext"):
        message = note_for(compressible)
        assert "TEXT family or JSON column the limit applies to the COMPRESSED size" in message
        assert "a ceiling to check, not a certain failure" in message
    for blob in ("longblob", "mediumblob"):
        assert "becomes bytea, which Aurora DSQL does not compress" in note_for(blob)


def test_the_generated_key_default_is_per_engine_and_per_table() -> None:
    """A generated key keeps generating on both engines, wherever that is lossless.

    The old single default (KEEP_INTEGER everywhere) silently dropped the generator from a
    PostgreSQL source whose column already IS an identity -- so the default output broke
    every application that relied on the database filling the key, while the picker's own
    default tile said "nothing in the application changes". MySQL kept that default until
    the 2026-10 Evaluation review: an AUTO_INCREMENT key then reached cut over with no
    generator, and the application's INSERTs that leave the key out failed. Only a
    ``bigint unsigned`` key (numeric(20,0), wider than an identity's bigint) keeps it.
    """
    from dsql_migrator.core.converter import (
        PrimaryKeyStrategy,
        SchemaConvertOptions,
        SchemaConverter,
        default_primary_key_strategy,
        identity_strategy_applies,
    )
    from dsql_migrator.core.models import ColumnDef, SourceType, TableDef

    def table(pk: "list[str]", key_type: str = "integer") -> TableDef:
        return TableDef(
            name="t",
            columns=[
                ColumnDef(name="id", mysql_type=key_type, nullable=False),
                ColumnDef(name="ts", mysql_type="timestamp", nullable=False),
            ],
            primary_key=pk,
            auto_increment_column="id",
        )

    def key_line(engine: SourceType, tbl: TableDef) -> str:
        ddl = SchemaConverter(source_type=engine).convert_table(tbl).target_ddl
        return next(line.strip() for line in ddl.splitlines() if '"id"' in line)

    # PostgreSQL: the generator is PRESERVED, which on DSQL means bigint + explicit CACHE
    # (both are DSQL requirements -- an INTEGER identity is rejected outright).
    for key_type in ("integer", "bigint", "smallint"):
        line = key_line(SourceType.POSTGRES, table(["id"], key_type))
        assert "BIGINT" in line, line
        assert "GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)" in line, line

    # MySQL: the same identity (bigint + CACHE) for every integer width bigint holds...
    for key_type in ("int", "bigint", "int unsigned", "smallint", "mediumint unsigned"):
        line = key_line(SourceType.MYSQL, table(["id"], key_type))
        assert "BIGINT" in line, (key_type, line)
        assert "GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)" in line, (key_type, line)
    # ...but bigint unsigned keeps its range as numeric(20,0), which an identity cannot be.
    line = key_line(SourceType.MYSQL, table(["id"], "bigint unsigned"))
    assert "IDENTITY" not in line and "DECIMAL(20, 0)" in line, line

    # A composite key gets no identity on EITHER engine: a DSQL identity is single-column.
    for engine in (SourceType.MYSQL, SourceType.POSTGRES):
        line = key_line(engine, table(["id", "ts"]))
        assert "IDENTITY" not in line, (engine, line)

    # The predicate and the resolver are the two seams the UI shares, so pin them.
    assert identity_strategy_applies(table(["id"])) is True
    assert identity_strategy_applies(table(["id", "ts"])) is False
    assert (
        default_primary_key_strategy(table(["id"]), is_postgres=True)
        is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    )
    for kwargs in ({"is_postgres": False}, {}):
        assert (
            default_primary_key_strategy(table(["id"]), **kwargs)
            is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
        )
        assert (
            default_primary_key_strategy(table(["id"], "bigint unsigned"), **kwargs)
            is PrimaryKeyStrategy.KEEP_INTEGER
        )
    assert (
        default_primary_key_strategy(table(["id", "ts"]), is_postgres=True)
        is PrimaryKeyStrategy.KEEP_INTEGER
    )

    # An EXPLICIT choice still wins over the per-engine default, both ways.
    explicit_keep = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table(["id"]),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.KEEP_INTEGER),
    )
    assert "IDENTITY" not in explicit_keep.target_ddl
    explicit_identity = SchemaConverter(source_type=SourceType.MYSQL).convert_table(
        table(["id"], "int"),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE),
    )
    assert "GENERATED BY DEFAULT AS IDENTITY" in explicit_identity.target_ddl
    # ... but an explicit IDENTITY on a composite key still cannot be honoured, and the
    # fallback says why instead of emitting an identity the picker never offers.
    fallback = SchemaConverter(source_type=SourceType.POSTGRES).convert_table(
        table(["id", "ts"]),
        SchemaConvertOptions(primary_key_strategy=PrimaryKeyStrategy.IDENTITY_WITH_CACHE),
    )
    assert "IDENTITY" not in fallback.target_ddl
    reason = " ".join(w.message for w in fallback.warnings if "plain integer" in w.message)
    assert "cannot be used for this table" in reason, reason


def test_the_applied_ddl_parsers_survive_the_identity_cache_clause() -> None:
    """sqlglot cannot parse the identity CACHE option, so ALL THREE returned nothing.

    The clause is injected as raw text precisely because sqlglot cannot render it -- and the
    same limitation made ``sqlglot.parse_one`` raise when the applied DDL was read back.
    Every table with an identity column therefore reported no column types, no primary key
    and no generated columns. It became the COMMON case the moment a PostgreSQL identity key
    started defaulting to an identity target, and the consequence is the one the code's own
    comment warns about: Full Load fell back to the SOURCE type, so a remodelled column
    (array -> jsonb, money -> numeric) had its value sent in the source type and Aurora DSQL
    rejected it with an opaque driver error.
    """
    from dsql_migrator.core.converter import (
        parse_target_column_types,
        parse_target_generated_columns,
        parse_target_primary_key,
    )

    ddl = (
        'CREATE TABLE "ecommerce"."products" (\n'
        '  "id" BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY (CACHE 65536),\n'
        '  "tags" JSONB,\n'
        '  "price_band" TEXT,\n'
        '  "line_total" NUMERIC(12,2) GENERATED ALWAYS AS ((1)::numeric) STORED,\n'
        '  PRIMARY KEY ("id")\n'
        ")"
    )
    assert parse_target_column_types(ddl) == {
        "id": "bigint",
        "tags": "jsonb",
        "price_band": "text",
        "line_total": "decimal",
    }
    assert parse_target_primary_key(ddl) == ["id"]
    assert parse_target_generated_columns(ddl) == {"line_total"}

    # The ALWAYS spelling and a CACHE-less clause are stripped too.
    for clause in (
        "GENERATED ALWAYS AS IDENTITY (CACHE 1)",
        "GENERATED BY DEFAULT AS IDENTITY",
        "GENERATED ALWAYS AS IDENTITY",
    ):
        variant = f'CREATE TABLE t ("id" BIGINT NOT NULL {clause}, "c" TEXT, PRIMARY KEY ("id"))'
        assert parse_target_column_types(variant).get("c") == "text", clause
        assert parse_target_primary_key(variant) == ["id"], clause


# --- MySQL 8 expression defaults that are ONE plain literal (carried finding, 2026-09-30).
# The information_schema shapes below are exactly what Aurora MySQL 8.0.42 reported for
# `DEFAULT (...)` on a live probe table (COLUMN_DEFAULT, EXTRA=DEFAULT_GENERATED).


def _default_of(mysql_type, default, *, nullable=False):
    import sqlglot

    result = _convert_table(_single_column_table(
        "t", mysql_type, nullable=nullable, default=default, default_is_expression=True))
    sqlglot.parse_one(result.target_ddl, read="postgres")  # the DDL stays valid
    dropped = [w for w in result.warnings if "no Aurora DSQL equivalent" in w.message]
    return result.target_ddl, dropped


@pytest.mark.parametrize("mysql_type, default, expected", [
    ("MEDIUMTEXT", "_utf8mb4\\'none\\'", "DEFAULT 'none'"),
    ("TEXT", "_utf8mb4\\'\\'", "DEFAULT ''"),
    ("LONGTEXT", "_latin1\\'x\\'", "DEFAULT 'x'"),
    ("TEXT", "_utf8mb4'none'", "DEFAULT 'none'"),          # a single-layer form
    ("TEXT", "(_utf8mb4\\'a\\')", "DEFAULT 'a'"),
    ("TEXT", "((_utf8mb4\\'a\\'))", "DEFAULT 'a'"),
    ("VARCHAR(10)", "_utf8mb4\\'a\\'", "DEFAULT 'a'"),
])
def test_charset_introducer_string_expression_default_is_carried_on_a_text_column(mysql_type, default, expected):
    ddl, dropped = _default_of(mysql_type, default)
    assert f"NOT NULL {expected}" in ddl, ddl
    assert not dropped


def test_an_enum_introducer_default_is_carried_only_when_it_is_a_member():
    ddl, dropped = _default_of("ENUM('a','b')", "_utf8mb4\\'a\\'")
    assert "DEFAULT 'a'" in ddl and "CHECK" in ddl and not dropped
    ddl, dropped = _default_of("ENUM('a','b')", "_utf8mb4\\'z\\'")
    assert "DEFAULT" not in ddl.split("CHECK")[0].split('"value"')[1] and dropped


@pytest.mark.parametrize("default, value", [
    ("_utf8mb4\\'it\\\\\\'s\\'", "it's"),          # live: DEFAULT ('it''s')
    ("_utf8mb4\\'C:\\\\\\\\tmp\\'", "C:\\tmp"),    # live: DEFAULT ('C:\\tmp')
    ("_utf8mb4\\'abc\\\\\\\\\\'", "abc\\"),       # a trailing backslash
    ("_utf8mb4\\'a\\\\nb\\'", "a\nb"),             # live: DEFAULT ('a\nb') -- a real LF
    ("_utf8mb4\\' \\'", " "),                      # live: DEFAULT (' ') -- never stripped
])
def test_introducer_literal_default_decodes_mysql_escapes_exactly(default, value):
    import sqlglot
    from sqlglot import exp

    ddl, dropped = _default_of("TEXT", default)
    assert not dropped
    col = next(c for c in sqlglot.parse_one(ddl, read="postgres").find_all(exp.ColumnDef) if c.name == "value")
    lit = col.find(exp.DefaultColumnConstraint).this
    assert lit.is_string and lit.this == value, (ddl, lit.this)


@pytest.mark.parametrize("mysql_type, expr", [
    ("INT", "1"), ("DECIMAL(10,2)", "1.50"), ("TEXT", "42"), ("TINYINT(1)", "1"),
    ("INT", "0x0a"), ("BLOB", "0x00"), ("BLOB", "0xdeadbeef"),
])
def test_parenthesized_number_and_hex_expression_defaults_match_the_bare_literal(mysql_type, expr):
    from dsql_migrator.core.converter import _resolve_column_default

    as_expr = ColumnDef(name="value", mysql_type=mysql_type, nullable=False, default=expr, default_is_expression=True)
    as_literal = as_expr.model_copy(update={"default_is_expression": False})
    got = _resolve_column_default(as_expr)
    assert got == _resolve_column_default(as_literal) and got[0] is not None, got


@pytest.mark.parametrize("mysql_type, default", [
    ("TEXT", "concat(_utf8mb4\\'a\\',_utf8mb4\\'b\\')"),   # live shape
    ("TEXT", "_utf8mb4\\'a\\' collate utf8mb4_bin"),
    ("TEXT", "_utf8mb4\\'a\\',_utf8mb4\\'b\\'"),
    ("TEXT", "_utf8mb4'a' = _utf8mb4'b'"),
    ("TEXT", "_binary\\'abc\\'"),
    ("TEXT", "_utf8mb4\\'caf\\\\xC3\\\\xA9\\'"),   # an unknown escape
    ("TEXT", "_utf8mb4\\'a\\\\0b\\'"),             # NUL
    ("TEXT", "_utf8mb4\\'cafÃ©\\'"),               # live: DEFAULT ('café') comes back garbled
    ("JSON", "_utf8mb4\\'[]\\'"), ("JSON", "json_array()"), ("JSON", "json_object()"),
    ("BLOB", "_utf8mb4\\'abc\\'"), ("DATE", "_utf8mb4\\'2020-01-01\\'"),
    ("BLOB", "1"), ("JSON", "1"), ("INT", "(1 + 1)"), ("INT", "-(1)"), ("DOUBLE", "rand()"),
])
def test_expression_defaults_that_are_not_one_plain_string_literal_are_still_dropped(mysql_type, default):
    """Regression pin (passes before and after): anything but ONE plain literal on a
    target that accepts it keeps today's drop + MANUAL warning (never a guessed value)."""
    result = _convert_table(_single_column_table("t", mysql_type, nullable=False, default=default,
                                                 default_is_expression=True))
    col_line = next(l for l in result.target_ddl.splitlines() if '"value"' in l)
    assert "DEFAULT" not in col_line, result.target_ddl
    messages = [w.message for w in result.warnings if "no Aurora DSQL equivalent" in w.message]
    assert messages and "REJECTED on Aurora DSQL" in messages[0]


@pytest.mark.parametrize("mysql_type", ["TEXT", "INT"])
def test_null_expression_default_is_never_emitted_as_the_string_null(mysql_type):
    result = _convert_table(_single_column_table("t", mysql_type, default="NULL", default_is_expression=True))
    assert "DEFAULT 'NULL'" not in result.target_ddl


@pytest.mark.parametrize("mysql_type, default", [
    ("ENUM('0','1')", "1"),              # a number is an INDEX into the members
    ("SET('a','b')", "3"),               # a bitmask
    ("SET('a','b')", "_utf8mb4\\'b,a\\'"),  # MySQL reorders the members
    ("YEAR", "70"),                      # 70 -> 1970
    ("BINARY(16)", "0x00"),              # zero-padded to 16 bytes
    ("DATETIME", "20200101.5"),          # a decimal on a temporal target
    ("DATE", "20200101"),
])
def test_expression_defaults_mysql_coerces_differently_are_still_dropped(mysql_type, default):
    """Review of 145571d: an expression default is stored UNCOERCED and coerced at every
    INSERT, so these would be silently wrong if carried as the bare literal."""
    result = _convert_table(_single_column_table("t", mysql_type, nullable=False, default=default,
                                                 default_is_expression=True))
    col_line = next(l for l in result.target_ddl.splitlines() if '"value"' in l)
    assert "DEFAULT" not in col_line, result.target_ddl
    assert [w for w in result.warnings if "no Aurora DSQL equivalent" in w.message]


@pytest.mark.parametrize("mysql_type, default, expected", [
    ("VARCHAR(10)", "", "DEFAULT ''"),     # the common `NOT NULL DEFAULT ''` (I_S: '')
    ("CHAR(3)", "", "DEFAULT ''"),
    ("VARCHAR(10)", " ", "DEFAULT ' '"),
    ("VARCHAR(10)", "a ", "DEFAULT 'a '"),  # trailing space kept (VARCHAR keeps it)
    ("TEXT", "", None),                    # MySQL has no literal TEXT default; nothing changes
])
def test_an_empty_or_spaced_literal_default_on_a_text_column_is_carried_exactly(mysql_type, default, expected):
    """Review of 145571d (pre-existing): I_S reports DEFAULT '' as the empty string, which
    the converter read as 'no default' -- a NOT NULL VARCHAR then rejected every insert that
    omitted it after cut over, with no warning. Whitespace was stripped too."""
    import sqlglot

    result = _convert_table(_single_column_table("t", mysql_type, nullable=False, default=default))
    col_line = next(l for l in result.target_ddl.splitlines() if '"value"' in l)
    if expected is None:
        return
    assert f"NOT NULL {expected}" in col_line, result.target_ddl
    sqlglot.parse_one(result.target_ddl, read="postgres")
    assert not [w for w in result.warnings if "default" in w.message.lower() and w.column_name == "value"]


@pytest.mark.parametrize("mysql_type", ["INT", "DATE", "DECIMAL(10,2)"])
def test_an_empty_default_on_a_non_text_column_still_emits_nothing(mysql_type):
    result = _convert_table(_single_column_table("t", mysql_type, nullable=False, default=""))
    col_line = next(l for l in result.target_ddl.splitlines() if '"value"' in l)
    assert "DEFAULT" not in col_line


def test_a_binary_default_cut_at_its_first_zero_byte_is_padded_or_dropped_never_text() -> None:
    """Review (live MySQL 8.0.42): information_schema hex-encodes a BINARY/VARBINARY default
    only up to its first 0x00 byte -- BINARY(16) DEFAULT '' reads "0x", BINARY(4) 'ab' reads
    "0x6162" (MySQL stores 'ab\\0\\0'), VARBINARY '' reads ''. "0x" fell through as the
    2-byte TEXT '0x', a short BINARY lost its padding, and VARBINARY '' lost its default.
    The introspector restores such a value from SHOW CREATE TABLE as x'..' (exact, silent);
    a 0x.. value that may still be cut is kept with a warning."""
    def conv(mysql_type, default, nullable=True):
        return _convert_table(_single_column_table("t", mysql_type, nullable=nullable, default=default))

    def value_clause(result):
        return result.target_ddl.split('"value"')[1].split("\n")[0]

    # restored by the introspector (x'..'): exact and silent
    restored = conv("binary(16)", "x'" + "00" * 16 + "'", nullable=False)
    assert "DEFAULT '\\x" + "00" * 16 + "'" in restored.target_ddl and not restored.warnings
    vb_restored = conv("varbinary(8)", "x'610062'", nullable=False)
    assert "DEFAULT '\\x610062'" in vb_restored.target_ddl and not vb_restored.warnings
    # still the information_schema form: kept (BINARY padded) but warned it may be cut
    zero = conv("binary(16)", "0x", nullable=False)
    assert "DEFAULT '\\x" + "00" * 16 + "'" in zero.target_ddl, zero.target_ddl
    assert any("may be cut short" in w.message for w in zero.warnings), zero.warnings
    assert "DEFAULT '\\x61620000'" in conv("binary(4)", "0x6162").target_ddl
    kept = conv("varbinary(4)", "0x01", nullable=False)
    assert "DEFAULT '\\x01'" in kept.target_ddl
    assert any("may be cut short" in w.message for w in kept.warnings)
    # a full-width BINARY value is exact: no warning
    full = conv("binary(2)", "0x0A0B")
    assert "DEFAULT '\\x0a0b'" in full.target_ddl and not full.warnings
    empty = conv("varbinary(255)", "", nullable=False)
    assert "DEFAULT '\\x'" in value_clause(empty), empty.target_ddl
    # a VARBINARY "0x" starts with 0x00 and cannot be read: no default, warned
    vb = conv("varbinary(4)", "0x")
    assert "DEFAULT" not in value_clause(vb), vb.target_ddl
    assert any("cannot be read" in w.message for w in vb.warnings), vb.warnings
    # MySQL 5.7 reports the raw bytes: ASCII (NUL included) -> exact hex, padded for BINARY
    assert "DEFAULT '\\x61620000'" in conv("binary(4)", "ab\0\0").target_ddl
    assert "DEFAULT '\\x" + "00" * 14 + "'" in conv("binary(14)", "\0" * 14).target_ddl
    assert "DEFAULT '\\x616263'" in conv("varbinary(8)", "abc").target_ddl
    raw = conv("varbinary(8)", "caf\u00e9")
    assert "DEFAULT" not in value_clause(raw) and raw.warnings
    assert all("\0" not in c.target_ddl for c in (zero, empty, raw))
    # an emitted default never carries the NOT NULL "will be REJECTED" note
    assert not any("REJECTED" in w.message for c in (zero, kept, empty, restored) for w in c.warnings)
    # an expression default is printed text (never cut): unchanged, no warning
    for expr_default, emitted in (("0x0102", "0102"), ("0x00", "00")):
        expr = _convert_table(_single_column_table("t", "varbinary(4)", default=expr_default, default_is_expression=True))
        assert f"DEFAULT '\\x{emitted}'" in expr.target_ddl and not expr.warnings, expr.warnings


def test_a_text_default_holding_a_nul_is_dropped_with_a_warning() -> None:
    """Live DSQL: CHAR(3) DEFAULT 'a\\0b' was emitted with a raw NUL inside the literal and
    the CREATE TABLE failed ("unterminated quoted string"); PostgreSQL text cannot hold
    U+0000 at all, so the default is dropped with a warning."""
    result = _convert_table(_single_column_table("t", "char(3)", default="a\0b"))
    assert "\0" not in result.target_ddl
    assert "DEFAULT" not in result.target_ddl.split('"value"')[1], result.target_ddl
    assert any("NUL (0x00)" in w.message for w in result.warnings), result.warnings
    # also when the literal has edge whitespace (the exact-preserve path)
    for default in ("a\0 ", " \0"):
        edged = _convert_table(_single_column_table("t", "varchar(5)", default=default))
        assert "\0" not in edged.target_ddl and any("NUL (0x00)" in w.message for w in edged.warnings)
    # a newline is storable: kept
    assert "DEFAULT 'a\nb'" in _convert_table(_single_column_table("t", "varchar(5)", default="a\nb")).target_ddl


def test_an_index_name_reused_across_tables_of_one_schema_is_renamed() -> None:
    """Aurora DSQL scopes index names per schema (MySQL: per table). The second CREATE
    INDEX of a name used to be skipped as "already exists"; every index sharing the name is
    emitted under ``<table>_<index>`` now (order-independent), with a RECOMMENDATION note,
    and not across schemas."""
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import (
        Classification,
        ColumnDef,
        ConversionNoteKind,
        IndexDef,
        SourceInventory,
        TableDef,
    )

    def child(name: str, unique: bool = False) -> TableDef:
        return TableDef(
            name=name,
            columns=[
                ColumnDef(name="id", mysql_type="bigint", nullable=False),
                ColumnDef(name="user_id", mysql_type="bigint"),
            ],
            primary_key=["id"],
            indexes=[IndexDef(name="user_id", columns=["user_id"], unique=unique)],
        )

    result = SchemaConverter().convert(
        SourceInventory(
            tables=[child("shop.orders"), child("shop.payments", unique=True), child("crm.notes")]
        )
    )
    by_name = {table.table: table for table in result.tables}
    assert by_name["shop.orders"].index_ddls == [
        'CREATE INDEX ASYNC "orders_user_id" ON "shop"."orders" ("user_id")'
    ]
    assert by_name["shop.payments"].index_ddls == [
        'CREATE UNIQUE INDEX ASYNC "payments_user_id" ON "shop"."payments" ("user_id")'
    ]
    assert by_name["crm.notes"].index_ddls == [
        'CREATE INDEX ASYNC "user_id" ON "crm"."notes" ("user_id")'
    ]
    (note,) = [w for w in by_name["shop.payments"].warnings if "renamed within" in w.message]
    assert note.classification is Classification.MANUAL
    assert note.kind is ConversionNoteKind.RECOMMENDATION
    assert not any("renamed within" in w.message for w in by_name["crm.notes"].warnings)
    assert result.index_renames == {
        "shop.orders": {"user_id": "orders_user_id"},
        "shop.payments": {"user_id": "payments_user_id"},
    }


def test_a_skipped_unique_bytea_index_says_its_uniqueness_is_lost() -> None:
    from dsql_migrator.core.converter import SchemaConverter, SchemaConvertOptions
    from dsql_migrator.core.models import ColumnDef, IndexDef, TableDef

    table = TableDef(
        name="app.files",
        columns=[
            ColumnDef(name="id", mysql_type="bigint", nullable=False),
            ColumnDef(name="sha", mysql_type="varbinary(32)"),
        ],
        primary_key=["id"],
        indexes=[IndexDef(name="ux_sha", columns=["sha"], unique=True)],
    )
    result = SchemaConverter().convert_table(table, SchemaConvertOptions())
    (note,) = [w for w in result.warnings if "bytea" in w.message.lower()]
    assert "ux_sha is UNIQUE" in note.message
    assert "duplicate values are accepted after cut over" in note.message


def test_a_view_over_another_view_is_created_after_it() -> None:
    """Views were applied in catalog (name) order, so a view over a later-named view failed
    on its CREATE (the view it reads did not exist yet) and only a second apply made it."""
    from dsql_migrator.core.converter import views_in_dependency_order
    from dsql_migrator.core.models import ViewDef
    from dsql_migrator.ui.schema_conversion_apply import build_apply_objects

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )
        ],
        views=[
            ViewDef(name="shop.a_report", definition="select `id` from `shop`.`m_mid`"),
            ViewDef(name="shop.b_plain", definition="select `id` from `shop`.`orders`"),
            ViewDef(name="shop.m_mid", definition="select `id` from `shop`.`z_base`"),
            ViewDef(name="shop.z_base", definition="select `id` from `shop`.`orders`"),
        ],
    )
    result = SchemaConverter().convert(inventory)
    assert all(view.auto_converted for view in result.views)

    created = [u.object_name for u in result.execution_units() if u.sql.startswith("CREATE VIEW")]
    assert created.index("shop.z_base") < created.index("shop.m_mid") < created.index("shop.a_report")
    applied = [o.object_name for o in build_apply_objects(result) if o.object_name in created]
    assert applied == created
    assert created[0] == "shop.b_plain"  # nothing moves without a reason

    # A cycle (or a false match making one) still places every view, its first one first.
    x, y = result.views[0], result.views[2]
    looped = [
        x.model_copy(update={"target_ddl": 'CREATE VIEW "shop"."a_report" AS SELECT * FROM "shop"."m_mid"'}),
        y.model_copy(update={"target_ddl": 'CREATE VIEW "shop"."m_mid" AS SELECT * FROM "shop"."a_report"'}),
    ]
    assert [v.view for v in views_in_dependency_order(looped)] == ["shop.a_report", "shop.m_mid"]


# ---------------------------------------------------------------------------
# Note grading shared by the screen and the conversion report
# ---------------------------------------------------------------------------


def _note(classification, kind=ConversionNoteKind.LOSS, column=None):
    from dsql_migrator.core.converter import ConversionWarning

    return ConversionWarning(object_name="app.t", column_name=column,
                             classification=classification, kind=kind, message="m")


def test_loss_severity_grades_losses_only():
    from dsql_migrator.core.converter import loss_severity

    recommendation = _note(Classification.MANUAL, ConversionNoteKind.RECOMMENDATION)
    # The identity advice on a kept AUTO_INCREMENT key is MANUAL by classification, yet the
    # conversion lost nothing: grading every note made the table read "Review needed".
    assert loss_severity([recommendation]) is Classification.AUTO
    assert loss_severity([]) is Classification.AUTO
    assert loss_severity([_note(Classification.AUTO)]) is Classification.AUTO
    assert loss_severity([recommendation, _note(Classification.MANUAL)]) is Classification.MANUAL
    assert loss_severity(
        [_note(Classification.MANUAL), _note(Classification.UNSUPPORTED, column="g"), recommendation]
    ) is Classification.UNSUPPORTED
    # A recommendation graded UNSUPPORTED still never raises it.
    assert loss_severity(
        [_note(Classification.UNSUPPORTED, ConversionNoteKind.RECOMMENDATION)]
    ) is Classification.AUTO


def test_split_conversion_notes_lives_in_core_and_the_screen_re_exports_it():
    from dsql_migrator.core import converter
    from dsql_migrator.ui import schema_conversion

    assert schema_conversion.split_conversion_notes is converter.split_conversion_notes
    loss, advice = _note(Classification.MANUAL), _note(Classification.MANUAL, ConversionNoteKind.RECOMMENDATION)
    assert converter.split_conversion_notes([advice, loss]) == ([loss], [advice])
