# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""core.conversion_report: the records, the type / default / foreign-key rules, the two
renderers, the golden files and the HTML's security properties.

The records are built the way the Schema Conversion report builds them -- the applied
chain, the effective notes, the index pass's name reader and the screen's MySQL default
renderer -- so the golden files show what a download holds. No database, no AWS.
"""

from __future__ import annotations

import dataclasses
import json
import re

import pytest

from dsql_migrator.core import conversion_report as cr
from dsql_migrator.core.column_exclusion import _applied_foreign_keys
from dsql_migrator.core.converter import (
    ConversionWarning,
    PrimaryKeyStrategy,
    SchemaConverter,
    SchemaConvertOptions,
    TableConversion,
    ViewConversion,
    is_name_collision_placeholder,
)
from dsql_migrator.core.models import (
    CheckConstraintDef,
    Classification,
    ColumnDef,
    ConversionNoteKind,
    DeferrableKeyDef,
    ExclusionConstraintDef,
    ForeignKeyDef,
    IndexDef,
    SourceInventory,
    SourceType,
    TableDef,
    TemporalKeyDef,
    ViewDef,
)
from dsql_migrator.core.source_time_zone import resolve_source_zone
from dsql_migrator.ui.data_migration._foreign_keys import _stored_index_name
from dsql_migrator.ui.schema_conversion import (
    _render_source_default,
    effective_table_notes,
    render_target_ddl,
)
from dsql_migrator.ui.schema_conversion_apply import (
    _table_manual_reason,
    applied_table_conversions,
    applied_view_ddls,
    build_composite_conversion,
    build_keep_conversion,
)
from tests.test_regression_corpus import _assert_matches_snapshot

MYSQL, POSTGRES = SourceType.MYSQL, SourceType.POSTGRES


# ---------------------------------------------------------------------------------------
# Building records the way the report does
# ---------------------------------------------------------------------------------------


def _records(
    inventory: SourceInventory,
    engine: SourceType,
    *,
    edits=None,
    preserve_foreign_keys=True,
    apply=None,
    exists=None,
    excluded=None,
    apply_mode="SKIP_IF_EXISTS",
):
    """(table records, view records, conversion) for ``inventory``, built from the applied
    chain like the Schema Conversion report builder."""
    edits = dict(edits or {})
    conversion = SchemaConverter(source_type=engine).convert(
        inventory, SchemaConvertOptions(preserve_foreign_keys=preserve_foreign_keys)
    )
    applied = applied_table_conversions(
        conversion, edits, preserve_foreign_keys=preserve_foreign_keys
    )
    view_ddls = applied_view_ddls(conversion, edits)
    zone = resolve_source_zone(inventory.server_settings, engine)
    by_name = {table.name: table for table in inventory.tables}
    tables = []
    for conv in conversion.tables:
        table = by_name[conv.table]
        stored = conv.table in edits and not is_name_collision_placeholder(conv.target_ddl)
        renames = conversion.index_renames.get(conv.table)
        notes = effective_table_notes(
            table, conv.warnings, edits[conv.table] if stored else None,
            source_type=engine, index_names=renames,
        )
        tables.append(cr.table_record(
            table,
            applied[conv.table],
            source_type=engine,
            notes=notes,
            index_name=_stored_index_name,
            render_source_default=_render_source_default if engine is MYSQL else None,
            stored_script=stored,
            not_created_reason=_table_manual_reason(applied[conv.table]),
            preserve_foreign_keys=preserve_foreign_keys,
            index_renames=renames,
            source_zone=zone,
            apply=(apply or {}).get(conv.table),
            apply_mode=apply_mode,
            exists_on_target=(exists or {}).get(conv.table),
            excluded=(excluded or {}).get(conv.table),
        ))
    views = [
        cr.view_record(
            view,
            applied_ddl=view_ddls.get(view.view),
            stored_script=view.view in edits and view.auto_converted,
            apply=(apply or {}).get(view.view),
            apply_mode=apply_mode,
            exists_on_target=(exists or {}).get(view.view),
        )
        for view in conversion.views
    ]
    return tables, views, conversion


def _one(table: TableDef, engine: SourceType = MYSQL, **kwargs) -> cr.TableRecord:
    inventory = SourceInventory(
        tables=[table], server_settings=kwargs.pop("server_settings", {})
    )
    return _records(inventory, engine, **kwargs)[0][0]


def _column(record: cr.TableRecord, name: str) -> cr.ColumnRecord:
    return next(c for c in record.columns if c.name == name)


def _json(record) -> dict:
    return json.loads(json.dumps(cr._jsonable(record)))


def _pk(name="id", mysql_type="int") -> ColumnDef:
    return ColumnDef(name=name, mysql_type=mysql_type, nullable=False)


# ---------------------------------------------------------------------------------------
# F4: the type rule
# ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source", "target", "engine", "changed"),
    [
        # Integer display width is not part of the type.
        ("int(11)", "INT", MYSQL, False),
        ("bigint(20)", "BIGINT", MYSQL, False),
        ("smallint(6)", "SMALLINT", MYSQL, False),
        # A rename between kinds counts, whatever the precision.
        ("datetime", "TIMESTAMP", MYSQL, True),
        ("datetime(6)", "TIMESTAMP", MYSQL, True),
        ("timestamp", "TIMESTAMPTZ", MYSQL, False),
        ("int unsigned", "BIGINT", MYSQL, True),
        ("tinyint(1)", "BOOLEAN", MYSQL, True),
        ("tinyint(1)", "SMALLINT", MYSQL, True),
        ("json", "JSONB", MYSQL, True),
        ("bigint unsigned", "NUMERIC(20, 0)", MYSQL, True),
        ("decimal(10,2)", "DECIMAL(10, 2)", MYSQL, False),
        ("varchar(16)", "VARCHAR(16)", MYSQL, False),
        ("varchar(16)", "VARCHAR(17)", MYSQL, True),
        # BIT(n) is a width that matters (not a display width).
        ("bit(1)", "BIT(8)", MYSQL, True),
        # PostgreSQL: a precision of 6 is the default.
        ("timestamp(6) without time zone", "timestamp without time zone", POSTGRES, False),
        ("timestamp(6) without time zone", "TIMESTAMP(6)", POSTGRES, False),
        ("timestamp(3) without time zone", "TIMESTAMP", POSTGRES, True),
        ("character varying(40)", "VARCHAR(40)", POSTGRES, False),
        ("numeric(20,0)", "DECIMAL(20, 0)", POSTGRES, False),
        ("integer[]", "INT[]", POSTGRES, False),
        ("text[]", "JSONB", POSTGRES, True),
        ("money", "DECIMAL(23, 4)", POSTGRES, True),
        ("int4range", "TEXT", POSTGRES, True),
        # A user-defined type sqlglot cannot read falls back to the texts.
        ("mood", "TEXT", POSTGRES, True),
        ("mood", "MOOD", POSTGRES, False),
    ],
)
def test_f4_type_changed_compares_kind_and_parameters_in_each_dialect(
    source, target, engine, changed
) -> None:
    assert cr._type_changed(source, target, engine) is changed


def test_f4_type_changed_on_the_record() -> None:
    record = _one(TableDef(
        name="t",
        columns=[
            _pk(mysql_type="int(11)"),
            ColumnDef(name="a", mysql_type="datetime"),
            ColumnDef(name="b", mysql_type="datetime(6)"),
        ],
        primary_key=["id"],
    ))
    assert [c.type_changed for c in record.columns] == [False, True, True]
    assert _column(record, "id").target.type == "INT"


# ---------------------------------------------------------------------------------------
# F9: MySQL defaults
# ---------------------------------------------------------------------------------------


def _defaults_table() -> TableDef:
    return TableDef(
        name="shop.orders",
        columns=[
            _pk(),
            ColumnDef(name="status", mysql_type="varchar(16)", default="pending"),
            ColumnDef(name="n", mysql_type="int", default="0"),
        ],
        primary_key=["id"],
    )


def test_f9_mysql_source_default_is_quoted_and_carried() -> None:
    record = _one(_defaults_table())
    status, n = _column(record, "status"), _column(record, "n")
    # information_schema stores the literal unquoted; the screen's renderer quotes it.
    assert status.source.default == "'pending'"
    assert status.target.default == "'pending'"
    # A MySQL default is CARRIED: the two sides are two dialects' spellings ('0' vs 0).
    assert n.source.default == "'0'" and n.target.default == "0"
    assert n.default.status is cr.DefaultStatus.CARRIED
    assert status.default.status is cr.DefaultStatus.CARRIED


def test_f9_without_the_renderer_the_raw_default_prints_unquoted() -> None:
    # The renderer is what quotes it: the parameter is required so a caller decides.
    table = _defaults_table()
    conversion = SchemaConverter().convert_table(table)
    record = cr.table_record(
        table, conversion, source_type=MYSQL, notes=conversion.warnings,
        index_name=_stored_index_name, render_source_default=None,
    )
    assert _column(record, "status").source.default == "pending"
    with pytest.raises(TypeError):
        cr.table_record(  # type: ignore[call-arg]
            table, conversion, source_type=MYSQL, notes=(), index_name=_stored_index_name,
        )


# ---------------------------------------------------------------------------------------
# Default status precedence
# ---------------------------------------------------------------------------------------


def test_default_status_mysql_rules() -> None:
    record = _one(
        TableDef(
            name="t",
            columns=[
                ColumnDef(name="id", mysql_type="int", nullable=False),
                ColumnDef(name="flag", mysql_type="tinyint(1)", default="7"),
                ColumnDef(
                    name="dt", mysql_type="datetime", default="CURRENT_TIMESTAMP",
                    default_is_expression=True,
                ),
                ColumnDef(
                    name="g", mysql_type="int", generated=True, generated_kind="VIRTUAL",
                    mysql_generated_expression="(`id` + 1)",
                ),
                ColumnDef(name="plain", mysql_type="int"),
                ColumnDef(
                    name="stamp", mysql_type="timestamp", default="CURRENT_TIMESTAMP",
                    default_is_expression=True, auto_update_timestamp=True,
                ),
            ],
            primary_key=["id"],
            auto_increment_column="id",
        ),
        server_settings={"time_zone": "Asia/Seoul"},
    )
    statuses = {c.name: c.default.status for c in record.columns}
    assert statuses == {
        "id": cr.DefaultStatus.KEY_GENERATION,
        "flag": cr.DefaultStatus.DROPPED,
        "dt": cr.DefaultStatus.SOURCE_TIME_ZONE,
        "g": cr.DefaultStatus.NONE,
        "plain": cr.DefaultStatus.NONE,
        "stamp": cr.DefaultStatus.CARRIED,
    }
    # A dropped default's reason is the converter's own note for that column.
    assert "cannot be mapped to a boolean default" in _column(record, "flag").default.reason
    assert _column(record, "g").generated_became_ordinary
    assert _column(record, "stamp").on_update_not_carried


def test_default_status_postgres_rules() -> None:
    record = _one(
        TableDef(
            name="app.t",
            columns=[
                ColumnDef(
                    name="id", mysql_type="integer", nullable=False,
                    default="nextval('app.t_id_seq'::regclass)",
                ),
                ColumnDef(name="qty", mysql_type="integer", default="1"),
                ColumnDef(name="label", mysql_type="mood", type_kind="enum",
                          enum_labels=("happy", "sad"), default="'happy'::mood"),
                ColumnDef(name="ts", mysql_type="timestamp without time zone", default="now()"),
                ColumnDef(
                    name="ts2", mysql_type="timestamp without time zone",
                    default="(now() + '01:00:00'::interval)",
                ),
                ColumnDef(
                    name="ident", mysql_type="bigint", nullable=False, identity=True,
                    identity_generation="ALWAYS",
                ),
            ],
            primary_key=["id"],
            auto_increment_column="id",
        ),
        POSTGRES,
        server_settings={"TimeZone": "Asia/Seoul"},
    )
    facts = {c.name: c.default for c in record.columns}
    assert facts["id"].status is cr.DefaultStatus.KEY_GENERATION
    assert facts["qty"].status is cr.DefaultStatus.KEPT
    assert facts["label"].status is cr.DefaultStatus.REWRITTEN
    assert facts["ts"].status is cr.DefaultStatus.SOURCE_TIME_ZONE
    assert facts["ts2"].status is cr.DefaultStatus.KEPT and facts["ts2"].session_zone_clock
    # An identity outside the key is the column's value generation: dropped, with its note.
    assert facts["ident"].status is cr.DefaultStatus.DROPPED
    assert "sequence" in facts["ident"].reason
    assert _column(record, "ident").source.identity == "ALWAYS"


def test_a_stored_default_that_does_not_write_the_zone_is_not_source_time_zone() -> None:
    table = TableDef(
        name="app.t",
        columns=[_pk(mysql_type="integer"),
                 ColumnDef(name="ts", mysql_type="timestamp without time zone", default="now()")],
        primary_key=["id"],
    )
    settings = {"TimeZone": "Asia/Seoul"}
    generated = _one(table, POSTGRES, server_settings=settings)
    assert _column(generated, "ts").default.status is cr.DefaultStatus.SOURCE_TIME_ZONE
    assert "'Asia/Seoul'" in _column(generated, "ts").target.default
    # A stored script that keeps the session's clock: the DDL decides, not the converter.
    script = (
        'CREATE TABLE "app"."t" ("id" INT NOT NULL, "ts" TIMESTAMP DEFAULT now(), '
        'PRIMARY KEY ("id"))'
    )
    stored = _one(table, POSTGRES, server_settings=settings, edits={"app.t": script})
    assert _column(stored, "ts").default.status is cr.DefaultStatus.KEPT


def test_default_status_stored_script_dropped_added_and_missing_column() -> None:
    table = TableDef(
        name="t",
        columns=[
            _pk(),
            ColumnDef(name="a", mysql_type="int", default="5"),
            ColumnDef(name="b", mysql_type="int"),
            ColumnDef(name="gone", mysql_type="int", default="1"),
        ],
        primary_key=["id"],
    )
    script = (
        'CREATE TABLE "t" (\n  "id" INT NOT NULL,\n  "a" INT,\n  "b" INT DEFAULT 2,\n'
        '  PRIMARY KEY ("id")\n);'
    )
    record = _one(table, edits={"t": script})
    assert record.ddl_source is cr.DdlSource.STORED_SCRIPT
    a, b, gone = (_column(record, n) for n in ("a", "b", "gone"))
    assert a.default == cr.DefaultFacts(
        cr.DefaultStatus.DROPPED, reason=cr.NO_STORED_DEFAULT_REASON
    )
    assert b.default.status is cr.DefaultStatus.ADDED
    assert gone.target is None
    assert gone.default == cr.DefaultFacts(
        cr.DefaultStatus.DROPPED, reason=cr.NO_STORED_COLUMN_REASON
    )


# ---------------------------------------------------------------------------------------
# F10 / F15: foreign keys
# ---------------------------------------------------------------------------------------


def test_f10_mysql_restrict_reads_no_action_on_the_target() -> None:
    record = _one(TableDef(
        name="shop.orders",
        columns=[_pk(), ColumnDef(name="c", mysql_type="int")],
        primary_key=["id"],
        foreign_keys=[ForeignKeyDef(
            name="fk_c", columns=["c"], referenced_table="shop.customers",
            referenced_columns=["id"], on_delete="RESTRICT", on_update="CASCADE",
        )],
    ))
    (fk,) = record.foreign_keys
    assert fk.status is cr.ForeignKeyStatus.ADDED_AFTER_LOAD
    assert fk.source.on_delete == "RESTRICT"
    assert fk.target == cr.ForeignKeyTarget(on_delete="NO ACTION", on_update="CASCADE")
    assert fk.statement.endswith("NOT VALID")


def test_f10_postgres_deferrable_key_keeps_restrict_and_its_clauses() -> None:
    record = _one(
        TableDef(
            name="app.c",
            columns=[_pk(mysql_type="integer"), ColumnDef(name="p", mysql_type="integer"),
                     ColumnDef(name="q", mysql_type="integer")],
            primary_key=["id"],
            foreign_keys=[
                ForeignKeyDef(
                    name="fk_p", columns=["p"], referenced_table="app.c",
                    referenced_columns=["id"], on_delete="RESTRICT", deferrable=True,
                    initially_deferred=True, match_full=True,
                ),
                ForeignKeyDef(
                    name="fk_sn", columns=["p", "q"], referenced_table="app.o",
                    referenced_columns=["a", "b"], on_delete="SET NULL (p)",
                ),
            ],
        ),
        POSTGRES,
    )
    fk_p, fk_sn = record.foreign_keys
    assert fk_p.target == cr.ForeignKeyTarget(
        on_delete="RESTRICT", on_update="NO ACTION", match_full=True,
        deferrable="INITIALLY DEFERRED",
    )
    assert fk_sn.target.on_delete == 'SET NULL ("p")'


def test_foreign_key_statement_facts_read_outside_literals_and_quoted_names() -> None:
    facts = cr.foreign_key_statement_facts(
        'ALTER TABLE "t" ADD CONSTRAINT "ON DELETE CASCADE" FOREIGN KEY ("a ON UPDATE x", b) '
        'REFERENCES s."P" ("Id") DEFERRABLE NOT VALID'
    )
    assert facts.name == "ON DELETE CASCADE"
    assert facts.columns == ("a ON UPDATE x", "b")
    assert facts.references == "s.P" and facts.referenced_columns == ("Id",)
    assert facts.target == cr.ForeignKeyTarget(deferrable="INITIALLY IMMEDIATE")
    assert cr.foreign_key_statement_facts(
        "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p (id) NOT DEFERRABLE"
    ).target.deferrable is None


def test_f15_a_one_part_parent_outside_the_migration_is_still_listed() -> None:
    table = TableDef(
        name="shop.lines",
        columns=[_pk(), ColumnDef(name="qty", mysql_type="int")],
        primary_key=["id"],
    )
    statement = (
        'ALTER TABLE "shop"."lines" ADD CONSTRAINT "fk_parent" FOREIGN KEY ("qty") '
        'REFERENCES parent_t ("id") NOT VALID'
    )
    script = render_target_ddl(SchemaConverter().convert_table(table)) + f"\n\n{statement};"
    record = _one(table, edits={"shop.lines": script})
    (fk,) = record.foreign_keys
    assert fk.status is cr.ForeignKeyStatus.ADDED_BY_STORED_SCRIPT
    assert (fk.name, fk.references, fk.statement) == ("fk_parent", "parent_t", statement)
    # The FK pass's pairing reader resolves a one-part parent against the migrated tables
    # and drops it -- which is why the report reads the statements itself.
    applied = TableConversion(table="shop.lines", target_ddl="x", foreign_key_ddls=[statement])
    assert _applied_foreign_keys(table, applied, known_tables=["shop.lines"]) == []


def test_foreign_key_statuses() -> None:
    def table(**fk_kwargs):
        return TableDef(
            name="app.c",
            columns=[_pk(mysql_type="integer"), ColumnDef(name="p", mysql_type="integer")],
            primary_key=["id"],
            foreign_keys=[ForeignKeyDef(
                name="fk", columns=["p"], referenced_table="app.c",
                referenced_columns=["id"], **fk_kwargs,
            )],
        )

    def status(record):
        return record.foreign_keys[0].status

    assert status(_one(table(), POSTGRES, preserve_foreign_keys=False)) is (
        cr.ForeignKeyStatus.STRIPPED
    )
    not_enforced = _one(table(enforced=False), POSTGRES)
    assert status(not_enforced) is cr.ForeignKeyStatus.NOT_CREATED_NOT_ENFORCED
    # enforced defaults to true, so its false is kept in the JSON.
    assert _json(not_enforced.foreign_keys[0])["source"] == {"enforced": False}
    assert status(_one(table(period=True), POSTGRES)) is cr.ForeignKeyStatus.NOT_CREATED_PERIOD
    script = render_target_ddl(
        SchemaConverter(source_type=POSTGRES).convert_table(
            table(), SchemaConvertOptions(preserve_foreign_keys=False)
        )
    )
    assert status(_one(table(), POSTGRES, edits={"app.c": script})) is (
        cr.ForeignKeyStatus.NOT_IN_STORED_SCRIPT
    )


# ---------------------------------------------------------------------------------------
# Columns, keys, indexes, constraints
# ---------------------------------------------------------------------------------------


def test_target_nullability_counts_a_table_level_primary_key() -> None:
    table = TableDef(name="t", columns=[ColumnDef(name="id", mysql_type="int"),
                                        ColumnDef(name="a", mysql_type="int")],
                     primary_key=["id"])
    script = 'CREATE TABLE "t" ("id" INT, "a" INT, PRIMARY KEY ("id"))'
    record = _one(table, edits={"t": script})
    assert _column(record, "id").target.nullable is False
    assert _column(record, "a").target.nullable is True
    # The source said NULL for id; the target key refuses it.
    assert _column(record, "id").nullability_changed


def test_primary_key_strategy_default_and_choice() -> None:
    keyed = TableDef(name="t", columns=[_pk()], primary_key=["id"], auto_increment_column="id")
    record = _one(keyed)
    assert record.primary_key.strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    assert record.primary_key.default_strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    assert not record.primary_key.chosen
    assert record.primary_key.identity.startswith("GENERATED BY DEFAULT AS IDENTITY")
    keep = render_target_ddl(build_keep_conversion(SchemaConverter(), keyed))
    record = _one(keyed, edits={"t": keep})
    assert record.primary_key.strategy is PrimaryKeyStrategy.KEEP_INTEGER
    assert record.primary_key.chosen
    # F14 on the report side: the effective notes, not the default ones.
    messages = " ".join(n.message for n in record.all_notes)
    assert "KEEPS its value generation" not in messages
    # F6: no generated key -> no strategy and no default; a uuid key is never CONVERT_TO_UUID.
    plain = _one(TableDef(name="u", columns=[_pk("id", "uuid")], primary_key=["id"]), POSTGRES)
    assert plain.primary_key.strategy is None and plain.primary_key.default_strategy is None
    assert not plain.primary_key.chosen
    assert "strategy" not in _json(plain.primary_key)


def test_indexes_created_skipped_changed_and_added() -> None:
    table = TableDef(
        name="shop.t",
        columns=[_pk(), ColumnDef(name="a", mysql_type="varchar(200)", nullable=False),
                 ColumnDef(name="b", mysql_type="text"), ColumnDef(name="c", mysql_type="int")],
        primary_key=["id"],
        auto_increment_column="id",
        indexes=[
            IndexDef(name="ix_a", columns=["a"], prefix_lengths={"a": 10}),
            IndexDef(name="ft_b", columns=["b"], index_type="FULLTEXT"),
            IndexDef(name="ix_c", columns=["c"]),
        ],
    )
    record = _one(table)
    ix_a, ft_b, ix_c = record.indexes
    assert ix_a.status is cr.IndexStatus.CREATED_ASYNC
    assert ix_a.changes == (cr.IndexChange.PREFIX_DROPPED,)
    assert (ft_b.status, ft_b.skip) == (cr.IndexStatus.NOT_CREATED, "FULLTEXT_OR_SPATIAL")
    assert ix_c.changes == () and ix_c.target_name == "ix_c"
    # A composite pick adds the uniqueness index; a stored script drops ix_c.
    composite = build_composite_conversion(SchemaConverter(), table, "a")
    script = "\n\n".join(
        part for part in render_target_ddl(composite).split("\n\n") if '"ix_c"' not in part
    )
    record = _one(table, edits={"shop.t": script})
    assert record.primary_key.strategy is PrimaryKeyStrategy.COMPOSITE_KEY
    assert record.indexes[2].skip == cr.NOT_IN_STORED_SCRIPT
    assert [a.origin for a in record.added_indexes] == [
        cr.AddedIndexOrigin.COMPOSITE_KEY_UNIQUENESS
    ]


def test_postgres_index_changes_and_other_constraints() -> None:
    table = TableDef(
        name="app.t",
        columns=[_pk(mysql_type="integer"), ColumnDef(name="a", mysql_type="integer"),
                 ColumnDef(name="r", mysql_type="tstzrange"),
                 ColumnDef(name="code", mysql_type="text", nullable=False)],
        primary_key=["id"],
        indexes=[
            IndexDef(name="ix_hash", columns=["a"], method="hash"),
            IndexDef(name="uq_code", columns=["code"], unique=True),
        ],
        exclusion_constraints=[ExclusionConstraintDef(
            name="ex_r", definition="EXCLUDE USING gist (r WITH &&)", index="ex_r",
        )],
        deferrable_keys=[DeferrableKeyDef(
            name="uq_code", definition="UNIQUE (code) DEFERRABLE", index="uq_code",
        )],
        temporal_keys=[TemporalKeyDef(
            name="t_pkey", definition="PRIMARY KEY (id, r WITHOUT OVERLAPS)", primary=True,
        )],
    )
    record = _one(table, POSTGRES)
    assert record.indexes[0].changes == (cr.IndexChange.METHOD_TO_BTREE,)
    kinds = {(o.kind, o.on_target) for o in record.other_constraints}
    assert kinds == {
        (cr.OtherConstraintKind.EXCLUDE, cr.OtherConstraintOnTarget.NOT_CREATED),
        (cr.OtherConstraintKind.DEFERRABLE_KEY, cr.OtherConstraintOnTarget.ORDINARY_KEY),
        (cr.OtherConstraintKind.WITHOUT_OVERLAPS, cr.OtherConstraintOnTarget.ORDINARY_KEY),
    }


def test_check_constraints_source_and_target() -> None:
    table = TableDef(
        name="t",
        columns=[_pk(), ColumnDef(name="n", mysql_type="int"),
                 ColumnDef(name="k", mysql_type="enum('a','b')")],
        primary_key=["id"],
        check_constraints=[CheckConstraintDef(name="chk_n", expression="n > 0"),
                           CheckConstraintDef(name="chk_m", expression="n < 9")],
    )
    record = _one(table)
    assert [(c.origin, c.name, c.on_target) for c in record.check_constraints] == [
        (cr.ConstraintOrigin.SOURCE, "chk_n", False),
        (cr.ConstraintOrigin.SOURCE, "chk_m", False),
    ]
    assert _column(record, "k").target.checks == ("CHECK (\"k\" IN ('a', 'b'))",)
    script = (
        'CREATE TABLE "t" ("id" INT NOT NULL, "n" INT, "k" TEXT, PRIMARY KEY ("id"), '
        'CONSTRAINT "chk_n" CHECK (n > 0))'
    )
    record = _one(table, edits={"t": script})
    assert [(c.origin, c.name, c.on_target) for c in record.check_constraints] == [
        (cr.ConstraintOrigin.SOURCE, "chk_n", True),
        (cr.ConstraintOrigin.SOURCE, "chk_m", False),
        (cr.ConstraintOrigin.TARGET, "chk_n", True),
    ]
    summary = cr.ReportSummary()
    summary.add_table(record)
    assert summary.check_constraints == {"source_not_carried": 1, "on_target": 1}


def test_notes_attach_to_their_column_and_severity_grades_losses_only() -> None:
    record = _one(TableDef(
        name="t", columns=[_pk(), ColumnDef(name="f", mysql_type="tinyint(1)"),
                           ColumnDef(name="p", mysql_type="int")],
        primary_key=["id"], auto_increment_column="id",
        foreign_keys=[ForeignKeyDef(name="fk", columns=["p"], referenced_table="t",
                                    referenced_columns=["id"])],
    ))
    assert all(n.message for n in _column(record, "f").notes)
    assert {n.kind for n in _column(record, "id").notes} == {ConversionNoteKind.RECOMMENDATION}
    assert record.severity is Classification.MANUAL  # the TINYINT(1) loss
    advice_only = _one(TableDef(name="t", columns=[_pk()], primary_key=["id"],
                                auto_increment_column="id"))
    assert advice_only.all_notes and advice_only.severity is Classification.AUTO


def test_unreadable_target_lists_the_source_columns_and_opens_the_ddl() -> None:
    table = TableDef(name="t", columns=[_pk(), ColumnDef(name="a", mysql_type="int")],
                     primary_key=["id"],
                     check_constraints=[CheckConstraintDef(name="chk", expression="a > 0")])
    record = _one(table, edits={"t": 'CREATE TABLE "t" AS SELECT 1 AS "id"'})
    assert record.facts is cr.FactsState.UNREADABLE
    assert [c.name for c in record.columns] == ["id", "a"]
    assert all(c.target is None and c.default is None for c in record.columns)
    # Whether the target has the CHECK is unknown: no "not carried" claim.
    assert record.check_constraints == ()
    html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [record])
    assert "Target facts unreadable" in html_text
    assert "<details open><summary>DDL</summary>" in html_text


def test_name_collision_placeholder_is_not_created_with_its_reason() -> None:
    long = "x" * 63
    tables = [
        TableDef(name=f"shop.{long}a", columns=[_pk()], primary_key=["id"]),
        TableDef(name=f"shop.{long}b", columns=[_pk()], primary_key=["id"]),
    ]
    records, _views, _ = _records(SourceInventory(tables=tables), MYSQL)
    assert {r.status for r in records} == {cr.TableStatus.NOT_CREATED}
    assert all(r.reason.startswith("Names shared within") for r in records)
    assert all(r.ddl is None and r.facts is None for r in records)


def test_views_converted_and_not_created() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])],
        views=[ViewDef(name="shop.v", definition="select `id` AS `id` from `shop`.`t`"),
               ViewDef(name="shop.v_missing", definition="")],
    )
    _tables, (v, missing), _ = _records(inventory, MYSQL)
    assert v.status is cr.TableStatus.CONVERTED and v.ddl.startswith('CREATE VIEW "shop"."v"')
    assert v.target_name == "shop.v"
    assert missing.status is cr.TableStatus.NOT_CREATED
    assert "not captured" in missing.reason  # its first LOSS note
    bare = ViewConversion(view="shop.w", target_ddl="-- x", auto_converted=False)
    assert cr.view_record(bare, applied_ddl=None).reason == cr.VIEW_NOT_CONVERTED_REASON


def test_apply_facts_and_the_skip_mode_note() -> None:
    table = TableDef(name="t", columns=[_pk()], primary_key=["id"])
    record = _one(table, exists={"t": True})
    assert record.apply == cr.ObjectApply(cr.NOT_APPLIED, detail=cr.SKIP_MODE_EXISTING_NOTE)
    assert _one(table, exists={"t": True}, apply_mode="REPLACE").apply == cr.ObjectApply()
    skipped = cr.ObjectApply("SKIPPED", detail="already exists", changed_since_apply=True)
    record = _one(table, exists={"t": True}, apply={"t": skipped})
    assert record.apply is skipped
    assert _json(record)["exists_on_target"] is True
    # Unknown existence is left out; known absence is kept.
    assert "exists_on_target" not in _json(_one(table))
    assert _json(_one(table, exists={"t": False}))["exists_on_target"] is False


def test_column_exclusion_keeps_an_empty_overlay() -> None:
    table = TableDef(name="t", columns=[_pk(), ColumnDef(name="body", mysql_type="text")],
                     primary_key=["id"])
    record = _one(table, excluded={"t": {"body": ()}})
    assert _json(_column(record, "body"))["excluded"] == {"overlay": []}
    assert "excluded" not in _json(_column(record, "id"))


# ---------------------------------------------------------------------------------------
# Renderers
# ---------------------------------------------------------------------------------------


def _walk(value, path=""):
    if isinstance(value, dict):
        for key, item in value.items():
            yield f"{path}.{key}", item
            yield from _walk(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _walk(item, f"{path}[{index}]")


def test_json_omission_rule_and_order() -> None:
    tables, views, _ = _records(_mysql_inventory(), MYSQL, **_MYSQL_STATE)
    data = json.loads(cr.render_report_json(_header(MYSQL), tables, views))
    assert list(data)[:9] == [
        "format", "format_version", "metadata", "source", "target", "options", "apply",
        "scope", "summary",
    ]
    for path, value in _walk(data):
        if path.endswith(".exists_on_target") or path.endswith(".enforced"):
            continue
        empty = value is None or value is False or value in ("", [], {})
        assert not empty or path.endswith(".overlay"), path
    for table in data["tables"]:
        assert "status" in table and "status" in table["apply"]
        for column in table.get("columns", ()):
            assert "default" not in column or "status" in column["default"]


def test_renderers_stream_records_from_generators() -> None:
    tables, views, _ = _records(_mysql_inventory(), MYSQL, **_MYSQL_STATE)
    header = _header(MYSQL)
    as_lists = cr.render_report_json(header, tables, views)
    assert cr.render_report_json(header, iter(tables), iter(views)) == as_lists
    assert cr.render_report_html(header, (t for t in tables), (v for v in views)) == (
        cr.render_report_html(header, tables, views)
    )
    # Compact: no indentation, no ASCII escaping.
    assert "\n" not in as_lists and ": " not in as_lists[:200]


def test_summary_counts() -> None:
    tables, views, _ = _records(_mysql_inventory(), MYSQL, **_MYSQL_STATE)
    data = json.loads(cr.render_report_json(_header(MYSQL), tables, views))
    summary = data["summary"]
    assert summary["tables"]["in_scope"] == len(tables)
    assert summary["tables"]["not_created"] == 2  # the two name-collision placeholders
    assert summary["views"] == {"converted": 1, "not_created": 1}
    assert data["apply"]["counts"]["CHANGED_SINCE_APPLY"] == 1
    assert data["scope"]["tables"] == len(tables)
    assert summary["columns"]["total"] == sum(len(t.columns) for t in tables)


# ---------------------------------------------------------------------------------------
# Security
# ---------------------------------------------------------------------------------------

_HOSTILE = '</td><script>alert(1)</script>" onmouseover="x</details>'


def _hostile_inventory() -> SourceInventory:
    return SourceInventory(
        tables=[TableDef(
            name=f"shop.{_HOSTILE}",
            columns=[
                _pk(),
                ColumnDef(name=_HOSTILE, mysql_type="varchar(64)", default=_HOSTILE),
            ],
            primary_key=["id"],
            indexes=[IndexDef(name=f"ix{_HOSTILE}", columns=[_HOSTILE])],
            check_constraints=[CheckConstraintDef(name=_HOSTILE, expression=_HOSTILE)],
        )],
        views=[ViewDef(name=f"shop.v{_HOSTILE}", definition="")],
    )


def _hostile_report():
    tables, views, _ = _records(_hostile_inventory(), MYSQL)
    header = cr.ReportHeader(
        MYSQL, identity=[("Source", _HOSTILE)], connected=_HOSTILE,
        character_set_server=_HOSTILE,
    )
    not_migrated = [cr.NotMigratedRecord(
        cr.NotMigratedKind.TRIGGER, _HOSTILE, cr.NotMigratedFrom.CONVERSION,
        reason=_HOSTILE, action=_HOSTILE,
    )]
    exclusions = cr.ColumnExclusions(cr.ExclusionState.SET, (
        cr.ExcludedColumn(_HOSTILE, _HOSTILE, (_HOSTILE,)),
    ))
    kwargs = dict(not_migrated=not_migrated, column_exclusions=exclusions,
                  additional_views=[cr.AdditionalView(_HOSTILE, _HOSTILE)])
    return (
        cr.render_report_html(header, tables, views, **kwargs),
        cr.render_report_json(header, tables, views, **kwargs),
    )


def test_hostile_names_and_defaults_are_escaped_in_html() -> None:
    html_text, _ = _hostile_report()
    assert _HOSTILE not in html_text
    assert "<script>alert" not in html_text
    assert '" onmouseover=' not in html_text
    assert "&lt;/td&gt;&lt;script&gt;" in html_text
    # The document's own structure is intact: one script, balanced details and tables.
    assert html_text.count("<script>") == 1
    assert html_text.count("<details") == html_text.count("</details>")
    assert html_text.count("<table") == html_text.count("</table>")


def test_html_ids_are_positional_and_the_script_holds_no_data() -> None:
    html_text, _ = _hostile_report()
    ids = set(re.findall(r'\bid="([^"]*)"', html_text))
    static = {"f-search", "f-show", "f-expand", "f-collapse", "f-count", "tables",
              "not-migrated"}
    assert ids - static == {"t0001", "v0001"}
    script = html_text[html_text.index("<script>"):html_text.index("</script>") + 10]
    assert script == cr._REPORT_SCRIPT
    hrefs = set(re.findall(r'href="([^"]*)"', html_text))
    assert hrefs <= {"#t0001", "#v0001", "#not-migrated"}


def test_hostile_values_stay_json_strings() -> None:
    _, json_text = _hostile_report()
    data = json.loads(json_text)
    assert data["tables"][0]["source_name"] == f"shop.{_HOSTILE}"
    assert data["metadata"]["source"] == _HOSTILE
    assert data["not_migrated"][0]["from"] == "CONVERSION"


def test_the_header_carries_only_its_own_fields() -> None:
    # ReportHeader has no free-form settings: only the two MySQL server settings it names.
    names = {f.name for f in dataclasses.fields(cr.ReportHeader)}
    assert {"character_set_server", "collation_server"} <= names
    assert not {n for n in names if "password" in n or "secret" in n or "profile" in n}


# ---------------------------------------------------------------------------------------
# Golden files
# ---------------------------------------------------------------------------------------


def _header(engine: SourceType, **kwargs) -> cr.ReportHeader:
    base = dict(
        identity=[
            ("Source", "mysql://admin@source.example:3306/shop"
             if engine is MYSQL else "postgresql://admin@source.example:5432/app"),
            ("Target", "abc123.dsql.us-east-1.on.aws"),
            ("Assessed", "2026-11-30 09:00:00 UTC"),
            ("Exported", "2026-11-30 09:12:03 UTC"),
            ("Tool version", "0.0.0-test"),
        ],
        connected="abc123.dsql.us-east-1.on.aws",
        catalog_is_current=True,
        source_tables=12,
        source_views=3,
    )
    base.update(kwargs)
    return cr.ReportHeader(engine, **base)


def _mysql_inventory() -> SourceInventory:
    long = "x" * 63
    return SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[
                    ColumnDef(name="id", mysql_type="int unsigned", nullable=False),
                    ColumnDef(name="status", mysql_type="varchar(16)", default="pending",
                              nullable=False, collation="utf8mb4_0900_ai_ci"),
                    ColumnDef(name="n", mysql_type="int(11)", default="0"),
                    ColumnDef(name="kind", mysql_type="enum('a','b')", default="a"),
                    ColumnDef(name="created", mysql_type="timestamp",
                              default="CURRENT_TIMESTAMP", default_is_expression=True,
                              auto_update_timestamp=True),
                    ColumnDef(name="dt", mysql_type="datetime(6)",
                              default="CURRENT_TIMESTAMP(6)", default_is_expression=True),
                    ColumnDef(name="total", mysql_type="decimal(10,2)", generated=True,
                              generated_kind="STORED",
                              mysql_generated_expression="(`n` * 2)"),
                    ColumnDef(name="flag", mysql_type="tinyint(1)", default="7"),
                    ColumnDef(name="body", mysql_type="text"),
                    ColumnDef(name="customer_id", mysql_type="int"),
                ],
                primary_key=["id"],
                auto_increment_column="id",
                indexes=[
                    IndexDef(name="ix_status", columns=["status"],
                             prefix_lengths={"status": 4}),
                    IndexDef(name="ft_body", columns=["body"], index_type="FULLTEXT"),
                ],
                foreign_keys=[ForeignKeyDef(
                    name="fk_customer", columns=["customer_id"],
                    referenced_table="shop.customers", referenced_columns=["id"],
                    on_delete="RESTRICT", on_update="CASCADE",
                )],
                check_constraints=[CheckConstraintDef(name="chk_n", expression="(`n` > 0)")],
            ),
            TableDef(
                name="shop.customers",
                columns=[
                    ColumnDef(name="id", mysql_type="int", nullable=False),
                    ColumnDef(name="name", mysql_type="varchar(80)", nullable=False),
                    ColumnDef(name="active", mysql_type="tinyint(1)", default="1"),
                    ColumnDef(name="legacy", mysql_type="varchar(10)"),
                    ColumnDef(name="email", mysql_type="varchar(120)", nullable=False),
                ],
                primary_key=["id"],
                indexes=[IndexDef(name="ix_email", columns=["email"]),
                         IndexDef(name="ix_name", columns=["name"])],
            ),
            TableDef(
                name="shop.lines",
                columns=[
                    ColumnDef(name="id", mysql_type="bigint", nullable=False),
                    ColumnDef(name="order_id", mysql_type="int", nullable=False),
                    ColumnDef(name="qty", mysql_type="int", default="1"),
                ],
                primary_key=["id"],
                auto_increment_column="id",
                foreign_keys=[ForeignKeyDef(
                    name="fk_order", columns=["order_id"], referenced_table="shop.orders",
                    referenced_columns=["id"],
                )],
            ),
            TableDef(
                name="shop.tokens",
                columns=[ColumnDef(name="id", mysql_type="binary(16)", nullable=False)],
                primary_key=["id"],
            ),
            TableDef(name=f"shop.{long}a", columns=[_pk()], primary_key=["id"]),
            TableDef(name=f"shop.{long}b", columns=[_pk()], primary_key=["id"]),
        ],
        views=[
            ViewDef(name="shop.v_orders",
                    definition="select `id` AS `id`,`status` AS `status` from `shop`.`orders`"),
            ViewDef(name="shop.v_missing", definition=""),
        ],
        server_settings={
            "time_zone": "Asia/Seoul",
            "character_set_server": "utf8mb4",
            "collation_server": "utf8mb4_0900_ai_ci",
        },
    )


_CUSTOMERS_SCRIPT = (
    'CREATE SCHEMA IF NOT EXISTS "shop";\n\n'
    'CREATE TABLE "shop"."customers" (\n'
    '  "id" INT NOT NULL,\n'
    "  \"name\" VARCHAR(80) NOT NULL DEFAULT '',\n"
    '  "active" SMALLINT DEFAULT 1,\n'
    '  "email" VARCHAR(120) NOT NULL,\n'
    "  \"note\" TEXT DEFAULT 'n/a',\n"
    '  PRIMARY KEY ("id"),\n'
    '  CONSTRAINT "chk_name" CHECK (length("name") > 0)\n'
    ");\n\n"
    'CREATE INDEX ASYNC "ix_name" ON "shop"."customers" ("name");\n\n'
    'CREATE INDEX ASYNC "ix_email_name" ON "shop"."customers" ("email", "name");'
)


def _lines_script() -> str:
    table = next(t for t in _mysql_inventory().tables if t.name == "shop.lines")
    rendered = render_target_ddl(build_composite_conversion(SchemaConverter(), table, "order_id"))
    kept = [part for part in rendered.split("\n\n") if '"fk_order"' not in part]
    kept.append(
        'ALTER TABLE "shop"."lines" ADD CONSTRAINT "fk_parent" FOREIGN KEY ("qty") '
        'REFERENCES parent_t ("id") NOT VALID;'
    )
    return "\n\n".join(kept)


_MYSQL_STATE = dict(
    edits={"shop.customers": _CUSTOMERS_SCRIPT, "shop.lines": _lines_script()},
    apply={
        "shop.orders": cr.ObjectApply("CREATED", detail="Created.", changed_since_apply=True),
        "shop.customers": cr.ObjectApply(
            "SKIPPED", detail="Already exists on the target; left as it is (Skip mode)."
        ),
        "shop.lines": cr.ObjectApply("FAILED", detail="TABLE shop.lines: FAILED (boom)"),
        "shop.v_orders": cr.ObjectApply("CREATED", detail="Created."),
    },
    exists={"shop.orders": True, "shop.customers": True, "shop.lines": False,
            "shop.tokens": True, "shop.v_orders": True},
    excluded={"shop.orders": {"body": ()}, "shop.customers": {"email": ("DROP NOT NULL",)}},
)


def _mysql_report(fmt: str) -> str:
    tables, views, _ = _records(_mysql_inventory(), MYSQL, **_MYSQL_STATE)
    inventory = _mysql_inventory()
    header = _header(
        MYSQL,
        source_zone=resolve_source_zone(inventory.server_settings, MYSQL),
        character_set_server="utf8mb4",
        collation_server="utf8mb4_0900_ai_ci",
        apply_state=cr.ApplyState.APPLIED,
    )
    kwargs = dict(
        not_migrated=[
            cr.NotMigratedRecord(
                cr.NotMigratedKind.TRIGGER, "shop.trg_orders", cr.NotMigratedFrom.CONVERSION,
                reason="This tool does not migrate triggers.",
                action="Re-create it on Aurora DSQL after the data load.",
                classification=Classification.MANUAL,
            ),
            cr.NotMigratedRecord(
                cr.NotMigratedKind.EVENT, "shop.ev_purge", cr.NotMigratedFrom.CONVERSION,
                reason="Aurora DSQL has no event scheduler.",
                action="Schedule it outside the database.",
                classification=Classification.UNSUPPORTED,
            ),
        ],
        column_exclusions=cr.ColumnExclusions(cr.ExclusionState.SET, (
            cr.ExcludedColumn("shop.customers", "email", ("DROP NOT NULL",)),
            cr.ExcludedColumn("shop.orders", "body", ()),
        )),
    )
    render = cr.render_report_json if fmt == "json" else cr.render_report_html
    return render(header, tables, views, **kwargs)


def _postgres_inventory() -> SourceInventory:
    return SourceInventory(
        tables=[
            TableDef(
                name="app.items",
                columns=[
                    ColumnDef(name="id", mysql_type="integer", nullable=False,
                              default="nextval('app.items_id_seq'::regclass)"),
                    ColumnDef(name="code", mysql_type="character varying(40)",
                              nullable=False, collation="en_US"),
                    ColumnDef(name="ts", mysql_type="timestamp(6) without time zone",
                              default="now()"),
                    ColumnDef(name="ts2", mysql_type="timestamp without time zone",
                              default="(now() + '01:00:00'::interval)"),
                    ColumnDef(name="tags", mysql_type="text[]"),
                    ColumnDef(name="price", mysql_type="money"),
                    ColumnDef(name="mood", mysql_type="mood", type_kind="enum",
                              enum_labels=("happy", "sad"), default="'happy'::mood"),
                    ColumnDef(name="qty", mysql_type="integer", default="1"),
                    ColumnDef(name="total", mysql_type="numeric(20,0)", generated=True,
                              generated_kind="STORED", generated_expression="(qty * 2)"),
                    ColumnDef(name="parent", mysql_type="integer"),
                    ColumnDef(name="nn", mysql_type="integer", not_null_not_valid=True),
                ],
                primary_key=["id"],
                auto_increment_column="id",
                indexes=[
                    IndexDef(name="ix_code", columns=["code"], where="(qty > 0)"),
                    IndexDef(name="ix_tags", columns=["tags"], method="gin"),
                    IndexDef(name="ix_qty", columns=["qty"], method="hash"),
                    IndexDef(name="ux_code", columns=["code"], unique=True,
                             nulls_not_distinct=True),
                ],
                foreign_keys=[
                    ForeignKeyDef(name="fk_parent", columns=["parent"],
                                  referenced_table="app.items", referenced_columns=["id"],
                                  on_delete="RESTRICT", deferrable=True,
                                  initially_deferred=True, match_full=True),
                    ForeignKeyDef(name="fk_loose", columns=["parent"],
                                  referenced_table="app.items", referenced_columns=["id"],
                                  enforced=False),
                    ForeignKeyDef(name="fk_pair", columns=["parent", "qty"],
                                  referenced_table="app.pairs", referenced_columns=["a", "b"],
                                  on_delete="SET NULL (parent)"),
                ],
                check_constraints=[CheckConstraintDef(name="chk_qty", expression="qty > 0",
                                                      not_valid=True)],
                exclusion_constraints=[ExclusionConstraintDef(
                    name="ex_tags", definition="EXCLUDE USING gist (tags WITH &&)",
                    index="ex_tags",
                )],
            ),
            TableDef(
                name="app.bookings",
                columns=[
                    ColumnDef(name="id", mysql_type="bigint", nullable=False, identity=True,
                              identity_generation="ALWAYS"),
                    ColumnDef(name="room", mysql_type="integer", nullable=False),
                    ColumnDef(name="during", mysql_type="tstzrange", nullable=False),
                    ColumnDef(name="span", mysql_type="integer", generated=True,
                              generated_kind="VIRTUAL", generated_expression="(room + 1)"),
                    ColumnDef(name="ref", mysql_type="text", nullable=False),
                ],
                primary_key=["id"],
                auto_increment_column="id",
                indexes=[
                    IndexDef(name="uq_ref", columns=["ref"], unique=True),
                    IndexDef(name="bookings_room_key", columns=["room", "during"], unique=True),
                ],
                temporal_keys=[TemporalKeyDef(
                    name="bookings_room_key",
                    definition="UNIQUE (room, during WITHOUT OVERLAPS)",
                    index="bookings_room_key",
                )],
                deferrable_keys=[DeferrableKeyDef(
                    name="uq_ref", definition="UNIQUE (ref) DEFERRABLE INITIALLY DEFERRED",
                    initially_deferred=True, index="uq_ref",
                )],
                foreign_keys=[ForeignKeyDef(
                    name="fk_room", columns=["room", "during"], referenced_table="app.rooms",
                    referenced_columns=["id", "valid"], period=True,
                )],
            ),
        ],
        views=[ViewDef(name="app.v_items", definition=" SELECT items.id\n   FROM app.items;")],
        server_settings={"TimeZone": "Asia/Seoul"},
        database_collation="en_US.UTF-8",
    )


def _postgres_report(fmt: str) -> str:
    inventory = _postgres_inventory()
    items = inventory.tables[0]
    zone = resolve_source_zone(inventory.server_settings, POSTGRES)
    # As the picker builds it: with the inventory's zone.
    keep = render_target_ddl(build_keep_conversion(
        SchemaConverter(source_type=POSTGRES, source_zone=zone), items
    ))
    tables, views, _ = _records(inventory, POSTGRES, edits={"app.items": keep})
    header = _header(
        POSTGRES,
        source_zone=resolve_source_zone(inventory.server_settings, POSTGRES),
        database_collation="en_US.UTF-8",
        catalog_is_current=False,
        preserve_foreign_keys=True,
        apply_mode="REPLACE",
    )
    kwargs = dict(
        not_migrated=[
            cr.NotMigratedRecord(
                cr.NotMigratedKind.EXTENSION, "pgcrypto", cr.NotMigratedFrom.EVALUATION,
                reason="Aurora DSQL does not support the extension.",
                action="Replace its functions in the application.",
                classification=Classification.MANUAL,
            ),
            cr.NotMigratedRecord(
                cr.NotMigratedKind.ROW_LEVEL_SECURITY, "app.items",
                cr.NotMigratedFrom.EVALUATION,
                reason="Row-level security policies are not carried.",
                action="Enforce the rule in the application.",
                classification=Classification.UNSUPPORTED,
            ),
        ],
        column_exclusions=cr.ColumnExclusions(cr.ExclusionState.NONE),
    )
    render = cr.render_report_json if fmt == "json" else cr.render_report_html
    return render(header, tables, views, **kwargs)


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
def test_golden_json(engine: str) -> None:
    text = _mysql_report("json") if engine == "mysql" else _postgres_report("json")
    pretty = json.dumps(json.loads(text), indent=2, ensure_ascii=False) + "\n"
    _assert_matches_snapshot(f"conversion_report_{engine}.json", pretty)


@pytest.mark.parametrize("engine", ["mysql", "postgres"])
def test_golden_html(engine: str) -> None:
    text = _mysql_report("html") if engine == "mysql" else _postgres_report("html")
    _assert_matches_snapshot(f"conversion_report_{engine}.html", text)


def test_golden_reports_cover_every_status_family() -> None:
    data = [json.loads(_mysql_report("json")), json.loads(_postgres_report("json"))]
    found = {
        (path.rsplit(".", 1)[-1], value)
        for report in data for path, value in _walk(report) if isinstance(value, str)
    }
    statuses = {value for key, value in found if key in ("status", "skip", "origin", "kind")}
    for expected in (
        "CONVERTED", "NOT_CREATED", "CREATED_ASYNC", "ADDED_AFTER_LOAD",
        "NOT_CREATED_NOT_ENFORCED", "NOT_CREATED_PERIOD", "NOT_IN_STORED_SCRIPT",
        "ADDED_BY_STORED_SCRIPT", "KEY_GENERATION", "CARRIED", "KEPT", "REWRITTEN",
        "SOURCE_TIME_ZONE", "DROPPED", "ADDED", "FULLTEXT_OR_SPATIAL", "UNINDEXABLE_COLUMN",
        "COMPOSITE_KEY_UNIQUENESS", "STORED_SCRIPT", "CREATED", "SKIPPED", "FAILED",
        "NOT_APPLIED", "EXCLUDE", "WITHOUT_OVERLAPS", "DEFERRABLE_KEY",
    ):
        assert expected in statuses, expected


def test_note_record_kind_defaults_to_loss() -> None:
    # A note deserialized from an older session has no kind: it is a LOSS, as on screen.
    note = ConversionWarning.model_construct(
        object_name="t", classification=Classification.MANUAL, message="m"
    )
    assert cr._note(note).kind is ConversionNoteKind.LOSS


# ---------------------------------------------------------------------------------------
# Review follow-up (2026-11-30): Needs attention, the edited key, the Skip-mode note
# ---------------------------------------------------------------------------------------


def _attention(html_text: str) -> str:
    """The Needs attention section of a rendered report."""
    return html_text.split("<h2>Needs attention</h2>\n", 1)[1].split("<h2>Tables", 1)[0]


def _attention_tile(html_text: str) -> str:
    (tile,) = re.findall(r'<div class="tile [^"]+"><b>[\d,]+</b>objects needing attention</div>',
                         html_text)
    return tile


def test_needs_attention_lists_tables_graded_review_needed() -> None:
    """A table graded Review needed (the caption's amber chip) is on the Needs attention
    list, linked to its section, and its tile counts it in the warning tone. Before, the list
    took only tables not created, Unsupported losses, views not created and objects not
    migrated, and said "Nothing needs manual work." over a lost CHECK, a dropped zero-date
    default on a NOT NULL column and a TINYINT(1) review note, with a green 0 tile."""
    check = TableDef(
        name="shop.t", columns=[_pk(), ColumnDef(name="n", mysql_type="int")],
        primary_key=["id"],
        check_constraints=[CheckConstraintDef(name="chk_n", expression="(`n` > 0)")],
    )
    zero_date = TableDef(
        name="shop.orders",
        columns=[
            _pk(),
            ColumnDef(name="flag", mysql_type="tinyint(1)"),
            ColumnDef(name="placed", mysql_type="datetime", nullable=False,
                      default="0000-00-00 00:00:00"),
        ],
        primary_key=["id"],
    )
    for table in (check, zero_date):
        record = _one(table)
        assert record.status is cr.TableStatus.CONVERTED
        assert record.severity is Classification.MANUAL, table.name
        html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [record])
        section = _attention(html_text)
        assert f'<a href="#t0001">{table.name}</a>: Review needed: ' in section, section
        assert "Nothing needs manual work" not in html_text
        assert cr.NOTHING_TO_ATTEND not in html_text
        assert _attention_tile(html_text) == (
            '<div class="tile tile-warn"><b>1</b>objects needing attention</div>'
        )


def test_needs_attention_lists_failed_applies_and_changes_since_apply() -> None:
    """A failed apply blocks (red tile) and a DDL changed since it was applied is to review:
    both are listed even for a table whose notes need nothing, and a view's too."""
    plain = TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])
    assert _one(plain).severity is Classification.AUTO
    failed = _one(plain, apply={"shop.t": cr.ObjectApply("FAILED", detail="TABLE shop.t: boom")})
    html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [failed])
    assert '<a href="#t0001">shop.t</a>: apply failed: TABLE shop.t: boom' in _attention(
        html_text
    )
    assert _attention_tile(html_text).startswith('<div class="tile tile-bad"><b>1</b>')

    changed = _one(plain, apply={
        "shop.t": cr.ObjectApply("CREATED", detail="Created.", changed_since_apply=True)
    })
    view = cr.view_record(
        ViewConversion(view="shop.v", target_ddl='CREATE VIEW "shop"."v" AS SELECT 1',
                       auto_converted=True),
        applied_ddl='CREATE VIEW "shop"."v" AS SELECT 1',
        apply=cr.ObjectApply("FAILED", detail="VIEW shop.v: boom"),
    )
    html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [changed], [view])
    section = _attention(html_text)
    # What blocks comes first, then what to review.
    assert section.index('href="#v0001">shop.v</a>: apply failed') < section.index(
        'href="#t0001">shop.t</a>: changed since applied'
    ), section
    assert _attention_tile(html_text).startswith('<div class="tile tile-bad"><b>2</b>')


def test_needs_attention_with_nothing_to_list_claims_only_what_it_checked() -> None:
    plain = TableDef(name="shop.t", columns=[_pk()], primary_key=["id"])
    html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [_one(plain)])
    assert f"<p>{cr.NOTHING_TO_ATTEND}" in _attention(html_text)
    assert "Nothing needs manual work" not in html_text
    assert _attention_tile(html_text) == (
        '<div class="tile tile-ok"><b>0</b>objects needing attention</div>'
    )
    # Objects not migrated are listed, and the tile counts each of them: in the warning
    # tone when every one is Review needed (a trigger re-created by hand), ...
    trigger = cr.NotMigratedRecord(
        cr.NotMigratedKind.TRIGGER, "shop.trg", cr.NotMigratedFrom.CONVERSION,
        classification=Classification.MANUAL,
    )
    html_text = cr.render_report_html(
        cr.ReportHeader(MYSQL), [_one(plain)], not_migrated=[trigger, trigger]
    )
    assert "2 objects not migrated" in _attention(html_text)
    assert _attention_tile(html_text).startswith('<div class="tile tile-warn"><b>2</b>')
    # ... and blocking once one is Unsupported (an event: no Aurora DSQL form), which is
    # also what a record that does not say is taken for.
    event = cr.NotMigratedRecord(
        cr.NotMigratedKind.EVENT, "shop.ev", cr.NotMigratedFrom.CONVERSION,
        classification=Classification.UNSUPPORTED,
    )
    unsaid = cr.NotMigratedRecord(
        cr.NotMigratedKind.EVENT, "shop.ev2", cr.NotMigratedFrom.CONVERSION
    )
    for blocker in (event, unsaid):
        html_text = cr.render_report_html(
            cr.ReportHeader(MYSQL), [_one(plain)], not_migrated=[trigger, blocker]
        )
        assert "2 objects not migrated" in _attention(html_text)
        assert _attention_tile(html_text).startswith('<div class="tile tile-bad"><b>2</b>')
    # Placed by that grade: after a table to review when all are Review needed, before it
    # when one blocks (what blocks comes first).
    check = TableDef(
        name="shop.c", columns=[_pk(), ColumnDef(name="n", mysql_type="int")],
        primary_key=["id"],
        check_constraints=[CheckConstraintDef(name="chk_n", expression="(`n` > 0)")],
    )
    for not_migrated, objects_first in (([trigger], False), ([trigger, event], True)):
        section = _attention(cr.render_report_html(
            cr.ReportHeader(MYSQL), [_one(check)], not_migrated=not_migrated
        ))
        table_at = section.index('<a href="#t0001">shop.c</a>: Review needed')
        objects_at = section.index("not migrated</a>")
        assert (objects_at < table_at) is objects_first, section


def _uuid_key_script() -> "tuple[TableDef, str]":
    table = TableDef(
        name="shop.orders", columns=[_pk(), ColumnDef(name="n", mysql_type="int")],
        primary_key=["id"], auto_increment_column="id",
    )
    script = (
        'CREATE SCHEMA IF NOT EXISTS "shop";\n\n'
        'CREATE TABLE "shop"."orders" (\n'
        '  "id" UUID NOT NULL DEFAULT gen_random_uuid(),\n'
        '  "n" INT,\n'
        '  PRIMARY KEY ("id")\n'
        ");"
    )
    return table, script


def test_a_stored_key_no_strategy_produces_is_never_called_keep_source_pk() -> None:
    """An edit that makes the AUTO_INCREMENT key a uuid the target generates is no key
    strategy: the report names none (not "Keep source PK", the label the picker's Keep tile
    has), says the stored script declares it, and carries no Keep note that the target
    will NOT generate it. Before, any key without an identity read as KEEP_INTEGER."""
    table, script = _uuid_key_script()
    record = _one(table, edits={"shop.orders": script})
    key = record.primary_key
    assert key.strategy is None
    assert key.default_strategy is PrimaryKeyStrategy.IDENTITY_WITH_CACHE
    messages = [note.message for note in record.all_notes]
    assert not any("WITHOUT the source's value generation" in m for m in messages), messages
    html_text = cr.render_report_html(cr.ReportHeader(MYSQL), [record])
    assert "Keep source PK" not in html_text
    assert (
        "generated column id: as your stored script declares it (the default is "
        "Server-generated (IDENTITY))" in html_text
    )
    assert "with no key strategy" in html_text
    # The picker's own Keep script is still read as kept, with its note.
    kept = render_target_ddl(build_keep_conversion(SchemaConverter(), table))
    record = _one(table, edits={"shop.orders": kept})
    assert record.primary_key.strategy is PrimaryKeyStrategy.KEEP_INTEGER
    assert any(
        "WITHOUT the source's value generation" in note.message for note in record.all_notes
    )


def test_the_skip_mode_note_of_an_edited_object_says_its_own_apply_replaces_it() -> None:
    """Before Apply, under Skip mode, an object that exists on the target is told what Apply
    does with it. Apply all leaves it as it is; so does its own Apply to target -- except for
    an object whose DDL is a stored script, which that button replaces after a confirmation
    (_apply_should_replace: an edit forces Replace). The note says so for such an object."""
    from dsql_migrator.ui.schema_conversion_apply import ApplyMode, _apply_should_replace

    assert _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=True)
    assert not _apply_should_replace(apply_mode=ApplyMode.SKIP_IF_EXISTS, edited=False)
    table = TableDef(name="shop.t", columns=[_pk(), ColumnDef(name="n", mysql_type="int")],
                     primary_key=["id"])
    script = 'CREATE TABLE "shop"."t" ("id" INT NOT NULL, "n" BIGINT, PRIMARY KEY ("id"));'
    edited = _one(table, edits={"shop.t": script}, exists={"shop.t": True})
    assert edited.ddl_source is cr.DdlSource.STORED_SCRIPT
    assert edited.apply == cr.ObjectApply(
        cr.NOT_APPLIED, detail=cr.SKIP_MODE_EXISTING_EDITED_NOTE
    )
    assert "Apply to target replaces it" in cr.SKIP_MODE_EXISTING_EDITED_NOTE
    assert _one(table, exists={"shop.t": True}).apply.detail == cr.SKIP_MODE_EXISTING_NOTE
    # Replace mode: no note; an edited view the same way as a table.
    assert _one(table, edits={"shop.t": script}, exists={"shop.t": True},
                apply_mode="REPLACE").apply == cr.ObjectApply()
    view = ViewConversion(view="shop.v", target_ddl='CREATE VIEW "shop"."v" AS SELECT 1',
                          auto_converted=True)
    edited_view = cr.view_record(view, applied_ddl='CREATE VIEW "shop"."v" AS SELECT 2',
                                 stored_script=True, exists_on_target=True)
    assert edited_view.apply.detail == cr.SKIP_MODE_EXISTING_EDITED_NOTE
    plain_view = cr.view_record(view, applied_ddl=view.target_ddl, exists_on_target=True)
    assert plain_view.apply.detail == cr.SKIP_MODE_EXISTING_NOTE


def test_exclusions_outside_the_scope_are_counted_not_called_none() -> None:
    header = cr.ReportHeader(MYSQL)
    plain = _one(TableDef(name="shop.t", columns=[_pk()], primary_key=["id"]))
    only_outside = cr.ColumnExclusions(cr.ExclusionState.NONE, outside_scope=3)
    html_text = cr.render_report_html(header, [plain], column_exclusions=only_outside)
    assert "None on the generated tables; 3 columns on other tables (as of this export" in (
        html_text
    )
    assert "<p>None on the generated tables; 3 columns on other tables." in html_text
    assert "None set" not in html_text
    data = json.loads(cr.render_report_json(header, [plain], column_exclusions=only_outside))
    assert data["column_exclusions"] == {"state": "NONE", "outside_scope": 3}
    both = cr.ColumnExclusions(
        cr.ExclusionState.SET, (cr.ExcludedColumn("shop.t", "id", ()),), outside_scope=1
    )
    html_text = cr.render_report_html(header, [plain], column_exclusions=both)
    assert "1 column; 1 column on other tables (as of this export" in html_text
    assert "<p>Also excluded: 1 column on other tables." in html_text
    none = cr.ColumnExclusions(cr.ExclusionState.NONE)
    assert "<p>None set." in cr.render_report_html(header, [plain], column_exclusions=none)
    assert json.loads(cr.render_report_json(header, [plain], column_exclusions=none))[
        "column_exclusions"
    ] == {"state": "NONE"}
