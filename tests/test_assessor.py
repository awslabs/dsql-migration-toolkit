# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the compatibility assessment rule engine.

Covers each rule (FK_PRESERVED, TRIGGER_UNSUPPORTED, PROC_PLPGSQL,
AUTO_INCREMENT, NO_PRIMARY_KEY, CI_COLLATION, PARTITIONED_TABLE, SPATIAL_TYPE,
TINYINT_BOOLEAN, BIT_TYPE, YEAR_TYPE), the most-severe aggregation strategy,
report export, and Property 8 (assessment completeness: every object is
classified exactly once).

Requirements covered: 2.1, 2.2, 2.3, 2.4, 2.5.
"""

from __future__ import annotations

import json

import pytest

from dsql_migrator.core.assessor import (
    CompatibilityAssessor,
    Rule,
    check_table_count,
    default_rules,
    export_report,
    render_text_report,
)
from dsql_migrator.core.models import (
    ConversionNoteKind,
    AssessmentReport,
    Classification,
    ColumnDef,
    EffortLevel,
    ForeignKeyDef,
    IndexDef,
    ObjectRef,
    ObjectType,
    SourceInventory,
    TableDef,
    ViewDef,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _assess(inventory: SourceInventory) -> AssessmentReport:
    return CompatibilityAssessor().assess(inventory)


def _item_for(report: AssessmentReport, object_name: str):
    return next(item for item in report.items if item.object_name == object_name)


def _table_with_pk(name: str, **kwargs) -> TableDef:
    """Build a table that, by default, triggers no rule (clean baseline)."""
    kwargs.setdefault("columns", [ColumnDef(name="id", mysql_type="INT")])
    kwargs.setdefault("primary_key", ["id"])
    return TableDef(name=name, **kwargs)


# Severity ranking used by the ordering assertions, mirroring assessor._SEVERITY.
_CONCERN_SEVERITY = {
    Classification.UNSUPPORTED: 2,
    Classification.MANUAL: 1,
    Classification.AUTO: 0,
}


# ---------------------------------------------------------------------------
# Per-rule tests
# ---------------------------------------------------------------------------


def test_fk_rule_flags_foreign_keys_as_advisory() -> None:
    # Aurora DSQL enforces foreign keys (2026-08): the converter preserves + re-creates
    # them after load, so an FK is ADVICE (RECOMMENDATION), not a required manual gap --
    # it carries no effort and reads RECOMMENDED, like the AUTO_INCREMENT note.
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "orders",
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_customer",
                        columns=["customer_id"],
                        referenced_table="customers",
                        referenced_columns=["id"],
                    )
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "orders")
    assert item.rule_id == "FK_PRESERVED"
    assert "foreign key" in item.risk.lower()
    concern = next(c for c in item.concerns if c.rule_id == "FK_PRESERVED")
    assert concern.is_advisory
    assert item.effort is None
    # Advisory-only -> AUTO (converts automatically; the FK is re-created for you), so
    # the report/summary never counts an FK-only table as "Review needed" (MANUAL).
    assert item.classification is Classification.AUTO


def test_advisory_only_table_is_auto_but_mixed_table_stays_manual() -> None:
    # Regression for the report marking advisory-only tables "Review needed": an object
    # with ONLY advisory findings is AUTO; add ONE real gap and it becomes MANUAL. The
    # report/chart/summary derive from item.classification, so this is what keeps the
    # exported report's "Review needed" count equal to the object list's.
    advisory_only = SourceInventory(
        tables=[
            _table_with_pk(
                "order_items",
                auto_increment_column="id",
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_order",
                        columns=["order_id"],
                        referenced_table="orders",
                        referenced_columns=["id"],
                    )
                ],
            )
        ]
    )
    item = _item_for(_assess(advisory_only), "order_items")
    assert item.classification is Classification.AUTO
    assert item.effort is None
    assert all(c.is_advisory for c in item.concerns)

    # A CI collation is a real gap; the same table with it is MANUAL (with effort).
    mixed = SourceInventory(
        tables=[
            _table_with_pk(
                "order_items",
                auto_increment_column="id",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(
                        name="name", mysql_type="VARCHAR(50)",
                        collation="utf8mb4_general_ci",
                    ),
                ],
            )
        ]
    )
    mixed_item = _item_for(_assess(mixed), "order_items")
    assert mixed_item.classification is Classification.MANUAL
    assert mixed_item.effort is not None


def test_a_mysql_trigger_is_review_needed_and_rewritten_in_plpgsql() -> None:
    """Aurora DSQL supports triggers (with a PL/pgSQL trigger function), so a MySQL trigger
    is no longer UNSUPPORTED / SIGNIFICANT: the tool still does not migrate it, so it is
    MANUAL (a LOSS until re-created), MEDIUM, and the advice is to rewrite its body and
    create it only after the load. The rule id stays, because the docs and saved sessions
    name it."""
    from dsql_migrator.core.assessor import TRIGGER_TIMING

    inventory = SourceInventory(
        triggers=[ObjectRef(name="trg_audit", object_type=ObjectType.TRIGGER)]
    )
    item = _item_for(_assess(inventory), "trg_audit")
    assert item.rule_id == "TRIGGER_UNSUPPORTED"
    assert item.classification is Classification.MANUAL
    assert item.effort is EffortLevel.MEDIUM
    (concern,) = item.concerns
    assert concern.note_kind is ConversionNoteKind.LOSS
    assert item.risk.startswith("This tool does not migrate triggers.")
    assert "PL/pgSQL trigger function" in item.risk and "MySQL trigger" in item.risk
    assert "RETURNS trigger" in item.recommendation
    assert "NEW.col := ... followed by RETURN NEW" in item.recommendation
    assert "SIGNAL becomes RAISE EXCEPTION" in item.recommendation
    # The PL/pgSQL gaps -- and a query loop is NOT one of them.
    assert "no EXCEPTION blocks" in item.recommendation
    assert "(a FOR ... IN query loop works)" in item.recommendation
    # When to create it: after the load, at cut over for CDC, because the copied rows
    # already hold what the source trigger did.
    assert item.recommendation.endswith(TRIGGER_TIMING)
    assert "only after the data load" in TRIGGER_TIMING
    assert "at cut over, after the final drain" in TRIGGER_TIMING
    assert "applies it again" in TRIGGER_TIMING
    assert "Drop & reload" in TRIGGER_TIMING
    assert "no trigger object" not in item.risk
    assert "application" not in item.recommendation  # a MySQL trigger body has a DSQL form


def test_a_mysql_routine_is_review_needed_and_rewritten_in_plpgsql() -> None:
    inventory = SourceInventory(
        routines=[ObjectRef(name="sp_recalc", object_type=ObjectType.ROUTINE)]
    )
    item = _item_for(_assess(inventory), "sp_recalc")
    assert item.rule_id == "PROC_PLPGSQL"
    assert item.classification is Classification.MANUAL
    assert item.effort is EffortLevel.SIGNIFICANT
    assert item.risk == (
        "This tool does not migrate routines. Aurora DSQL runs SQL and PL/pgSQL functions "
        "and procedures (with CALL and DO), but this routine is written in MySQL's "
        "procedural SQL, so it has to be rewritten."
    )
    assert item.recommendation.startswith("Rewrite it in PL/pgSQL")
    # A cursor loop and its NOT FOUND handler have a PL/pgSQL form (a FOR ... IN query
    # loop), and an EXIT handler that only rolls back and re-signals is PL/pgSQL's default
    # (the error aborts the transaction): only a handler that catches an error and carries
    # on has none (no EXCEPTION blocks). Telling the user that every handler "moves to the
    # application" sent the whole cursor-loop idiom out of the database.
    assert (
        "A cursor loop and its NOT FOUND handler become a FOR ... IN query loop"
        in item.recommendation
    )
    assert "an EXIT handler that only rolls back and re-signals can go" in item.recommendation
    assert (
        "A handler that catches an error and carries on has no Aurora DSQL form"
        in item.recommendation
    )
    assert "DECLARE ... HANDLER has no Aurora DSQL form" not in item.recommendation
    assert "3,000 rows" in item.recommendation
    assert "LANGUAGE SQL function" not in item.recommendation


def test_procedures_and_functions_are_categorized_separately() -> None:
    inventory = SourceInventory(
        routines=[
            ObjectRef(name="sp_recalc", object_type=ObjectType.PROCEDURE),
            ObjectRef(name="fn_total", object_type=ObjectType.FUNCTION),
        ]
    )
    report = _assess(inventory)
    proc = _item_for(report, "sp_recalc")
    func = _item_for(report, "fn_total")
    assert proc.kind == "PROCEDURE" and proc.classification is Classification.MANUAL
    assert func.kind == "FUNCTION" and func.classification is Classification.MANUAL
    assert "does not migrate stored procedures" in proc.risk
    assert "this stored procedure is written" in proc.risk
    assert "does not migrate functions" in func.risk
    assert "this function is written" in func.risk


def test_trigger_and_routine_findings_match_the_shared_texts() -> None:
    """Evaluation and Schema Conversion say the same thing about one trigger or routine:
    both read these helpers, per engine."""
    from dsql_migrator.core.assessor import (
        ProcedureRule,
        TriggerRule,
        routine_finding_texts,
        trigger_finding_texts,
    )

    inventory = SourceInventory(
        triggers=[ObjectRef(name="t", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="f", object_type=ObjectType.FUNCTION)],
    )
    for is_postgres in (False, True):
        (trigger,) = TriggerRule(is_postgres=is_postgres).evaluate(inventory)
        (routine,) = ProcedureRule(is_postgres=is_postgres).evaluate(inventory)
        assert (trigger.risk, trigger.recommendation) == trigger_finding_texts(
            is_postgres=is_postgres
        )
        assert (routine.risk, routine.recommendation) == routine_finding_texts(
            "function", is_postgres=is_postgres
        )
    assert trigger_finding_texts(is_postgres=True) != trigger_finding_texts(
        is_postgres=False
    )
    assert routine_finding_texts("function", is_postgres=True) != routine_finding_texts(
        "function", is_postgres=False
    )


def test_auto_increment_rule_reads_as_throughput_advice_not_a_failure() -> None:
    """An AUTO_INCREMENT key converts cleanly; changing it is a throughput choice.

    Schema Conversion already made this correction (``ConversionNoteKind.RECOMMENDATION``
    in ``core/converter.py``, v0.1.151) while this rule kept saying the key "causes hot
    partitions in Aurora DSQL" -- so the two screens contradicted each other about the
    same key, and advice was worded like a defect.
    """
    inventory = SourceInventory(
        tables=[_table_with_pk("users", auto_increment_column="id")]
    )
    item = _item_for(_assess(inventory), "users")
    assert item.rule_id == "AUTO_INCREMENT"
    # An object whose ONLY finding is advisory (throughput advice, no defect) is AUTO,
    # not MANUAL -- otherwise the report/chart/summary count it as "Review needed" while
    # the object list shows it as RECOMMENDED, and the two disagree on the same table.
    # The advice is still surfaced as an advisory concern below.
    assert item.classification is Classification.AUTO
    assert item.effort is None
    concern = next(c for c in item.concerns if c.rule_id == "AUTO_INCREMENT")
    assert concern.is_advisory
    text = item.risk.lower()
    # Leads with what is TRUE of the table, not with a consequence: the default keeps the
    # key generating (a cached identity), and the throughput half is optional advice.
    assert "converts cleanly" in text and "keeps generating values" in text
    assert "throughput" in item.recommendation.lower()
    # The partitioning mechanism is still explained -- that is the actionable part.
    assert "primary-key order" in text
    # But it is no longer asserted as a failure the operator has to fix.
    assert "cause hot partitions" not in text
    assert "optional" in item.recommendation.lower()


def test_no_primary_key_rule_classifies_table_unsupported() -> None:
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="events",
                columns=[ColumnDef(name="payload", mysql_type="TEXT")],
                primary_key=[],
            )
        ]
    )
    item = _item_for(_assess(inventory), "events")
    assert item.rule_id == "NO_PRIMARY_KEY"
    assert item.classification is Classification.UNSUPPORTED


def test_ci_collation_rule_classifies_table_manual() -> None:
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "people",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(
                        name="name",
                        mysql_type="VARCHAR(100)",
                        collation="utf8mb4_general_ci",
                    ),
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "people")
    assert item.rule_id == "CI_COLLATION"
    assert item.classification is Classification.MANUAL
    assert "collation" in item.risk.lower()


def test_partitioned_table_finding_is_the_converters_own_text_and_advisory() -> None:
    """Evaluation and Schema Conversion must not grade or describe this differently.

    They did: Evaluation said "Manual partitioning is not used by Aurora DSQL" / "Remove
    the manual partitioning", graded MANUAL with MEDIUM effort, while the converter graded
    the identical fact a RECOMMENDATION with zero losses and a clean target DDL. And
    "remove the manual partitioning" is work the operator must NOT do -- the source is
    read-only -- and does not need to do on the target either. The rule now takes the
    converter's own message, so the two cannot drift apart again.
    """
    from dsql_migrator.core.assessor import PartitionedTableRule
    from dsql_migrator.core.converter import _partitioned_table_warning

    table = _table_with_pk("metrics", partitioned=True)
    inventory = SourceInventory(tables=[table])

    for is_postgres in (False, True):
        finding = PartitionedTableRule(is_postgres=is_postgres).evaluate(inventory)[0]
        expected = _partitioned_table_warning(table, is_postgres=is_postgres)
        assert expected is not None
        assert finding.risk == expected.message, is_postgres
        # Advisory, like the converter's note -- not a blocking loss.
        assert finding.note_kind is ConversionNoteKind.RECOMMENDATION
        # And it must not tell the operator to change the READ-ONLY source.
        assert "Remove the manual partitioning" not in finding.recommendation
        assert "do NOT change the source" in finding.recommendation

    # The engines describe their own mechanism, never the other's.
    pg = PartitionedTableRule(is_postgres=True).evaluate(inventory)[0].risk
    mysql = PartitionedTableRule().evaluate(inventory)[0].risk
    assert "declarative partitioning" in pg and "PARTITION (p1)" not in pg
    assert "MySQL native partitioning" in mysql

    item = _item_for(_assess(inventory), "metrics")
    assert item.rule_id == "PARTITIONED_TABLE"


def test_spatial_type_rule_classifies_table_manual_not_unsupported() -> None:
    # Spatial columns are auto-substituted to bytea (WKB preserved), so the table
    # migrates -- it is MANUAL (review whether bytea suffices), not UNSUPPORTED.
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "places",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="location", mysql_type="GEOMETRY"),
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "places")
    assert item.rule_id == "SPATIAL_TYPE"
    assert item.classification is Classification.MANUAL
    assert "bytea" in item.risk


def test_clean_table_is_classified_auto() -> None:
    inventory = SourceInventory(tables=[_table_with_pk("settings")])
    item = _item_for(_assess(inventory), "settings")
    assert item.classification is Classification.AUTO
    assert item.rule_id == "COMPATIBLE"
    # AUTO objects need no manual work, so they carry no effort estimate.
    assert item.effort is None


def test_medium_effort_for_spatial_type() -> None:
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "places",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="location", mysql_type="GEOMETRY"),
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "places")
    assert item.effort is EffortLevel.MEDIUM


def test_tinyint_one_flagged_manual_matching_converter() -> None:
    # Regression: the assessor used to return AUTO/COMPATIBLE for a table whose
    # only notable column was TINYINT(1)/BIT/YEAR, contradicting the converter's
    # MANUAL classification and the "no silent compatible" guarantee. TINYINT(1)
    # in particular is table-fatal at Full Load if a value is outside 0/1.
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "flags",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="active", mysql_type="TINYINT(1)"),
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "flags")
    assert item.rule_id == "TINYINT_BOOLEAN"
    assert item.classification is Classification.MANUAL


def test_wide_tinyint_is_not_flagged_as_boolean() -> None:
    # A wider TINYINT(n) is a normal small integer, not the boolean convention.
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "counts",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="n", mysql_type="TINYINT(4)"),
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "counts")
    assert item.classification is Classification.AUTO


def test_bit_and_year_flagged_manual() -> None:
    inventory = SourceInventory(
        tables=[
            _table_with_pk(
                "t_bit",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="flags", mysql_type="BIT(8)"),
                ],
            ),
            _table_with_pk(
                "t_year",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="yr", mysql_type="YEAR"),
                ],
            ),
        ]
    )
    report = _assess(inventory)
    bit_item = _item_for(report, "t_bit")
    year_item = _item_for(report, "t_year")
    assert bit_item.rule_id == "BIT_TYPE"
    assert bit_item.classification is Classification.MANUAL
    assert year_item.rule_id == "YEAR_TYPE"
    assert year_item.classification is Classification.MANUAL


def test_view_with_no_rules_is_classified_auto() -> None:
    inventory = SourceInventory(
        views=[ViewDef(name="active_orders", definition="SELECT 1")]
    )
    item = _item_for(_assess(inventory), "active_orders")
    assert item.classification is Classification.AUTO


# ---------------------------------------------------------------------------
# Aggregation: most severe classification wins
# ---------------------------------------------------------------------------


def test_most_severe_classification_wins_when_multiple_rules_match() -> None:
    # Table has a foreign key (MANUAL) AND no primary key (UNSUPPORTED).
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="line_items",
                columns=[ColumnDef(name="order_id", mysql_type="INT")],
                primary_key=[],
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_order",
                        columns=["order_id"],
                        referenced_table="orders",
                        referenced_columns=["id"],
                    )
                ],
            )
        ]
    )
    item = _item_for(_assess(inventory), "line_items")
    # UNSUPPORTED outranks the advisory FK finding.
    assert item.classification is Classification.UNSUPPORTED
    assert item.rule_id == "NO_PRIMARY_KEY"
    # Findings from both rules are preserved in the combined recommendation.
    assert "foreign key" in item.recommendation.lower()
    assert "primary key" in item.recommendation.lower()
    # The FK finding is advisory (no effort); the no-PK gap is MEDIUM and governs.
    assert item.effort is EffortLevel.MEDIUM


# ---------------------------------------------------------------------------
# Difficulty summary
# ---------------------------------------------------------------------------


def test_report_summary_counts_objects_by_classification() -> None:
    inventory = SourceInventory(
        tables=[
            _table_with_pk("clean"),  # AUTO (no findings)
            # Advisory-only (AUTO_INCREMENT throughput note) -> AUTO, NOT MANUAL: the
            # summary drives the report/chart "Review needed" count, which must match the
            # object list (advisory findings read RECOMMENDED there, not Review needed).
            _table_with_pk("auto_inc", auto_increment_column="id"),  # AUTO (advisory only)
            _table_with_pk(
                "ci",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(
                        name="name", mysql_type="VARCHAR(50)",
                        collation="utf8mb4_general_ci",
                    ),
                ],
            ),  # MANUAL (real gap: CI collation)
            TableDef(name="no_pk", primary_key=[]),  # UNSUPPORTED
        ]
    )
    report = _assess(inventory)
    assert report.summary == {
        Classification.AUTO: 2,
        Classification.MANUAL: 1,
        Classification.UNSUPPORTED: 1,
    }


# ---------------------------------------------------------------------------
# Property 8 — assessment completeness
# ---------------------------------------------------------------------------


def _representative_inventory() -> SourceInventory:
    return SourceInventory(
        tables=[
            _table_with_pk("clean"),
            _table_with_pk("auto_inc", auto_increment_column="id"),
            TableDef(name="no_pk", primary_key=[]),
            _table_with_pk(
                "ci_table",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(
                        name="label",
                        mysql_type="VARCHAR(50)",
                        collation="utf8mb4_unicode_ci",
                    ),
                ],
            ),
            _table_with_pk("partitioned", partitioned=True),
            _table_with_pk(
                "spatial",
                columns=[
                    ColumnDef(name="id", mysql_type="INT"),
                    ColumnDef(name="shape", mysql_type="POLYGON"),
                ],
            ),
            _table_with_pk(
                "with_fk",
                foreign_keys=[
                    ForeignKeyDef(
                        name="fk_x",
                        columns=["x_id"],
                        referenced_table="x",
                        referenced_columns=["id"],
                    )
                ],
            ),
        ],
        views=[ViewDef(name="v_orders", definition="SELECT 1")],
        triggers=[ObjectRef(name="trg_audit", object_type=ObjectType.TRIGGER)],
        routines=[ObjectRef(name="sp_recalc", object_type=ObjectType.ROUTINE)],
    )


def test_property_8_every_object_classified_exactly_once() -> None:
    """Property 8: every inventory object has exactly one classification."""
    inventory = _representative_inventory()
    report = _assess(inventory)

    expected_names = (
        [table.name for table in inventory.tables]
        + [view.name for view in inventory.views]
        + [trigger.name for trigger in inventory.triggers]
        + [routine.name for routine in inventory.routines]
    )

    # Exactly one item per object: no object left unclassified, none duplicated.
    assert len(report.items) == len(expected_names)
    assert sorted(item.object_name for item in report.items) == sorted(expected_names)

    valid = set(Classification)
    assert all(item.classification in valid for item in report.items)

    # The summary accounts for every object.
    assert sum(report.summary.values()) == len(expected_names)


def test_property_8_holds_for_empty_inventory() -> None:
    report = _assess(SourceInventory())
    assert report.items == []
    assert report.summary == {
        Classification.AUTO: 0,
        Classification.MANUAL: 0,
        Classification.UNSUPPORTED: 0,
    }


def test_assessor_accepts_custom_extensible_rules() -> None:
    class AlwaysManualRule(Rule):
        rule_id = "ALWAYS_MANUAL"

        def evaluate(self, inventory):
            from dsql_migrator.core.assessor import Finding, KIND_TABLE, ObjectKey

            return [
                Finding(
                    object=ObjectKey(KIND_TABLE, table.name),
                    rule_id=self.rule_id,
                    classification=Classification.MANUAL,
                    risk="custom",
                    recommendation="custom",
                )
                for table in inventory.tables
            ]

    inventory = SourceInventory(tables=[_table_with_pk("t")])
    report = CompatibilityAssessor(rules=[AlwaysManualRule()]).assess(inventory)
    item = _item_for(report, "t")
    assert item.rule_id == "ALWAYS_MANUAL"
    assert item.classification is Classification.MANUAL


def test_default_rules_source_type_seam() -> None:
    from dsql_migrator.core.models import SourceType

    # MySQL is byte-identical to the no-arg default (rule order preserved for ties).
    assert [type(r).__name__ for r in default_rules(SourceType.MYSQL)] == [
        type(r).__name__ for r in default_rules()
    ]
    # PostgreSQL has PG-specific rules (DSQL-unsupported column types, and unsupported
    # relations -- materialized views / foreign tables); the REST are the shared
    # source-neutral structural rules -- a proper subset of the MySQL ids (PG drops the
    # MySQL type/feature rules). Detailed assertions in tests/test_assessor_postgres.py.
    # PG-only rule ids: a condition MySQL has no equivalent for, so they are legitimately
    # absent from the MySQL set rather than a drift between the two lists.
    _PG_SPECIFIC = {
        "PG_UNSUPPORTED_TYPE",
        "PG_UNSUPPORTED_RELATION",
        "PG_CHARACTER_LENGTH",
        # A non-PK serial / GENERATED AS IDENTITY column. MySQL allows only ONE
        # AUTO_INCREMENT column and it must be a key, so the condition cannot arise there.
        "NON_KEY_SEQUENCE",
        # A bare numeric: MySQL's bare DECIMAL means DECIMAL(10,0), so it never rounds.
        "PG_UNCONSTRAINED_NUMERIC",
        # A PostgreSQL type a pgoutput change event cannot carry (array/geometric types).
        "CDC_UNCARRYABLE_COLUMN",
        # PostgreSQL partial / non-btree indexes and column collations.
        "PG_INDEX_NOT_PRESERVED",
        "PG_COLLATION_DROPPED",
        # Keys and indexes over json/jsonb/interval/timetz columns (no index support).
        "PG_UNINDEXABLE_COLUMN",
        # A PostgreSQL view over enum / array / range columns the conversion re-types.
        "VIEW_REMODELLED_COLUMN",
        # EXCLUDE constraints and PostgreSQL 18 WITHOUT OVERLAPS keys (G151): MySQL has
        # neither.
        "PG_EXCLUSION_CONSTRAINT",
        "PG_TEMPORAL_KEY",
        # DEFERRABLE primary / unique keys and PostgreSQL 18 NOT ENFORCED foreign keys
        # (G152): MySQL has neither.
        "PG_DEFERRABLE_KEY",
        "PG_FK_NOT_ENFORCED",
        # PostgreSQL 18 PERIOD foreign keys (G163): MySQL has none.
        "PG_FK_PERIOD",
        # PostgreSQL 18 NOT NULL ... NOT VALID columns (G167): MySQL has none.
        "PG_NOT_NULL_NOT_VALID",
    }
    pg_ids = {r.rule_id for r in default_rules(SourceType.POSTGRES)}
    mysql_ids = {r.rule_id for r in default_rules(SourceType.MYSQL)}
    assert _PG_SPECIFIC <= pg_ids
    assert (pg_ids - _PG_SPECIFIC) < mysql_ids  # rest are shared structural
    assert "ENUM_SET_TYPE" not in pg_ids  # MySQL type rules never run for PG


def test_default_rules_contains_all_documented_rule_ids() -> None:
    rule_ids = {rule.rule_id for rule in default_rules()}
    assert rule_ids == {
        "FK_PRESERVED",
        "CHECK_CONSTRAINT_DROPPED",
        "FK_CASCADE_CDC_GAP",
        "CDC_TOPIC_NAME",
        "TRIGGER_UNSUPPORTED",
        "PROC_PLPGSQL",
        "EVENT_UNSUPPORTED",
        "AUTO_INCREMENT",
        "NO_PRIMARY_KEY",
        "BYTEA_KEY",
        "CI_COLLATION",
        "PARTITIONED_TABLE",
        "SPATIAL_TYPE",
        "TOO_MANY_COLUMNS",
        "TOO_MANY_INDEXES",
        "TOO_MANY_KEY_COLUMNS",
        "NAME_COLLISION",
        "IDENTIFIER_LENGTH",
        "OVERSIZED_LOB",
        "NUMERIC_PRECISION",
        "ENUM_SET_TYPE",
        "TINYINT_BOOLEAN",
        "BIT_TYPE",
        "YEAR_TYPE",
        "TIME_TYPE",
        "EXPRESSION_INDEX",
        "DEFAULT_DROPPED",
        "VIEW_UNSUPPORTED_SQL",
        "VIEW_DEFINITION_UNREADABLE",
        "VIEW_NOT_CONVERTED",
        "GENERATED_COLUMN",
        "ON_UPDATE_TIMESTAMP",
        "UNSUPPORTED_INDEX_TYPE",
    }


def test_generated_column_rule_classifies_table_manual() -> None:
    table = _table_with_pk(
        "orders",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="total", mysql_type="DECIMAL(10,2)", generated=True),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "orders")
    assert item.rule_id == "GENERATED_COLUMN"
    assert item.classification is Classification.MANUAL
    assert "total" in item.risk


def test_on_update_timestamp_rule_classifies_table_manual() -> None:
    table = _table_with_pk(
        "orders",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(
                name="updated_at",
                mysql_type="TIMESTAMP",
                auto_update_timestamp=True,
            ),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "orders")
    assert item.rule_id == "ON_UPDATE_TIMESTAMP"
    assert item.classification is Classification.MANUAL
    assert item.effort is EffortLevel.SIMPLE
    # Aurora DSQL has triggers now: a BEFORE UPDATE one reproduces the clause, created
    # after the load so it does not re-stamp the rows CDC copies.
    assert "no ON UPDATE clause" in item.recommendation
    assert "or triggers" not in item.recommendation
    assert "BEFORE UPDATE trigger" in item.recommendation
    assert "NEW.col := CURRENT_TIMESTAMP" in item.recommendation
    assert "only after the data load (at cut over for a CDC migration)" in item.recommendation
    assert "re-stamps the copied value" in item.recommendation


def test_unsupported_index_type_rule_flags_fulltext_spatial() -> None:
    table = _table_with_pk(
        "articles",
        indexes=[
            IndexDef(name="ft_body", columns=["body"], index_type="FULLTEXT"),
            IndexDef(name="ix_name", columns=["name"], index_type="BTREE"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "articles")
    assert item.rule_id == "UNSUPPORTED_INDEX_TYPE"
    # The table migrates; only the full-text search is lost -- graded as the conversion does.
    assert item.classification is Classification.MANUAL
    assert "ft_body" in item.risk and "ix_name" not in item.risk


def test_event_unsupported_rule_classifies_event_unsupported() -> None:
    inventory = SourceInventory(
        events=[ObjectRef(name="evt_nightly", object_type=ObjectType.EVENT)]
    )
    item = _item_for(_assess(inventory), "evt_nightly")
    assert item.rule_id == "EVENT_UNSUPPORTED"
    # Unchanged by Aurora DSQL's trigger and PL/pgSQL support: it has no scheduler.
    assert item.classification is Classification.UNSUPPORTED
    assert item.effort is EffortLevel.SIGNIFICANT
    assert item.kind == "EVENT"
    assert "EventBridge Scheduler" in item.recommendation
    assert "CALLs a PL/pgSQL procedure" in item.recommendation


def test_event_finding_and_conversion_note_share_one_text() -> None:
    """Evaluation's EVENT_UNSUPPORTED and Schema Conversion's note on the same event (which
    the conversion report's "What to do" shows) read one shared pair: the conversion note
    used to stop at "invoking a Lambda function", without Evaluation's CALL option."""
    from dsql_migrator.core.assessor import EventRule, event_finding_texts
    from dsql_migrator.core.converter import _object_reimplementation_notes

    inventory = SourceInventory(
        events=[ObjectRef(name="evt_nightly", object_type=ObjectType.EVENT)]
    )
    (finding,) = EventRule().evaluate(inventory)
    assert (finding.risk, finding.recommendation) == event_finding_texts()
    for is_postgres in (False, True):
        ((name, classification, why, action),) = _object_reimplementation_notes(
            inventory, is_postgres=is_postgres
        )
        assert (name, classification) == ("evt_nightly", Classification.UNSUPPORTED)
        assert (why, action) == event_finding_texts()
    assert "CALLs a PL/pgSQL procedure" in event_finding_texts()[1]


def test_too_many_columns_rule_classifies_table_unsupported() -> None:
    wide = _table_with_pk(
        "wide",
        columns=[ColumnDef(name=f"c{i}", mysql_type="INT") for i in range(256)],
        primary_key=["c0"],
    )
    item = _item_for(_assess(SourceInventory(tables=[wide])), "wide")
    assert item.rule_id == "TOO_MANY_COLUMNS"
    assert item.classification is Classification.UNSUPPORTED


def test_too_many_columns_rule_allows_table_at_the_limit() -> None:
    at_limit = _table_with_pk(
        "ok",
        columns=[ColumnDef(name=f"c{i}", mysql_type="INT") for i in range(255)],
        primary_key=["c0"],
    )
    item = _item_for(_assess(SourceInventory(tables=[at_limit])), "ok")
    assert item.classification is Classification.AUTO


def test_oversized_lob_rule_flags_large_text_blob_manual() -> None:
    table = _table_with_pk(
        "docs",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="body", mysql_type="LONGTEXT"),
            ColumnDef(name="blob", mysql_type="MEDIUMBLOB"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "docs")
    assert item.rule_id == "OVERSIZED_LOB"
    assert item.classification is Classification.MANUAL
    assert "body" in item.risk and "blob" in item.risk
    # The CDC consequence is not always a per-row dead letter: a change event over the
    # Kafka message limit stops the single-task source connector for every table.
    assert "stops CDC for every table" in item.risk


def test_oversized_lob_rule_ignores_small_text_blob() -> None:
    table = _table_with_pk(
        "notes",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="note", mysql_type="TEXT"),
            ColumnDef(name="thumb", mysql_type="BLOB"),
        ],
    )
    # TEXT/BLOB (<= 64 KiB) fit within the DSQL 1 MiB limit -> no finding.
    item = _item_for(_assess(SourceInventory(tables=[table])), "notes")
    assert item.classification is Classification.AUTO


def test_oversized_lob_rule_flags_mysql_json_like_longtext() -> None:
    """G13: a MySQL JSON document is bounded only by max_allowed_packet (up to 1 GiB) and
    converts to DSQL json, whose 1 MiB per-value limit applies to the compressed size. It
    used to read AUTO here, so an oversized document surfaced only as a quarantined or
    dead-lettered row. Graded exactly like LONGTEXT and PostgreSQL json/jsonb."""
    table = _table_with_pk(
        "shop.t",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="metadata", mysql_type="JSON"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "shop.t")
    assert item.rule_id == "OVERSIZED_LOB"
    assert item.classification is Classification.MANUAL
    assert item.effort is EffortLevel.MEDIUM
    assert [c.note_kind for c in item.concerns] == [ConversionNoteKind.LOSS]
    assert "Columns (metadata)" in item.risk and "JSON" in item.risk
    assert "dead-lettered during CDC" in item.risk
    # A JSON document can reach 1 GiB, and with binlog_row_image=FULL an UPDATE carries it
    # in both images: past the CDC message limit (MaxMessageBytes, 4 MiB by default) the
    # event is never dead-lettered -- the source task fails and CDC stops for every table.
    assert "stops CDC for every table" in item.risk
    assert "an UPDATE carries the value twice" in item.risk
    assert (
        "TEXT family or JSON column the limit applies to the COMPRESSED size"
        in item.recommendation
    )


def test_decimal_precision_rule_flags_over_38_unsupported() -> None:
    table = _table_with_pk(
        "money",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            # Beyond DSQL's DOCUMENTED maximum (1000). This read DECIMAL(40,2) while the
            # constant said 38 -- a spec DSQL actually stores fine, graded UNSUPPORTED.
            ColumnDef(name="amount", mysql_type="DECIMAL(1001,2)"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "money")
    assert item.rule_id == "NUMERIC_PRECISION"
    assert item.classification is Classification.UNSUPPORTED


def test_decimal_precision_rule_allows_within_limit() -> None:
    table = _table_with_pk(
        "money_ok",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="amount", mysql_type="DECIMAL(38,4)"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "money_ok")
    assert item.classification is Classification.AUTO


def test_enum_set_rule_classifies_table_manual() -> None:
    table = _table_with_pk(
        "users",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="status", mysql_type="ENUM('a','b')"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "users")
    assert item.rule_id == "ENUM_SET_TYPE"
    assert item.classification is Classification.MANUAL
    assert "status" in item.risk


def test_view_rule_flags_unsupported_sql_manual() -> None:
    """Graded by the conversion: a function it leaves untranslated fails the CREATE VIEW;
    one it translates (GROUP_CONCAT -> string_agg) is no finding -- the old name list
    flagged that and missed this."""
    inventory = SourceInventory(
        views=[
            ViewDef(
                name="v_report",
                definition="SELECT FIND_IN_SET('a', tags) AS hit FROM app.users",
            ),
            ViewDef(
                name="v_names",
                definition="SELECT GROUP_CONCAT(name) AS names FROM app.users",
            ),
        ]
    )
    report = _assess(inventory)
    item = _item_for(report, "v_report")
    assert item.rule_id == "VIEW_NOT_CONVERTED"
    assert item.classification is Classification.MANUAL
    assert item.kind == "VIEW"
    assert "FIND_IN_SET()" in item.risk
    assert _item_for(report, "v_names").classification is Classification.AUTO


def test_view_rule_leaves_clean_view_auto() -> None:
    inventory = SourceInventory(
        views=[ViewDef(name="v_ok", definition="SELECT id, name FROM app.users")]
    )
    item = _item_for(_assess(inventory), "v_ok")
    assert item.classification is Classification.AUTO


def test_inventory_rule_notes_multiple_source_databases_as_advice() -> None:
    # Schema Conversion already lands each database as its own schema, so this is a
    # RECOMMENDED note with no effort -- not a MANUAL "consolidate them" gap.
    inventory = SourceInventory(
        tables=[_table_with_pk("db1.orders"), _table_with_pk("db2.users")]
    )
    item = _item_for(_assess(inventory), "2 source databases")
    assert item.rule_id == "MULTIPLE_DATABASES"
    assert item.classification is Classification.AUTO
    assert item.effort is None
    assert item.kind == "DATABASE"
    (concern,) = item.concerns
    assert concern.is_advisory
    assert "Consolidate" not in item.recommendation
    assert "Aurora DSQL allows 1,000 schemas per database; this migration needs 2" in (
        item.recommendation
    )


def test_inventory_rule_single_database_emits_no_finding() -> None:
    inventory = SourceInventory(
        tables=[_table_with_pk("db1.orders"), _table_with_pk("db1.users")]
    )
    report = _assess(inventory)
    assert not any(item.rule_id == "MULTIPLE_DATABASES" for item in report.items)


def test_check_table_count_flags_over_the_limit_unsupported() -> None:
    over = SourceInventory(
        tables=[_table_with_pk(f"t{i}") for i in range(1001)]
    )
    (item,) = check_table_count(over)
    assert item.rule_id == "TABLE_COUNT_LIMIT"
    assert item.classification is Classification.UNSUPPORTED
    assert item.kind == "DATABASE"
    # At/under the limit -> no finding.
    assert check_table_count(SourceInventory(tables=[_table_with_pk("t")])) == []


# ---------------------------------------------------------------------------
# Report export
# ---------------------------------------------------------------------------


def test_export_report_json_is_valid_and_round_trips() -> None:
    report = _assess(_representative_inventory())
    payload = export_report(report, "json")
    parsed = json.loads(payload)
    assert "items" in parsed and "summary" in parsed
    assert AssessmentReport.model_validate(parsed) == report


def test_export_report_text_contains_summary_and_items() -> None:
    report = _assess(_representative_inventory())
    text = export_report(report, "text")
    assert "Compatibility Assessment Report" in text
    assert "Difficulty summary" in text
    assert "Estimated manual effort" in text
    assert "no_pk" in text
    assert "[UNSUPPORTED]" in text


def test_export_report_rejects_unknown_format() -> None:
    report = _assess(SourceInventory())
    try:
        export_report(report, "xml")
    except ValueError as exc:
        assert "unsupported report format" in str(exc)
    else:  # pragma: no cover - the call must raise
        raise AssertionError("expected ValueError for unknown format")


def test_export_report_html_is_standalone_document() -> None:
    report = _assess(_representative_inventory())
    markup = export_report(report, "html")
    assert markup.startswith("<!DOCTYPE html>")
    assert "<title>MySQL to Aurora DSQL Compatibility Assessment</title>" in markup
    assert "Classification summary" in markup
    assert "Estimated manual effort" in markup
    # Objects and their kinds appear in the table.
    assert "no_pk" in markup
    assert "TABLE" in markup
    assert markup.rstrip().endswith("</html>")


def test_export_report_html_escapes_content() -> None:
    inventory = SourceInventory(
        tables=[TableDef(name="t<x>", primary_key=[])]
    )
    markup = export_report(_assess(inventory), "html")
    # A '<' in an object name must be escaped, never emitted raw.
    assert "t&lt;x&gt;" in markup


def test_export_report_html_includes_compatibility_chart() -> None:
    report = _assess(_representative_inventory())
    markup = export_report(report, "html")
    # The HTML export embeds the per-kind chart (self-contained, no external
    # scripts) with its legend. Split by CLASSIFICATION, matching the UI chart --
    # the export follows the screen so the two never disagree.
    assert "Compatibility by object kind" in markup
    assert 'class="chart"' in markup
    assert "% need attention" in markup
    for label in ("Automatic", "Review needed", "Unsupported"):
        assert label in markup
    # Effort words belong to the effort summary, not to this chart's legend.
    assert "Simple actions" not in markup


def test_export_report_html_has_client_side_filters() -> None:
    report = _assess(_representative_inventory())
    markup = export_report(report, "html")
    # Filter controls for type/classification/effort + search, and the rows
    # carry the data attributes the inline filter script reads.
    assert 'id="f-kind"' in markup
    assert 'id="f-class"' in markup
    assert 'id="f-effort"' in markup
    assert 'id="f-search"' in markup
    assert 'id="assessed-objects"' in markup
    assert "data-classification=" in markup and "data-kind=" in markup
    # The filter is self-contained inline JS (no external dependency).
    assert "addEventListener" in markup


def test_render_html_report_includes_target_analysis() -> None:
    from dsql_migrator.core.assessor import render_html_report
    from dsql_migrator.core.models import TargetInventory

    report = _assess(_representative_inventory())
    markup = render_html_report(
        report, target=TargetInventory(), conflicts=["public.users"]
    )
    assert "Target analysis (Aurora DSQL)" in markup
    assert "schemas" in markup
    # A name conflict is surfaced in the export.
    assert "public.users" in markup
    assert "may conflict" in markup
    # Without target data the section is omitted.
    assert "Target analysis (Aurora DSQL)" not in render_html_report(report)


def test_render_text_report_matches_export_text() -> None:
    report = _assess(_representative_inventory())
    assert render_text_report(report) == export_report(report, "text")



# ---------------------------------------------------------------------------
# FK referential actions: the CDC gap (MySQL bug #32506)
# ---------------------------------------------------------------------------


def _fk(name="fk_child", *, on_delete=None, on_update=None):
    from dsql_migrator.core.models import ForeignKeyDef

    return ForeignKeyDef(
        name=name,
        columns=["parent_id"],
        referenced_table="parent",
        referenced_columns=["id"],
        on_delete=on_delete,
        on_update=on_update,
    )


def _child_table(*fks):
    from dsql_migrator.core.models import ColumnDef, TableDef

    return TableDef(
        name="child",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="parent_id", mysql_type="int"),
        ],
        primary_key=["id"],
        foreign_keys=list(fks),
    )


def test_has_cascade_action_only_for_actions_that_write_child_rows() -> None:
    # RESTRICT/NO ACTION only REJECT the parent change, so they never produce an
    # unlogged child write -- they must NOT be flagged. CASCADE / SET NULL /
    # SET DEFAULT all change child rows inside InnoDB, so all three must be.
    assert _fk(on_delete="CASCADE").has_cascade_action is True
    assert _fk(on_update="CASCADE").has_cascade_action is True
    assert _fk(on_delete="SET NULL").has_cascade_action is True
    assert _fk(on_delete="SET DEFAULT").has_cascade_action is True
    assert _fk(on_delete="RESTRICT").has_cascade_action is False
    assert _fk(on_delete="NO ACTION").has_cascade_action is False
    assert _fk().has_cascade_action is False  # default (no action recorded)
    # Case- and separator-insensitive (drivers report "SET NULL" or "SET_NULL").
    assert _fk(on_delete="set null").has_cascade_action is True
    assert _fk(on_delete="SET_NULL").has_cascade_action is True


def test_cascade_fk_rule_flags_the_cdc_gap_with_the_action_named() -> None:
    from dsql_migrator.core.assessor import CascadeForeignKeyRule

    inventory = SourceInventory(tables=[_child_table(_fk(on_delete="CASCADE"))])
    (finding,) = CascadeForeignKeyRule().evaluate(inventory)
    assert finding.rule_id == "FK_CASCADE_CDC_GAP"
    # MANUAL, not UNSUPPORTED: the table migrates fine; the operator has to move the
    # cascade into the application (which DSQL requires anyway).
    assert finding.classification is Classification.MANUAL
    # The risk must name the concrete action, why CDC misses it, and that it is silent.
    assert "ON DELETE CASCADE" in finding.risk
    assert "binary log" in finding.risk
    assert "orphan" in finding.risk.lower()
    assert "#32506" in finding.risk
    # The recommendation must give the fix AND the interim safety net.
    assert "EXPLICIT" in finding.recommendation
    assert "orphan" in finding.recommendation.lower()


def test_cascade_fk_rule_reports_both_actions_and_skips_safe_ones() -> None:
    from dsql_migrator.core.assessor import CascadeForeignKeyRule

    both = _fk("fk_both", on_delete="CASCADE", on_update="CASCADE")
    inventory = SourceInventory(tables=[_child_table(both)])
    (finding,) = CascadeForeignKeyRule().evaluate(inventory)
    assert "ON DELETE CASCADE" in finding.risk and "ON UPDATE CASCADE" in finding.risk

    # A RESTRICT-only FK produces NO finding (it cannot cause unlogged child writes).
    safe = SourceInventory(tables=[_child_table(_fk(on_delete="RESTRICT"))])
    assert CascadeForeignKeyRule().evaluate(safe) == []
    # And a table with no FKs at all is untouched.
    assert CascadeForeignKeyRule().evaluate(
        SourceInventory(tables=[_table_with_pk("plain")])
    ) == []


def test_cascade_fk_rule_is_separate_from_the_plain_fk_finding() -> None:
    # Both rules fire on a CASCADE FK: one for the dropped constraint, one for the
    # un-replicable action. They answer different questions and must not be merged.
    from dsql_migrator.core.assessor import CascadeForeignKeyRule, ForeignKeyRule

    inventory = SourceInventory(tables=[_child_table(_fk(on_delete="CASCADE"))])
    assert [f.rule_id for f in ForeignKeyRule().evaluate(inventory)] == ["FK_PRESERVED"]
    assert [f.rule_id for f in CascadeForeignKeyRule().evaluate(inventory)] == [
        "FK_CASCADE_CDC_GAP"
    ]


def test_check_constraint_rule_flags_a_table_manual() -> None:
    # Audit finding: a source CHECK is not re-emitted by the converter, so it must be
    # SURFACED (MANUAL) instead of a table reading AUTO/"no issues" while dropping it.
    from dsql_migrator.core.assessor import CheckConstraintRule
    from dsql_migrator.core.models import CheckConstraintDef

    clean = _table_with_pk("plain")
    assert CheckConstraintRule().evaluate(SourceInventory(tables=[clean])) == []

    checked = _table_with_pk(
        "products",
        check_constraints=[CheckConstraintDef(name="ck_price", expression="price > 0")],
    )
    findings = CheckConstraintRule().evaluate(SourceInventory(tables=[checked]))
    assert len(findings) == 1
    assert findings[0].rule_id == "CHECK_CONSTRAINT_DROPPED"
    assert findings[0].classification is Classification.MANUAL
    assert "ck_price" in findings[0].risk


def test_foreign_key_def_defaults_keep_actions_optional() -> None:
    # Older persisted inventories (and non-MySQL reflection) carry no actions; the
    # model must accept that and report no cascade rather than failing validation.
    from dsql_migrator.core.models import ForeignKeyDef

    fk = ForeignKeyDef(
        name="fk", columns=["a"], referenced_table="p", referenced_columns=["id"]
    )
    assert fk.on_delete is None and fk.on_update is None
    assert fk.has_cascade_action is False


# ---------------------------------------------------------------------------
# DSQL per-table index limit (24, PRIMARY KEY included)
# ---------------------------------------------------------------------------


def _table_with_indexes(n: int, name: str = "wide"):
    """A table with a PK and ``n`` single-column secondary indexes."""
    return TableDef(
        name=name,
        columns=[ColumnDef(name="id", mysql_type="INT", nullable=False)]
        + [ColumnDef(name=f"c{i}", mysql_type="INT") for i in range(1, n + 1)],
        primary_key=["id"],
        indexes=[IndexDef(name=f"ix_{i}", columns=[f"c{i}"]) for i in range(1, n + 1)],
    )


def test_too_many_indexes_budget_reserves_one_slot_for_the_primary_key() -> None:
    # Verified against a live DSQL cluster: the 24th CREATE INDEX on a table that
    # already had a PK failed, and pg_indexes then showed 24 rows INCLUDING the PK.
    # So the source's reflected indexes (which exclude the PK) may number at most 23.
    from dsql_migrator.core.assessor import TooManyIndexesRule

    rule = TooManyIndexesRule()
    assert rule.evaluate(SourceInventory(tables=[_table_with_indexes(22)])) == []
    assert rule.evaluate(SourceInventory(tables=[_table_with_indexes(23)])) == []  # exactly at the limit
    (finding,) = rule.evaluate(SourceInventory(tables=[_table_with_indexes(24)]))
    assert finding.rule_id == "TOO_MANY_INDEXES"


def test_too_many_indexes_explains_where_the_indexes_are_created() -> None:
    # Caught at planning time so the operator picks which indexes to keep: the error the
    # over-budget ones would hit lands where the indexes are created, normally on the empty
    # table -- Schema Conversion's apply, or a Drop & reload's recreated table before its
    # rows load (P4d); after the data only an index the Full Load did not get to before the
    # rows (P4a) -- and a re-run cannot fix it.
    from dsql_migrator.core.assessor import TooManyIndexesRule

    (finding,) = TooManyIndexesRule().evaluate(
        SourceInventory(tables=[_table_with_indexes(30)])
    )
    assert finding.classification is Classification.MANUAL  # solvable: drop indexes
    assert finding.effort is EffortLevel.MEDIUM
    # Names the real counts on both sides of the limit.
    assert "30 secondary indexes" in finding.risk
    assert "31" in finding.risk and "24" in finding.risk
    # Source-neutral: the shared rule is used for MySQL AND PostgreSQL, so it must not
    # cite a MySQL-specific limit or the MySQL-only sys.schema_unused_indexes view.
    assert "MySQL" not in finding.risk
    assert "sys.schema_unused_indexes" not in finding.recommendation
    # The error the user would otherwise hit, and WHERE the indexes are created now.
    assert "54000" in finding.risk
    assert ("wherever the indexes are created, normally on the empty table at Schema "
            "Conversion's apply or before a Drop & reload loads its rows") in finding.risk
    # Not the old order, in which every index came after Full Load had written every row,
    # nor one that ties the after-the-data case to a single kind of table (P4a also takes
    # submissions a Stop cut short and tables an earlier run left owing their indexes).
    assert "already written" not in finding.risk.lower()
    assert "partway through" not in finding.risk
    # Actionable: how many to remove, where to look, and that re-running won't help.
    assert "23 secondary indexes" in finding.recommendation
    assert "unused" in finding.recommendation.lower()
    assert "not transient" in finding.recommendation.lower()


def test_too_many_indexes_reported_through_the_full_assessment() -> None:
    # End-to-end through the default rule set (the rule must be registered).
    inventory = SourceInventory(tables=[_table_with_indexes(25, name="orders")])
    item = _item_for(_assess(inventory), "orders")
    assert "TOO_MANY_INDEXES" in item.rule_id or "indexes" in item.risk
    assert item.classification is Classification.MANUAL


def test_clean_table_index_count_is_not_flagged() -> None:
    from dsql_migrator.core.assessor import TooManyIndexesRule

    # No indexes at all, and a normal handful, are both fine.
    assert TooManyIndexesRule().evaluate(
        SourceInventory(tables=[_table_with_pk("plain")])
    ) == []
    assert TooManyIndexesRule().evaluate(
        SourceInventory(tables=[_table_with_indexes(5)])
    ) == []


# ---------------------------------------------------------------------------
# Key COLUMN-COUNT limit (distinct from the index COUNT limit above): DSQL caps a
# primary key / secondary index at 8 columns (error 54011); MySQL allows 16, so a
# 9..16-column key is a valid source schema that nothing used to flag.
# ---------------------------------------------------------------------------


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


def test_key_column_limit_boundary_is_eight() -> None:
    from dsql_migrator.core.assessor import TooManyKeyColumnsRule

    rule = TooManyKeyColumnsRule()
    # 8 is exactly at the DSQL limit -- for the PK and for a secondary index.
    assert rule.evaluate(
        SourceInventory(tables=[_table_with_key_widths(pk_columns=8)])
    ) == []
    assert rule.evaluate(
        SourceInventory(tables=[_table_with_key_widths(index_widths=(8,))])
    ) == []
    # 9 is over it (MySQL allows up to 16, so this is a real source schema).
    assert len(
        rule.evaluate(SourceInventory(tables=[_table_with_key_widths(pk_columns=9)]))
    ) == 1
    assert len(
        rule.evaluate(
            SourceInventory(tables=[_table_with_key_widths(index_widths=(9,))])
        )
    ) == 1


def test_wide_primary_key_is_unsupported_because_nothing_loads() -> None:
    # A PK over the cap is rejected when the table DDL is applied, so no data lands.
    from dsql_migrator.core.assessor import TooManyKeyColumnsRule

    (finding,) = TooManyKeyColumnsRule().evaluate(
        SourceInventory(tables=[_table_with_key_widths(pk_columns=12)])
    )
    assert finding.rule_id == "TOO_MANY_KEY_COLUMNS"
    assert finding.classification is Classification.UNSUPPORTED
    assert finding.effort is EffortLevel.SIGNIFICANT
    assert "12 columns" in finding.risk
    assert "54011" in finding.risk  # the error the user would otherwise hit
    # Quoted as Aurora DSQL words it (the quotas page, and live: a nine-column primary key
    # fails 54011 "more than 8 column keys in an index are not supported").
    assert '"more than 8 column keys in an index are not supported"' in finding.risk
    assert "are not allowed" not in finding.risk
    # Source-neutral (shared MySQL/PostgreSQL rule): no MySQL-specific comparison.
    assert "MySQL" not in finding.risk
    assert "not transient" in finding.recommendation.lower()


def test_wide_secondary_index_is_manual_and_names_where_it_would_fail() -> None:
    # Data still loads; only the index is missing -- the converter leaves it out because
    # its CREATE INDEX ASYNC would fail where the indexes are created, normally on the
    # empty table at Schema Conversion's apply (not after Full Load: the indexes come
    # before the rows).
    from dsql_migrator.core.assessor import TooManyKeyColumnsRule

    (finding,) = TooManyKeyColumnsRule().evaluate(
        SourceInventory(tables=[_table_with_key_widths(index_widths=(10, 3, 16))])
    )
    assert finding.classification is Classification.MANUAL
    assert finding.effort is EffortLevel.MEDIUM
    # Names each offending index with its width; the 3-column one is not flagged.
    assert "ix_1 (10 columns)" in finding.risk
    assert "ix_3 (16 columns)" in finding.risk
    assert "ix_2" not in finding.risk
    # Schema Conversion leaves a wide index out, and the finding says what the conversion
    # does rather than a failure that no longer happens -- and where it would fail.
    assert "left out of the converted DDL" in finding.risk
    assert "normally on the empty table at Schema Conversion's apply" in finding.risk
    assert "after Full Load" not in finding.risk


def test_wide_pk_and_wide_index_report_the_worst_case_once() -> None:
    from dsql_migrator.core.assessor import TooManyKeyColumnsRule

    findings = TooManyKeyColumnsRule().evaluate(
        SourceInventory(tables=[_table_with_key_widths(pk_columns=9, index_widths=(11,))])
    )
    # One finding per table, classified by the worst case (the PK).
    assert len(findings) == 1
    assert findings[0].classification is Classification.UNSUPPORTED
    assert "primary key" in findings[0].risk
    assert "ix_1 (11 columns)" in findings[0].risk


def test_wide_key_reported_through_the_full_assessment() -> None:
    # End-to-end through the default rule set (the rule must be registered).
    inventory = SourceInventory(
        tables=[_table_with_key_widths(pk_columns=9, name="orders")]
    )
    item = _item_for(_assess(inventory), "orders")
    assert item.classification is Classification.UNSUPPORTED
    assert "TOO_MANY_KEY_COLUMNS" in item.rule_id or "54011" in item.risk


# ---------------------------------------------------------------------------
# Per-concern reporting. An object matching several rules used to collapse into
# ONE semicolon-joined risk string and ONE joined recommendation string, so the
# Nth risk sat in one paragraph and its fix in another, unpaired.
# ---------------------------------------------------------------------------


def _multi_rule_table() -> TableDef:
    """A table that trips five independent rules at once -- the reported case."""
    return TableDef(
        name="orders",
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            ColumnDef(name="user_id", mysql_type="int", nullable=False),
            ColumnDef(
                name="status",
                mysql_type="enum('pending','shipped')",
                collation="utf8mb4_general_ci",
            ),
            ColumnDef(
                name="updated_at",
                mysql_type="datetime",
                auto_update_timestamp=True,
            ),
        ],
        primary_key=["id"],
        auto_increment_column="id",
        foreign_keys=[
            ForeignKeyDef(
                name="fk_orders_users",
                columns=["user_id"],
                referenced_table="users",
                referenced_columns=["id"],
            )
        ],
    )


def test_each_matched_rule_becomes_its_own_concern() -> None:
    """Five rules -> five concerns, each risk paired with its own recommendation."""
    report = CompatibilityAssessor().assess(
        SourceInventory(tables=[_multi_rule_table()])
    )
    item = next(i for i in report.items if i.object_name == "orders")

    rule_ids = [c.rule_id for c in item.concerns]
    assert len(item.concerns) >= 5, rule_ids
    for expected in (
        "FK_PRESERVED",
        "AUTO_INCREMENT",
        "CI_COLLATION",
        "ENUM_SET_TYPE",
        "ON_UPDATE_TIMESTAMP",
    ):
        assert expected in rule_ids, (expected, rule_ids)

    # Every concern carries BOTH halves, so no fix is orphaned from its risk.
    for concern in item.concerns:
        assert concern.risk, concern.rule_id
        assert concern.recommendation, concern.rule_id
        # ...and no concern is itself a joined multi-finding string.
        assert "; " not in concern.risk or concern.risk.count("; ") < 2


def test_concerns_are_ordered_most_severe_first() -> None:
    # The governing (most severe) classification must lead, so the worst problem is read
    # first rather than buried at position four.
    from dsql_migrator.core.models import Classification

    severity = {
        Classification.UNSUPPORTED: 2,
        Classification.MANUAL: 1,
        Classification.AUTO: 0,
    }
    report = CompatibilityAssessor().assess(
        SourceInventory(tables=[_multi_rule_table()])
    )
    item = next(i for i in report.items if i.object_name == "orders")
    ranks = [severity[c.classification] for c in item.concerns]
    assert ranks == sorted(ranks, reverse=True), ranks
    # The item's own class is the governing one.
    assert item.classification is item.concerns[0].classification


def test_joined_strings_still_carry_every_finding() -> None:
    """The flat strings stay for back-compat and CSV-style exports.

    Concerns are the presentation surface, but nothing may DROP a finding from the
    joined text -- a downstream consumer reading only `risk` must still see all of it.
    """
    report = CompatibilityAssessor().assess(
        SourceInventory(tables=[_multi_rule_table()])
    )
    item = next(i for i in report.items if i.object_name == "orders")
    for concern in item.concerns:
        assert concern.risk in item.risk
        assert concern.recommendation in item.recommendation


def test_auto_object_has_no_concerns_and_keeps_its_reassurance() -> None:
    # Nothing matched, so there is nothing to enumerate -- and the "no issues" line must
    # not disappear with the change.
    report = CompatibilityAssessor().assess(
        SourceInventory(
            tables=[
                TableDef(
                    name="users",
                    columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                    primary_key=["id"],
                )
            ]
        )
    )
    item = next(i for i in report.items if i.object_name == "users")
    assert item.concerns == []
    assert "No DSQL compatibility issues detected." in render_text_report(report)


def test_text_report_numbers_each_concern_with_its_fix() -> None:
    """The text export must enumerate, not concatenate."""
    report = CompatibilityAssessor().assess(
        SourceInventory(tables=[_multi_rule_table()])
    )
    text = render_text_report(report)
    # Each concern is numbered with its own Risk/Fix (real gaps) or Note (advice).
    assert "    1. [" in text
    # The preserved-FK finding is advisory: labeled RECOMMENDED and captioned Note.
    assert "[RECOMMENDED] FK_PRESERVED" in text
    assert "Note: Foreign key constraints" in text
    # The old single run-on Risk line is gone for a multi-rule object.
    assert "Aurora DSQL.; AUTO_INCREMENT column" not in text


def test_html_report_gives_each_concern_its_own_row() -> None:
    """One row per finding, so each risk sits physically beside its own fix.

    Listing the risks in one cell and the fixes in another still asked the reader to
    count list positions across two columns to pair them. A row per finding also lets
    each carry its own rule id, classification and effort -- the object-level row could
    only show the governing (worst) one.
    """
    from dsql_migrator.core.assessor import render_html_report

    report = CompatibilityAssessor().assess(
        SourceInventory(tables=[_multi_rule_table()])
    )
    item = next(i for i in report.items if i.object_name == "orders")
    markup = render_html_report(report)

    # The object cell spans its findings instead of being repeated.
    assert f'rowspan="{len(item.concerns)}"' in markup
    # Continuation rows are marked so the filter counter still counts OBJECTS.
    assert markup.count('data-concern="1"') == len(item.concerns) - 1
    # Every risk and its own fix are present as plain cells (no <ul> pairing game).
    # Compared against the ESCAPED text: the cells go through html.escape, so a risk
    # naming a column as 'id' arrives as &#x27;id&#x27; -- asserting on the raw string
    # would fail for a reason that has nothing to do with the layout.
    import html as _html

    for concern in item.concerns:
        assert f"<td>{_html.escape(concern.risk)}</td>" in markup, concern.rule_id
        assert (
            f"<td>{_html.escape(concern.recommendation)}</td>" in markup
        ), concern.rule_id
        assert f"<td>{concern.rule_id}</td>" in markup
    # Per-concern effort, not just the item's governing one.
    assert "<td>SIMPLE</td>" in markup and "<td>MEDIUM</td>" in markup


def test_html_filter_counts_objects_not_findings() -> None:
    # With a row per finding, a naive counter would report "9 of 9 shown" for one object
    # with five findings. The script must exclude the continuation rows.
    from dsql_migrator.core.assessor import render_html_report

    markup = render_html_report(
        CompatibilityAssessor().assess(SourceInventory(tables=[_multi_rule_table()]))
    )
    assert "tr[data-kind]:not([data-concern])" in markup
    assert "if(ok&&!r.dataset.concern)shown++" in markup


def test_classification_stats_by_kind_orders_by_total_count_desc() -> None:
    """The chart is a size ranking, so bars must step down in length.

    Ordering by trouble-share instead floated a single unsupported TRIGGER above a
    hundred tables -- a short bar sitting on top of long ones reads as a broken chart.
    Each bar already carries its own red segment and "% need attention" caption, so the
    severity signal does not depend on the row order.
    """
    from dsql_migrator.core.assessor import classification_stats_by_kind
    from dsql_migrator.core.models import AssessmentItem

    items = [
        AssessmentItem(
            object_name=f"t{i}",
            rule_id="COMPATIBLE",
            classification=Classification.AUTO,
            kind="TABLE",
        )
        for i in range(5)
    ] + [
        AssessmentItem(
            object_name="v1",
            rule_id="VIEW_REVIEW",
            classification=Classification.MANUAL,
            kind="VIEW",
        ),
        AssessmentItem(
            object_name="v2",
            rule_id="VIEW_REVIEW",
            classification=Classification.MANUAL,
            kind="VIEW",
        ),
        # 100% UNSUPPORTED but only one object: it must NOT outrank the five tables.
        AssessmentItem(
            object_name="trg",
            rule_id="TRIGGER_UNSUPPORTED",
            classification=Classification.UNSUPPORTED,
            kind="TRIGGER",
        ),
    ]
    stats = classification_stats_by_kind(AssessmentReport.from_items(items))
    assert [kind for kind, _by_class, _total in stats] == ["TABLE", "VIEW", "TRIGGER"]
    assert [total for _kind, _by_class, total in stats] == [5, 2, 1]
    # Totals are non-increasing, which is the property that keeps the chart readable.
    totals = [total for _kind, _by_class, total in stats]
    assert totals == sorted(totals, reverse=True)


def test_classification_stats_by_kind_breaks_count_ties_by_name() -> None:
    # A stable order matters: the same report must not shuffle its bars between renders.
    from dsql_migrator.core.assessor import classification_stats_by_kind
    from dsql_migrator.core.models import AssessmentItem

    items = [
        AssessmentItem(
            object_name="z",
            rule_id="ROUTINE_UNSUPPORTED",
            classification=Classification.UNSUPPORTED,
            kind="PROCEDURE",
        ),
        AssessmentItem(
            object_name="a",
            rule_id="COMPATIBLE",
            classification=Classification.AUTO,
            kind="FUNCTION",
        ),
    ]
    stats = classification_stats_by_kind(AssessmentReport.from_items(items))
    assert [kind for kind, _by_class, _total in stats] == ["FUNCTION", "PROCEDURE"]


def test_html_chart_lists_kinds_largest_first() -> None:
    # The export follows the UI, so its bar rows must come out in the same order.
    import re

    from dsql_migrator.core.assessor import render_html_report
    from dsql_migrator.core.models import AssessmentItem

    items = [
        AssessmentItem(
            object_name=f"t{i}",
            rule_id="COMPATIBLE",
            classification=Classification.AUTO,
            kind="TABLE",
        )
        for i in range(4)
    ] + [
        AssessmentItem(
            object_name="trg",
            rule_id="TRIGGER_UNSUPPORTED",
            classification=Classification.UNSUPPORTED,
            kind="TRIGGER",
        ),
    ]
    markup = render_html_report(AssessmentReport.from_items(items))
    labels = re.findall(r'<div class="bar-label">([^<]+)</div>', markup)
    # Friendly labels, the same words the Evaluation list headings use -- not the raw enum.
    assert labels == ["Tables", "Triggers"]

def test_advisory_finding_does_not_inflate_the_effort_estimate() -> None:
    """Effort answers "how much work must I do", so optional advice must not raise it.

    A table needing only a SIMPLE workaround (here ON UPDATE CURRENT_TIMESTAMP, under two
    hours) was reported as MEDIUM (two to six) purely because it ALSO carried the
    AUTO_INCREMENT throughput recommendation -- and since MySQL tables overwhelmingly have
    an AUTO_INCREMENT key, that inflated the estimate for the most common table shape.
    """
    from dsql_migrator.core.models import ConversionNoteKind

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="orders",
                columns=[
                    ColumnDef(name="id", mysql_type="int", nullable=False),
                    ColumnDef(
                        name="updated_at",
                        mysql_type="datetime",
                        auto_update_timestamp=True,
                    ),
                ],
                primary_key=["id"],
                auto_increment_column="id",
            )
        ]
    )
    item = _item_for(_assess(inventory), "orders")
    by_rule = {c.rule_id: c for c in item.concerns}
    # The advisory finding is present and still carries its OWN effort, so the cost of
    # taking the advice remains visible on the finding itself.
    advisory = by_rule["AUTO_INCREMENT"]
    assert advisory.note_kind is ConversionNoteKind.RECOMMENDATION
    assert advisory.is_advisory
    assert advisory.effort is EffortLevel.MEDIUM
    # The real gap is SIMPLE, and that -- not the advice's MEDIUM -- governs the object.
    assert by_rule["ON_UPDATE_TIMESTAMP"].note_kind is ConversionNoteKind.LOSS
    assert not by_rule["ON_UPDATE_TIMESTAMP"].is_advisory
    assert item.effort is EffortLevel.SIMPLE


def test_an_object_whose_only_finding_is_advice_carries_no_effort() -> None:
    # Nothing is required of the operator, so the object must not borrow the advice's
    # estimate and appear in the effort summary as work to schedule.
    inventory = SourceInventory(
        tables=[_table_with_pk("users", auto_increment_column="id")]
    )
    report = _assess(inventory)
    item = _item_for(report, "users")
    assert [c.rule_id for c in item.concerns] == ["AUTO_INCREMENT"]
    assert all(c.is_advisory for c in item.concerns)
    assert item.effort is None
    assert report.effort_summary[EffortLevel.MEDIUM] == 0


def test_findings_default_to_loss_so_every_other_rule_is_unchanged() -> None:
    # LOSS is what every rule historically meant; only the two "converts cleanly, here's
    # advice" rules opt out -- AUTO_INCREMENT (throughput) and FK_PRESERVED (Aurora DSQL
    # enforces FKs now). A rule that silently became advisory would quietly drop out of
    # the effort estimate.
    inventory = SourceInventory(tables=[_multi_rule_table()])
    item = _item_for(_assess(inventory), "orders")
    advisory = {c.rule_id for c in item.concerns if c.is_advisory}
    assert advisory == {"AUTO_INCREMENT", "FK_PRESERVED"}, advisory


def test_text_export_labels_an_advisory_finding_as_recommended() -> None:
    # The export must not call an optional throughput change a MANUAL risk; a reader
    # planning the migration needs to see which findings are required work.
    inventory = SourceInventory(tables=[_multi_rule_table()])
    text = render_text_report(_assess(inventory))
    assert "[RECOMMENDED] AUTO_INCREMENT" in text
    assert "effort if you take it: MEDIUM" in text
    # It is captioned Note, not Risk; the preserved-FK finding is likewise advisory.
    assert "Note: The key from AUTO_INCREMENT" in text
    assert "Note: Foreign key" in text
    # A genuine gap keeps its Risk caption.
    assert "Risk: Columns" in text


def test_html_export_marks_an_advisory_finding_outside_the_severity_ramp() -> None:
    from dsql_migrator.core.assessor import _HTML_ADVISORY_COLOR, render_html_report

    markup = render_html_report(
        CompatibilityAssessor().assess(SourceInventory(tables=[_multi_rule_table()]))
    )
    # The advisory row reads RECOMMENDED on the info-blue background rather than MANUAL
    # on amber, so the exported table draws the same distinction as the screen.
    assert f'<td style="background:{_HTML_ADVISORY_COLOR}">RECOMMENDED</td>' in markup
    assert "<td>MEDIUM (if taken)</td>" in markup


def test_advisory_findings_sort_after_every_real_gap() -> None:
    """Priority order: what must be acted on now first, "you could also tune this" last.

    Sorting by severity alone interleaved them -- the advisory AUTO_INCREMENT finding is
    MANUAL, so it landed above a genuine MANUAL gap purely by rule declaration order, and
    the reader met an optional throughput note before the foreign key they actually have
    to deal with.
    """
    inventory = SourceInventory(tables=[_multi_rule_table()])
    item = _item_for(_assess(inventory), "orders")
    flags = [c.is_advisory for c in item.concerns]
    assert any(flags) and not all(flags), "fixture must mix gaps and advice"
    # Every gap precedes every piece of advice: no True may appear before a False.
    assert flags == sorted(flags), [c.rule_id for c in item.concerns]
    # Gaps remain ranked by severity among themselves.
    gap_ranks = [
        _CONCERN_SEVERITY[c.classification] for c in item.concerns if not c.is_advisory
    ]
    assert gap_ranks == sorted(gap_ranks, reverse=True), gap_ranks


def test_unsupported_gap_outranks_a_manual_gap_which_outranks_advice() -> None:
    # All three tiers in one object, to pin the full ordering rather than just the split.
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="wide",
                columns=[
                    ColumnDef(name="id", mysql_type="int", nullable=False),
                    # Past DSQL's numeric ceiling -> UNSUPPORTED.
                    # MySQL's widest DECIMAL now fits DSQL, so it is no longer the
                    # UNSUPPORTED gap this test needs -- go beyond the real maximum.
                    ColumnDef(name="amt", mysql_type="decimal(1001,30)"),
                    ColumnDef(
                        name="sku",
                        mysql_type="varchar(40)",
                        collation="utf8mb4_general_ci",
                    ),
                ],
                primary_key=["id"],
                auto_increment_column="id",
            )
        ]
    )
    item = _item_for(_assess(inventory), "wide")
    assert [(c.rule_id, c.classification.value, c.is_advisory) for c in item.concerns] == [
        ("NUMERIC_PRECISION", "UNSUPPORTED", False),
        ("CI_COLLATION", "MANUAL", False),
        ("AUTO_INCREMENT", "MANUAL", True),
    ]


def test_governing_rule_is_a_real_gap_when_the_object_has_one() -> None:
    # The row header must not advertise an optional recommendation as the headline: an
    # operator scanning the list would read "AUTO_INCREMENT" and miss the foreign key.
    inventory = SourceInventory(tables=[_multi_rule_table()])
    item = _item_for(_assess(inventory), "orders")
    assert item.rule_id != "AUTO_INCREMENT"
    assert not item.concerns[0].is_advisory


def test_an_advice_only_object_still_reports_that_advice_as_its_rule() -> None:
    # With nothing else to show, the recommendation IS the finding -- it must not vanish.
    inventory = SourceInventory(
        tables=[_table_with_pk("users", auto_increment_column="id")]
    )
    item = _item_for(_assess(inventory), "users")
    assert item.rule_id == "AUTO_INCREMENT"
    assert [c.is_advisory for c in item.concerns] == [True]


def test_inventory_level_items_carry_their_finding_as_a_concern() -> None:
    """Cluster-level checks build their item directly, so they must populate concerns too.

    Leaving it empty made the UI fall back to its pre-concerns rendering: the cluster row
    showed bare "Risk"/"Recommendation" paragraphs while every table beside it used the
    labeled card treatment, so one row in the list looked like a different application.
    """
    from dsql_migrator.core.assessor import (
        check_multiple_source_databases,
        check_table_count,
    )

    spanning = SourceInventory(
        tables=[
            TableDef(
                name="a.t",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            ),
            TableDef(
                name="b.t",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            ),
        ]
    )
    items = check_multiple_source_databases(spanning)
    assert items, "fixture must span two databases"
    for item in items:
        assert len(item.concerns) == 1, item
        concern = item.concerns[0]
        # The concern mirrors the item, so both renderings agree.
        assert concern.rule_id == item.rule_id
        assert concern.classification is item.classification
        assert concern.risk == item.risk
        assert concern.recommendation == item.recommendation
        assert concern.effort is item.effort
        # The multi-database note is advice (the conversion does the work)...
        assert concern.is_advisory

    # The sibling check behaves the same way; both go through one helper.
    many = SourceInventory(
        tables=[
            TableDef(
                name=f"t{i}",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )
            for i in range(1001)
        ]
    )
    over = check_table_count(many)
    assert over and len(over[0].concerns) == 1, over
    # ...while a database-level limit is a real gap, never advisory.
    assert not over[0].concerns[0].is_advisory


def test_every_assessed_item_has_at_least_one_concern_unless_clean() -> None:
    # A whole-report invariant: only an AUTO object may have none. Anything else with an
    # empty list would silently render in the legacy style.
    inventory = SourceInventory(
        tables=[_multi_rule_table()]
        + [
            TableDef(
                name="other.t",
                columns=[ColumnDef(name="id", mysql_type="int", nullable=False)],
                primary_key=["id"],
            )
        ],
        triggers=[ObjectRef(name="trg", object_type=ObjectType.TRIGGER)],
    )
    report = _assess(inventory)
    for item in report.items:
        if item.classification is Classification.AUTO:
            continue
        assert item.concerns, f"{item.object_name} ({item.kind}) has no concerns"


def test_the_index_limit_finding_states_the_outcome_that_actually_happens() -> None:
    """It predicted error 54000 — which this tool's own pipeline makes impossible.

    Since v0.1.433 Schema Conversion truncates the index list at DSQL's budget and names
    what it dropped, so the load SUCCEEDS with specific indexes silently absent. The
    Evaluation wording was left predicting a post-load failure and a re-run decision, i.e.
    the two steps stated opposite outcomes and the quieter one is the real one.
    """
    from dsql_migrator.core.assessor import CompatibilityAssessor
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import IndexDef, SourceInventory, SourceType, TableDef

    table = TableDef(
        name="shop.wide",
        columns=[ColumnDef(name="id", mysql_type="bigint")]
        + [ColumnDef(name=f"c{i}", mysql_type="int") for i in range(30)],
        primary_key=["id"],
        indexes=[IndexDef(name=f"idx_{i}", columns=[f"c{i}"]) for i in range(30)],
    )
    inventory = SourceInventory(tables=[table])
    item = next(
        i
        for i in CompatibilityAssessor(source_type=SourceType.MYSQL)
        .assess(inventory)
        .items
        if "TOO_MANY_INDEXES" in i.rule_id
    )
    # The converter is the ground truth for what lands on the target.
    conv = SchemaConverter(source_type=SourceType.MYSQL).convert_table(table)
    assert len(conv.index_ddls) == 23, len(conv.index_ddls)

    assert "OMITS" in item.risk, item.risk
    assert "SUCCEEDS" in item.risk, item.risk
    # It must not read as "the load will fail".
    assert "The excess index fails with error 54000" not in item.risk, item.risk
    # The real consequence is a silently under-indexed target.
    assert "fall back to scans" in item.risk, item.risk


def test_enum_and_set_are_not_described_as_the_same_loss() -> None:
    """The finding claimed a loss the converter does not have — and the manual says so.

    For an ENUM the converter emits ``TEXT CHECK (col IN (...))``, which the user manual
    documents in all three languages while naming ORDERING as the loss. The old text told
    the operator to re-enforce the allowed values in the application at effort=SIMPLE, i.e.
    it budgeted work Schema Conversion had already done, and never mentioned ordering;
    meanwhile SET, which genuinely loses its domain, was described as the same problem.
    """
    from dsql_migrator.core.assessor import EnumSetRule
    from dsql_migrator.core.converter import SchemaConverter
    from dsql_migrator.core.models import SourceInventory, SourceType, TableDef

    table = TableDef(
        name="shop.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="status", mysql_type="enum('new','paid','shipped')"),
            ColumnDef(name="flags", mysql_type="set('a','b')"),
        ],
        primary_key=["id"],
    )
    f = EnumSetRule().evaluate(SourceInventory(tables=[table]))[0]

    # Ground truth: the CHECK really is emitted for the ENUM and not for the SET.
    conv = SchemaConverter(source_type=SourceType.MYSQL).convert_table(table)
    assert 'CHECK ("status" IN' in conv.target_ddl, conv.target_ddl
    assert 'CHECK ("flags" IN' not in conv.target_ddl, conv.target_ddl

    # ENUM: values kept, ordering lost.
    assert "ALLOWED VALUES are kept" in f.risk, f.risk
    assert "ORDERING" in f.risk, f.risk
    assert "status" in f.risk.split("SET column(s)")[0], "ENUM grouped separately"
    # SET: the real problem, stated as its own.
    assert "flags" in f.risk.split("SET column(s)")[1], f.risk
    assert "NO CHECK" in f.risk, f.risk
    assert "multi-value semantics are lost" in f.risk, f.risk
    # The remedy must not ask for application-side value checks the tool already made.
    assert "no application-side value check is needed" in f.recommendation, f.recommendation
    # And the hedge about a feature DSQL supports is gone.
    assert "if supported" not in f.recommendation, f.recommendation


def test_an_enum_only_table_is_not_told_its_values_were_lost() -> None:
    # The common case, where the whole old sentence was wrong with nothing to qualify it.
    from dsql_migrator.core.assessor import EnumSetRule
    from dsql_migrator.core.models import SourceInventory, TableDef

    table = TableDef(
        name="shop.orders",
        columns=[
            ColumnDef(name="id", mysql_type="bigint"),
            ColumnDef(name="status", mysql_type="enum('new','paid')"),
        ],
        primary_key=["id"],
    )
    f = EnumSetRule().evaluate(SourceInventory(tables=[table]))[0]
    assert "ALLOWED VALUES are kept" in f.risk, f.risk
    assert "SET column(s)" not in f.risk, f.risk
    assert "NO CHECK" not in f.risk, f.risk


def test_the_check_finding_shows_the_expression_it_asks_you_to_judge() -> None:
    """MySQL auto-names an unnamed CHECK, so names alone cannot be judged.

    The recommendation asks the operator to decide "if its expression is Aurora
    DSQL-compatible" — impossible from ``orders_chk_1`` / ``orders_chk_2``, while the
    expression is populated and Schema Conversion already prints it.
    """
    from dsql_migrator.core.assessor import CheckConstraintRule
    from dsql_migrator.core.models import (
        CheckConstraintDef,
        SourceInventory,
        TableDef,
    )

    table = TableDef(
        name="shop.orders",
        columns=[ColumnDef(name="id", mysql_type="bigint")],
        primary_key=["id"],
        check_constraints=[
            CheckConstraintDef(name="orders_chk_1", expression="(amount > 0)"),
            CheckConstraintDef(name="orders_chk_2", expression="json_valid(payload)"),
        ],
    )
    f = CheckConstraintRule().evaluate(SourceInventory(tables=[table]))[0]
    assert "orders_chk_1: CHECK ((amount > 0))" in f.risk, f.risk
    assert "orders_chk_2: CHECK (json_valid(payload))" in f.risk, f.risk
    # The advice now tells them HOW to judge, with a portable and a non-portable example.
    assert "json_valid()" in f.recommendation, f.recommendation


def test_a_check_with_no_recorded_expression_still_renders_its_name() -> None:
    # Older persisted inventories and the best-effort reflection path can carry no
    # expression; that must degrade to the name, not to an empty "CHECK ()".
    from dsql_migrator.core.assessor import CheckConstraintRule
    from dsql_migrator.core.models import (
        CheckConstraintDef,
        SourceInventory,
        TableDef,
    )

    table = TableDef(
        name="shop.orders",
        columns=[ColumnDef(name="id", mysql_type="bigint")],
        primary_key=["id"],
        check_constraints=[CheckConstraintDef(name="orders_chk_1", expression="")],
    )
    f = CheckConstraintRule().evaluate(SourceInventory(tables=[table]))[0]
    assert "orders_chk_1" in f.risk
    assert "CHECK ()" not in f.risk, f.risk


def test_many_checks_are_bounded_but_the_remainder_is_counted() -> None:
    from dsql_migrator.core.assessor import _MAX_CHECKS_SHOWN, CheckConstraintRule
    from dsql_migrator.core.models import (
        CheckConstraintDef,
        SourceInventory,
        TableDef,
    )

    table = TableDef(
        name="shop.wide",
        columns=[ColumnDef(name="id", mysql_type="bigint")],
        primary_key=["id"],
        check_constraints=[
            CheckConstraintDef(name=f"chk_{i}", expression=f"(c{i} > 0)")
            for i in range(20)
        ],
    )
    f = CheckConstraintRule().evaluate(SourceInventory(tables=[table]))[0]
    assert f.risk.count("CHECK (") == _MAX_CHECKS_SHOWN, f.risk
    assert f"and {20 - _MAX_CHECKS_SHOWN} more" in f.risk, f.risk
    assert "chk_19" in f.risk, "the summarised remainder is still named"


def test_the_view_finding_names_the_real_constructs_not_internal_tokens() -> None:
    """It printed enum tokens and pointed at a report this tool never produces.

    PESSIMISTIC_LOCK / UNSUPPORTED_FUNCTION appear nowhere in the operator's view text, so
    they cannot even be searched for — and the linter's only caller is this rule, so the
    "application anti-pattern report" holding "the exact locations" does not exist.
    """
    from dsql_migrator.core.assessor import ViewCompatibilityRule
    from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="bigint")],
                primary_key=["id"],
            )
        ],
        views=[
            ViewDef(
                name="shop.v_orders",
                definition="SELECT id, SLEEP(1) AS s FROM orders FOR UPDATE",
            )
        ],
    )
    f = ViewCompatibilityRule().evaluate(inventory)[0]
    # The operator's OWN text, with a location.
    assert "FOR UPDATE (line 1)" in f.risk, f.risk
    # A function is judged by the conversion (VIEW_NOT_CONVERTED), not this name list.
    assert "SLEEP" not in f.risk, f.risk
    # Internal enum tokens are gone.
    assert "PESSIMISTIC_LOCK" not in f.risk, f.risk
    assert "UNSUPPORTED_FUNCTION" not in f.risk, f.risk
    # The dead pointer is gone, replaced by the linter's own per-match advice.
    assert "anti-pattern report" not in f.recommendation, f.recommendation
    assert "optimistic concurrency" in f.recommendation.lower(), f.recommendation
    # Aurora DSQL runs FOR UPDATE: the advice is to keep the clause, never to remove it.
    assert "Rewrite the view to avoid them" not in f.recommendation, f.recommendation
    assert "Remove the lock" not in f.recommendation, f.recommendation
    assert "Keep the clause" in f.recommendation, f.recommendation
    from dsql_migrator.core.assessor import MySqlViewConversionRule

    (call,) = MySqlViewConversionRule().evaluate(inventory)
    assert "SLEEP()" in call.risk, call.risk
    # A call the conversion does not translate still needs the DDL edited.
    assert "Rewrite the view's target DDL" in call.recommendation, call.recommendation


def test_a_view_lock_the_conversion_rewrote_is_not_sent_back_to_be_rewritten() -> None:
    """Schema Conversion writes a view's LOCK IN SHARE MODE as FOR UPDATE, which Aurora DSQL
    runs, and says so; Evaluation paired that note with "Rewrite the view's target DDL ...,
    or re-create the view by hand", contradicting VIEW_UNSUPPORTED_SQL on the same view."""
    from dsql_migrator.core.assessor import MySqlViewConversionRule, ViewCompatibilityRule
    from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="bigint")],
                primary_key=["id"],
            )
        ],
        views=[
            ViewDef(
                name="shop.v_orders",
                definition=(
                    "select `orders`.`id` AS `id` from `orders` where `orders`.`id` = 1 "
                    "lock in share mode"
                ),
            )
        ],
    )
    findings = [
        *ViewCompatibilityRule().evaluate(inventory),
        *MySqlViewConversionRule().evaluate(inventory),
    ]
    assert {f.rule_id for f in findings} == {"VIEW_UNSUPPORTED_SQL", "VIEW_NOT_CONVERTED"}
    for f in findings:
        assert "Rewrite the view's target DDL" not in f.recommendation, f.recommendation
        assert "re-create the view by hand" not in f.recommendation, f.recommendation
    (note,) = [f for f in findings if f.rule_id == "VIEW_NOT_CONVERTED"]
    assert "written FOR UPDATE" in note.risk, note.risk
    assert "applies as converted" in note.recommendation, note.recommendation
    assert "40001" in note.recommendation and "FOR KEY SHARE" in note.recommendation


@pytest.mark.parametrize(
    "definition",
    [
        "select count(0) AS `n` from `shop`.`orders` for update",
        "select `o`.`id` AS `id` from (`shop`.`orders` `o` left join `shop`.`items` `i` "
        "on((`i`.`order_id` = `o`.`id`))) lock in share mode",
    ],
)
def test_a_view_lock_aurora_dsql_refuses_is_sent_back_to_be_rewritten(definition: str) -> None:
    """v0.1.593 final review. FAILS WITHOUT THE FIX: Evaluation said such a view applies as
    converted (or gave it no conversion finding at all), and Aurora DSQL refuses its CREATE
    VIEW, or every SELECT from it."""
    from dsql_migrator.core.assessor import MySqlViewConversionRule, ViewCompatibilityRule
    from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef

    inventory = SourceInventory(
        tables=[
            TableDef(name="shop.orders", columns=[ColumnDef(name="id", mysql_type="bigint")],
                     primary_key=["id"]),
            TableDef(name="shop.items",
                     columns=[ColumnDef(name="id", mysql_type="bigint"),
                              ColumnDef(name="order_id", mysql_type="bigint")],
                     primary_key=["id"]),
        ],
        views=[ViewDef(name="shop.v", definition=definition)],
    )
    (note,) = MySqlViewConversionRule().evaluate(inventory)
    assert note.rule_id == "VIEW_NOT_CONVERTED"
    assert note.classification is Classification.MANUAL
    assert "fails on Aurora DSQL as converted" in note.risk, note.risk
    assert "Rewrite the view's target DDL" in note.recommendation, note.recommendation
    assert "applies as converted" not in note.recommendation, note.recommendation
    # The linter's "keep the clause" advice on the same view defers to that note.
    (lock,) = ViewCompatibilityRule().evaluate(inventory)
    assert lock.recommendation.endswith(
        "Where Schema Conversion notes that this view's row lock fails on Aurora DSQL as "
        "converted (with an aggregate, GROUP BY, DISTINCT, a window function or a UNION, in a "
        "subquery in FROM with one of them, or on the nullable side of an outer join), change "
        "the view's target DDL as that note says instead."
    ), lock.recommendation


@pytest.mark.parametrize(
    "definition, graded",
    [
        # One table: the check option is kept (WITH (check_option=cascaded)), no finding.
        (
            "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW "
            "`shop`.`v` AS select `shop`.`orders`.`id` AS `id` from `shop`.`orders` "
            "where (`shop`.`orders`.`id` > 0) WITH CASCADED CHECK OPTION",
            False,
        ),
        # A join: left out, with the note and advice that the application changes.
        (
            "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW "
            "`shop`.`v` AS select `o`.`id` AS `id` from (`shop`.`orders` `o` join "
            "`shop`.`orders` `p` on((`p`.`id` = `o`.`id`))) WITH LOCAL CHECK OPTION",
            True,
        ),
    ],
)
def test_a_view_check_option_is_graded_by_what_the_conversion_does(
    definition: str, graded: bool
) -> None:
    """v0.1.593 A2: a SHOW CREATE VIEW text ending WITH ... CHECK OPTION was read as a raw
    command, emitted inside a CREATE VIEW and graded AUTO. Where the view keeps no check
    option, the view itself applies as converted: the advice is for the application, not
    to rewrite the DDL."""
    from dsql_migrator.core.assessor import MySqlViewConversionRule
    from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef

    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="bigint")],
                primary_key=["id"],
            )
        ],
        views=[ViewDef(name="shop.v", definition=definition)],
    )
    findings = MySqlViewConversionRule().evaluate(inventory)
    if not graded:
        assert findings == []
        return
    (note,) = findings
    assert note.classification is Classification.MANUAL
    assert "(WITH LOCAL CHECK OPTION)" in note.risk and "read-only" in note.risk, note.risk
    assert "applies as converted" in note.recommendation, note.recommendation
    assert "Rewrite the view's target DDL" not in note.recommendation, note.recommendation


def test_a_check_option_over_a_join_view_is_graded_as_schema_conversion_leaves_it() -> None:
    """Step 3 review: a check option over a view Aurora DSQL cannot write through (a join)
    was kept and Evaluation said nothing, although every write through the view fails on
    Aurora DSQL. Evaluation reads the views it cannot write through, as Schema Conversion
    does, and gives the note with the advice for the application."""
    from dsql_migrator.core.assessor import MySqlViewConversionRule
    from dsql_migrator.core.models import SourceInventory, TableDef, ViewDef

    header = "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW "
    inventory = SourceInventory(
        tables=[
            TableDef(
                name="shop.orders",
                columns=[ColumnDef(name="id", mysql_type="bigint")],
                primary_key=["id"],
            )
        ],
        views=[
            ViewDef(
                name="shop.vj",
                definition=header + "`vj` AS select `o`.`id` AS `id` from (`orders` `o` "
                "join `orders` `p` on((`p`.`id` = `o`.`id`)))",
            ),
            ViewDef(
                name="shop.v",
                definition=header + "`v` AS select `vj`.`id` AS `id` from `vj` "
                "where (`vj`.`id` > 0) WITH CASCADED CHECK OPTION",
            ),
        ],
    )
    (note,) = MySqlViewConversionRule().evaluate(inventory)
    assert note.object.name == "shop.v"
    assert note.classification is Classification.MANUAL
    assert "(WITH CASCADED CHECK OPTION)" in note.risk and "read-only" in note.risk, note.risk
    assert "view over another view" in note.risk, note.risk
    assert "applies as converted" in note.recommendation, note.recommendation


def test_the_numeric_precision_rule_uses_dsqls_documented_maximum() -> None:
    """The rule graded a storable numeric(40,10) UNSUPPORTED while the constant said 38.

    UNSUPPORTED means "a redesign is required before the table can migrate at all" in this
    codebase, so a stale quota told the operator to redesign a column DSQL stores exactly.
    """
    from dsql_migrator.core.assessor import (
        CompatibilityAssessor,
        _MAX_NUMERIC_PRECISION,
    )
    from dsql_migrator.core.models import SourceInventory, SourceType, TableDef

    # The documented figure, so the next service change has ONE place to update.
    assert _MAX_NUMERIC_PRECISION == 1000, _MAX_NUMERIC_PRECISION

    def rules_for(spec: str) -> set:
        table = TableDef(
            name="shop.t",
            primary_key=["id"],
            columns=[
                ColumnDef(name="id", mysql_type="bigint"),
                ColumnDef(name="v", mysql_type=spec),
            ],
        )
        report = CompatibilityAssessor(source_type=SourceType.POSTGRES).assess(
            SourceInventory(tables=[table])
        )
        return {i.rule_id for i in report.items}

    # Inside the documented maximum -> not flagged at all (the case that used to be).
    for spec in ("numeric(40,10)", "numeric(65,30)", f"numeric({_MAX_NUMERIC_PRECISION},10)"):
        assert "NUMERIC_PRECISION" not in rules_for(spec), spec
    # Beyond it -> still flagged.
    assert "NUMERIC_PRECISION" in rules_for(f"numeric({_MAX_NUMERIC_PRECISION + 1},10)")


# ---------------------------------------------------------------------------
# Aurora DSQL database-level limits (tables / schemas / views per database)
# ---------------------------------------------------------------------------


def _target_with(schemas: dict[str, int], *, views: int = 0, table_prefix: str = "x"):
    """A browsed target: ``{schema: number of tables}`` (named ``<table_prefix><i>``) plus
    ``views`` views in schema ``v``."""
    from dsql_migrator.core.models import (
        TargetInventory,
        TargetObjectKind,
        TargetRelation,
        TargetSchemaNode,
    )

    nodes = [
        TargetSchemaNode(
            name=schema,
            tables=[
                TargetRelation(
                    schema_name=schema,
                    name=f"{table_prefix}{i}",
                    kind=TargetObjectKind.TABLE,
                )
                for i in range(count)
            ],
        )
        for schema, count in schemas.items()
    ]
    if views:
        nodes.append(
            TargetSchemaNode(
                name="v",
                views=[
                    TargetRelation(schema_name="v", name=f"w{i}", kind=TargetObjectKind.VIEW)
                    for i in range(views)
                ],
            )
        )
    return TargetInventory(schemas=nodes)


def _view_only_databases(count: int) -> SourceInventory:
    """``count`` MySQL databases holding one view each: as many target schemas, with no
    table, so the table limit cannot co-fire."""
    return SourceInventory(
        views=[ViewDef(name=f"db{i}.v", definition="SELECT 1") for i in range(count)]
    )


def test_more_than_1000_target_schemas_is_a_database_level_blocker() -> None:
    """Every MySQL database becomes a target schema, and Aurora DSQL allows 1,000 per database.

    The old report graded many databases one MANUAL "consolidate them into schemas" item --
    the conversion's own work, and impossible past the limit -- and Schema Conversion then
    failed part-way with DSQL's 54000 "creating more than 1000 schemas is not allowed".
    """
    from dsql_migrator.core.assessor import check_schema_count

    over = _view_only_databases(1001)
    (item,) = check_schema_count(over)
    assert item.rule_id == "SCHEMA_COUNT_LIMIT"
    assert item.classification is Classification.UNSUPPORTED
    assert item.kind == "DATABASE"
    assert item.object_name == "1,001 schemas"  # separated like "1,001 tables"
    assert "at most 1,000 schemas per database" in item.risk
    # The service's own message, quoted as it reads (no separator in it).
    assert '"creating more than 1000 schemas is not allowed"' in item.risk
    assert "Database on the Connect step" in item.recommendation
    assert "at least 2 Aurora DSQL clusters (at most 1,000 schemas each)" in (
        item.recommendation
    )
    # The multi-database note steps aside for the blocker (one item, not two).
    database_items = {i.rule_id for i in _assess(over).items if i.kind == "DATABASE"}
    assert database_items == {"SCHEMA_COUNT_LIMIT"}
    # Exactly 1,000 fits.
    assert check_schema_count(_view_only_databases(1000)) == []


def test_eleven_source_databases_are_no_longer_blocked() -> None:
    """The limit was 10; at 1,000 eleven databases are only the multi-database note."""
    eleven = SourceInventory(tables=[_table_with_pk(f"db{i}.t") for i in range(11)])
    database_items = {i.rule_id for i in _assess(eleven).items if i.kind == "DATABASE"}
    assert database_items == {"MULTIPLE_DATABASES"}


def test_schema_count_includes_the_schemas_already_on_the_target() -> None:
    from dsql_migrator.core.assessor import check_schema_count

    three = SourceInventory(tables=[_table_with_pk(f"db{i}.t") for i in range(3)])
    others = {f"old{i}": 0 for i in range(998)}
    (item,) = check_schema_count(three, _target_with(others))
    assert item.object_name == "1,001 schemas"
    assert "998 already on the cluster" in item.risk
    assert "already on this cluster push it past the limit" in item.recommendation
    # A source schema that is already on the target is not counted twice, and public --
    # which Aurora DSQL provides in every database -- is not counted at all.
    overlap = _target_with(
        {"db0": 1, "public": 5, **{f"old{i}": 0 for i in range(997)}}
    )
    assert check_schema_count(three, overlap) == []


def test_the_schemas_already_on_the_target_are_named_only_up_to_ten() -> None:
    """At 1,000 schemas the risk text named every one of them; it lists ten and a count."""
    from dsql_migrator.core.assessor import check_schema_count

    three = SourceInventory(tables=[_table_with_pk(f"db{i}.t") for i in range(3)])
    (item,) = check_schema_count(three, _target_with({f"old{i}": 0 for i in range(1000)}))
    assert item.object_name == "1,003 schemas"
    assert (
        "plus 1,000 already on the cluster (old0, old1, old2, old3, old4, old5, old6, "
        "old7, old8, old9 and 990 more)"
    ) in item.risk
    assert "old10" not in item.risk
    assert len(item.risk) < 600


def test_the_multi_database_note_names_only_ten_databases() -> None:
    """At 1,000 databases the note fits the limit, and its risk text named every one.

    Under the old 10-schema limit the note held at most ten names; at 1,000 it listed
    all of them (some 24,000 characters) in the Evaluation row, the exported report and
    the AI DBA's prompt. It lists ten and a count, and separates the counts.
    """
    (item,) = (
        i
        for i in _assess(_view_only_databases(1000)).items
        if i.rule_id == "MULTIPLE_DATABASES"
    )
    assert item.object_name == "1,000 source databases"
    assert item.risk.startswith(
        "The source spans 1,000 databases (db0, db1, db2, db3, db4, db5, db6, db7, "
        "db8, db9 and 990 more). "
    )
    assert "db10" not in item.risk
    assert len(item.risk) < 400
    assert "this migration needs 1,000" in item.recommendation


def test_table_count_limit_counts_the_tables_already_on_the_target() -> None:
    """700 new tables into a cluster that already holds 400 others is 1,100 > 1,000."""
    source = SourceInventory(tables=[_table_with_pk(f"app.t{i}") for i in range(700)])
    (item,) = check_table_count(source, _target_with({"other": 400}))
    assert item.object_name == "1,100 tables"
    assert "700 new from the source plus 400 already on the cluster" in item.risk
    assert "already on this cluster push it past the limit" in item.recommendation
    # Tables already on the target under the same names are replaced or skipped, never
    # added twice: 700 source tables that are all there already stay at 700.
    same = _target_with({"app": 700}, table_prefix="t")
    assert check_table_count(source, same) == []
    # Without a target catalog only the source is counted (the old behaviour).
    assert check_table_count(source) == []


def test_view_count_limit_flags_more_than_five_thousand_views() -> None:
    from dsql_migrator.core.assessor import check_view_count
    from dsql_migrator.core.models import ViewDef

    def views(n: int) -> SourceInventory:
        return SourceInventory(
            views=[ViewDef(name=f"app.v{i}", definition="SELECT 1") for i in range(n)]
        )

    (item,) = check_view_count(views(5001))
    assert item.rule_id == "VIEW_COUNT_LIMIT"
    assert item.classification is Classification.UNSUPPORTED
    assert check_view_count(views(5000)) == []
    (with_target,) = check_view_count(views(4000), _target_with({}, views=1500))
    assert with_target.object_name == "5,500 views"


# ---------------------------------------------------------------------------
# Verdicts Evaluation now takes from the converter (BYTEA_KEY, IDENTIFIER_LENGTH,
# NAME_COLLISION)
# ---------------------------------------------------------------------------


def test_a_binary_primary_key_is_unsupported_at_evaluation_as_at_conversion() -> None:
    """The MySQL UUID_TO_BIN pattern: a BINARY(16) key converts to bytea, which Aurora DSQL
    cannot index, so the CREATE TABLE is rejected. Evaluation used to say AUTO."""
    from dsql_migrator.core.converter import _bytea_key_warning

    table = _table_with_pk(
        "app.users", columns=[ColumnDef(name="id", mysql_type="BINARY(16)")]
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "app.users")
    assert item.rule_id == "BYTEA_KEY"
    assert item.classification is Classification.UNSUPPORTED
    assert item.effort is EffortLevel.SIGNIFICANT
    # The risk IS the conversion note, so the two steps describe it identically.
    assert item.concerns[0].risk == _bytea_key_warning(table).message


def test_a_unique_bytea_index_is_a_gap_that_names_the_lost_uniqueness() -> None:
    def table(unique: bool):
        return _table_with_pk(
            "app.files",
            columns=[
                ColumnDef(name="id", mysql_type="INT"),
                ColumnDef(name="sha", mysql_type="varbinary(32)"),
            ],
            indexes=[IndexDef(name="ux_sha", columns=["sha"], unique=unique)],
        )

    unique = _item_for(_assess(SourceInventory(tables=[table(True)])), "app.files")
    assert (unique.rule_id, unique.classification) == ("BYTEA_KEY", Classification.MANUAL)
    assert unique.effort is EffortLevel.MEDIUM
    assert "uniqueness is NOT enforced" in unique.risk
    assert "accepts duplicates" in unique.recommendation
    plain = _item_for(_assess(SourceInventory(tables=[table(False)])), "app.files")
    assert plain.effort is EffortLevel.SIMPLE
    assert "uniqueness" not in plain.risk


def test_a_spatial_index_is_not_reported_twice_as_a_bytea_key() -> None:
    table = _table_with_pk(
        "app.places",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name="g", mysql_type="point"),
        ],
        indexes=[IndexDef(name="sp_g", columns=["g"], index_type="SPATIAL")],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "app.places")
    assert "BYTEA_KEY" not in {c.rule_id for c in item.concerns}


def test_identifier_collision_is_unsupported_and_an_overlong_name_is_advice() -> None:
    a, b = "c" * 63 + "a", "c" * 63 + "b"
    colliding = _table_with_pk(
        "app.t",
        columns=[
            ColumnDef(name="id", mysql_type="INT"),
            ColumnDef(name=a, mysql_type="INT"),
            ColumnDef(name=b, mysql_type="INT"),
        ],
    )
    item = _item_for(_assess(SourceInventory(tables=[colliding])), "app.t")
    assert (item.rule_id, item.classification) == (
        "IDENTIFIER_LENGTH",
        Classification.UNSUPPORTED,
    )
    long_only = _table_with_pk(
        "app.u",
        columns=[ColumnDef(name="id", mysql_type="INT"), ColumnDef(name=a, mysql_type="INT")],
    )
    advice = _item_for(_assess(SourceInventory(tables=[long_only])), "app.u")
    assert advice.classification is Classification.AUTO
    assert [c.rule_id for c in advice.concerns if c.is_advisory] == ["IDENTIFIER_LENGTH"]


def test_an_index_name_reused_across_tables_of_one_schema_is_renamed_on_each() -> None:
    """MySQL scopes index names per table, Aurora DSQL per schema: the second CREATE INDEX
    of a name was skipped as "already exists" -- silently, a UNIQUE one included. Schema
    Conversion renames every index that shares a name now (order-independent), so
    Evaluation reports advice, not a gap."""

    def child(name: str, unique: bool = False):
        return _table_with_pk(
            name,
            columns=[
                ColumnDef(name="id", mysql_type="INT"),
                ColumnDef(name="user_id", mysql_type="INT"),
            ],
            indexes=[IndexDef(name="user_id", columns=["user_id"], unique=unique)],
        )

    report = _assess(
        SourceInventory(
            tables=[child("shop.orders"), child("shop.payments", unique=True), child("crm.notes")]
        )
    )
    for name, new_name in (("shop.orders", "orders_user_id"), ("shop.payments", "payments_user_id")):
        item = _item_for(report, name)
        assert item.classification is Classification.AUTO
        (rename,) = [c for c in item.concerns if c.rule_id == "NAME_COLLISION"]
        assert rename.is_advisory
        assert f"user_id is created as {new_name}" in rename.risk
    assert "a UNIQUE one keeps enforcing uniqueness" in _item_for(report, "shop.payments").risk
    # Another schema has its own namespace.
    notes = _item_for(report, "crm.notes")
    assert notes.classification is Classification.AUTO
    assert "NAME_COLLISION" not in {c.rule_id for c in notes.concerns}


def test_too_many_indexes_counts_only_the_indexes_the_conversion_can_create() -> None:
    """24 source indexes, two of them over bytea columns: only 22 can be created, which
    fits the 23-index budget -- the old count claimed an overflow that never happens."""
    columns = [ColumnDef(name="id", mysql_type="INT")] + [
        ColumnDef(name=f"c{i}", mysql_type="varbinary(16)" if i < 2 else "int")
        for i in range(24)
    ]
    table = _table_with_pk(
        "app.wide",
        columns=columns,
        indexes=[IndexDef(name=f"i{i}", columns=[f"c{i}"]) for i in range(24)],
    )
    item = _item_for(_assess(SourceInventory(tables=[table])), "app.wide")
    assert "TOO_MANY_INDEXES" not in {c.rule_id for c in item.concerns}
    assert "BYTEA_KEY" in {c.rule_id for c in item.concerns}



def test_a_table_without_a_primary_key_names_its_natural_key() -> None:
    """The finding said 'Aurora DSQL requires every table to have a primary key' (it does
    not -- the migrator does) and named no candidate."""
    from dsql_migrator.core.assessor import NoPrimaryKeyRule
    from dsql_migrator.core.models import IndexDef

    table = TableDef(
        name="shop.events",
        columns=[ColumnDef(name="code", mysql_type="varchar(20)", nullable=False),
                 ColumnDef(name="note", mysql_type="text")],
        primary_key=[],
        indexes=[IndexDef(name="ux_code", columns=["code"], unique=True),
                 IndexDef(name="ux_note", columns=["note"], unique=True)],
    )
    (finding,) = NoPrimaryKeyRule().evaluate(SourceInventory(tables=[table]))
    assert "Aurora DSQL can create a table without one" in finding.risk
    assert "ux_code (code)" in finding.recommendation and "ux_note" not in finding.recommendation


def test_human_exports_read_in_the_screens_order_and_never_round_to_zero() -> None:
    """The text and HTML exports listed objects in inventory order while the screen sorts
    them by importance, and a chart caption read '0% need attention' over 1 of 1,000."""
    from dsql_migrator.core.assessor import _attention_share, render_text_report

    report = _assess(_representative_inventory())
    text = render_text_report(report)
    lines = [line for line in text.splitlines() if line.startswith("- ")]
    assert lines and "[UNSUPPORTED]" in lines[0]
    assert _attention_share(1, 1000) == "<1%" and _attention_share(999, 1000) == ">99%"
    assert _attention_share(1, 2) == "50%"
