# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597: Start CDC and Retry CDC refuse a captured table whose database, table or a
column CDC sends has a name over 63 bytes.

Aurora DSQL stores such a name cut to 63 bytes. The CDC sink reads a table's column types by
the full names (information_schema.columns, bound as varchar), so it finds no row for a long
database or table name and no entry for a long column name, and then writes the table's
values unchecked: a value the column cannot hold exactly (digits beyond a DECIMAL's scale,
or a fraction for an integer column) is stored changed instead of dead-lettered.
Now that the Full Load and CDC checks find such a table, Start CDC would otherwise reach
that silent path. A column CDC does not send (excluded, or a STORED generated column) does
not count. MySQL allows 64-character names (a 22-syllable Hangul name is 66 bytes);
PostgreSQL's are never over 63 bytes. Evaluation and Schema Conversion say so before the
load (the IDENTIFIER_LENGTH note); a long index name alone does not matter to CDC.

Doubles only: no AWS, no source, no Aurora DSQL.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    SourceInventory,
    TableDef,
)
from tests.test_cdc_topic_names import _INFRA_LOCK, _OPEN, _SESSION, _counts, _loaded_state
from tests.test_g12_table_set_after_load import _Jobs
from tests.test_g128_deploy_review import _state
from tests.test_g131_table_list_warning import _loaded
from tests.test_ui_data_migration import _RecordingUi

# 64 ASCII characters each (MySQL's limit), and 22 Hangul syllables = 66 bytes.
LS = "legacy_application_database_with_a_long_descriptive_name_for_x_y"
LT = "order_line_items_with_a_very_long_descriptive_name_for_testing_x"
LC = "customer_reference_identifier_with_a_long_descriptive_name_for_z"
LK = ("주문상세항목테이블아주긴한국어이름입니다요" * 2)[:22]
# Exactly 63 bytes: what Aurora DSQL stores whole.
S63, K63 = LT[:63], LK[:21]

HEADER = "Names over 63 bytes CDC cannot stream"


def test_the_fixture_names() -> None:
    for name in (LS, LT, LC):
        assert len(name.encode()) == 64
    assert len(LK) == 22 and len(LK.encode()) == 66
    assert len(S63.encode()) == 63 and len(K63.encode()) == 63


def _table(name: str, *columns: str) -> TableDef:
    return TableDef(
        name=name,
        columns=[
            ColumnDef(name="id", mysql_type="int", nullable=False),
            *(ColumnDef(name=c, mysql_type="tinyint(1)") for c in columns),
        ],
        primary_key=["id"],
    )


# ---------------------------------------------------------------------------
# 1. The check on its own
# ---------------------------------------------------------------------------


def test_a_long_database_table_or_column_name_is_found() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_long_names

    tables = [
        _table(f"{LS}.orders", "flag"),
        _table(f"app.{LT}", "flag"),
        _table("app.orders", LC, "flag"),
        _table("app.items", LK),
        _table("app.short", "flag"),
    ]
    assert cdc_long_names(tables) == [
        (f"{LS}.orders", []),
        (f"app.{LT}", []),
        ("app.orders", [LC]),
        ("app.items", [LK]),
    ]
    # A 22-syllable Hangul database or table name (66 bytes) too.
    assert cdc_long_names([_table(f"{LK}.t"), _table(f"app.{LK}")]) == [
        (f"{LK}.t", []),
        (f"app.{LK}", []),
    ]


def test_names_of_63_bytes_pass() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_long_name_refusal, cdc_long_names

    tables = [
        _table(f"{S63}.{S63}", S63, K63),
        _table(f"{K63}.{K63}", S63),
    ]
    assert cdc_long_names(tables) == []
    assert cdc_long_name_refusal([]) is None


def test_a_long_column_cdc_does_not_send_does_not_count() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_long_names

    tables = [_table("app.orders", LC, LK)]
    assert cdc_long_names(tables, {"app.orders": frozenset({LC})}) == [("app.orders", [LK])]
    assert cdc_long_names(tables, {"app.orders": frozenset({LC, LK})}) == []
    # Another table's exclusions do not apply.
    assert cdc_long_names(tables, {"app.other": frozenset({LC, LK})}) == [
        ("app.orders", [LC, LK])
    ]
    # A long table name counts whatever CDC sends.
    assert cdc_long_names([_table(f"app.{LT}", LC)], {f"app.{LT}": frozenset({LC})}) == [
        (f"app.{LT}", [])
    ]


def test_the_refusal_names_the_tables_the_fact_and_the_remedy() -> None:
    from dsql_migrator.ui.data_migration._models import cdc_long_name_refusal

    one = cdc_long_name_refusal([("app.orders", [LC])])
    assert one == (
        f"app.orders (column {LC}): a database, table or column name over 63 bytes. Aurora "
        "DSQL stores such a name cut to 63 bytes, and the CDC sink cannot check the values it "
        "writes to this table: a value its column cannot hold exactly (digits beyond a "
        "DECIMAL's scale, or a fraction for an integer column) would be stored changed "
        "instead of dead-lettered. Shorten the name on the source to 63 bytes or fewer, or "
        "leave the table out of this CDC pipeline and migrate it with Full load only."
    )
    # A TINYINT(1) other than 0 or 1 is not given as an example: the sink binds it unchanged
    # whatever its catalog read finds, so Aurora DSQL refuses it and the row is dead-lettered.
    assert "TINYINT" not in one
    many = cdc_long_name_refusal(
        [(f"app.t{i}", []) for i in range(6)] + [("app.orders", [LC, LK])]
    )
    assert many.startswith(
        "app.t0; app.t1; app.t2; app.t3; app.t4; and 2 more: a database, table or column name"
    )
    assert "writes to these tables" in many
    assert many.endswith(
        "or leave them out of this CDC pipeline and migrate them with Full load only."
    )


def test_the_capture_decides_which_columns_cdc_sends() -> None:
    from dsql_migrator.ui.data_migration._cdc_ui import _long_name_refused

    state, jobs = _state(["app.orders"]), _Jobs({})
    tables = [_table("app.orders", LC)]
    capture = SimpleNamespace(structured={}, inexact=())
    assert _long_name_refused(state, jobs, None, tables, capture).endswith(_OPEN)
    capture = SimpleNamespace(structured={"app.orders": [LC]}, inexact=())
    assert _long_name_refused(state, jobs, None, tables, capture) is None
    # An entry a stack kept on the 0.1.561 form may not match exactly: it counts as sent.
    capture = SimpleNamespace(structured={"app.orders": [LC]}, inexact=(f"app.orders.{LC}",))
    assert _long_name_refused(state, jobs, None, tables, capture) is not None


# ---------------------------------------------------------------------------
# 2. Start CDC: the Start section, the Start click and Retry CDC
# ---------------------------------------------------------------------------

_LONG = [f"{LS}.orders", f"app.{LT}", "app.orders"]
_LONG_INVENTORY = SourceInventory(
    tables=[_table(f"{LS}.orders"), _table(f"app.{LT}"), _table("app.orders", LC, LK)]
)
_LONG_FACT = (
    f"{LS}.orders; app.{LT}; app.orders (column {LC}, {LK}): a database, table or column "
    "name over 63 bytes."
)


def test_the_start_section_holds_start_with_the_refusal(monkeypatch) -> None:
    # FAILS WITHOUT THE FIX: Start CDC was enabled for such tables, and the sink then wrote
    # their values unchecked.
    from dsql_migrator.ui.data_migration import _cdc_ui

    notices: list = []
    real = _cdc_ui.render_notice
    monkeypatch.setattr(
        _cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw) or real(ui, **kw)
    )
    state = _state(_LONG, phase="infra")
    state.set_prereq_gated_mode(MigrationMode.CDC)  # the CDC checks passed (they gate first)
    ui = _RecordingUi()
    _cdc_ui._render_cdc_start_button(
        ui, state, _Jobs({}), lambda: None, inventory=_LONG_INVENTORY, session=None,
    )
    (hit,) = [n for n in notices if n.get("header") == HEADER]
    assert hit["tone"] == "error"
    assert hit["body"].startswith(_LONG_FACT)
    assert hit["body"].endswith(
        "migrate them with Full load only. The table picker is locked. " + _INFRA_LOCK
    )
    (start,) = [b for b in ui.buttons if b.text == "Start CDC"]
    assert "disable" in start.props_seen
    assert hit["body"] in ui.tooltips


def _start_click(monkeypatch, state, jobs, inventory, *, retry=False):
    """Start CDC's handler (Start click, or the Retry CDC button of a partial pipeline),
    returning ``(long-name notices, submitted)``."""
    from dsql_migrator.core.cdc import cdc_expected_connector_names
    from dsql_migrator.ui.data_migration import _cdc_ui

    notices: list = []
    monkeypatch.setattr(_cdc_ui, "render_notice", lambda ui, **kw: notices.append(kw))
    ui = _RecordingUi()
    if retry:
        source, sink = cdc_expected_connector_names(state.cdc_stack_name)
        _cdc_ui._render_cdc_partial_actions(
            ui, state, jobs, lambda: None, names=[source], expected=(source, sink),
            inventory=inventory, session=_SESSION,
        )
        (button,) = [b for b in ui.buttons if b.text == "Retry CDC"]
        button.on_click()
    else:
        _cdc_ui._start_cdc_deploy(
            ui, state, jobs, lambda: None, inventory=inventory, session=_SESSION,
        )
    return [n for n in notices if n.get("header") == HEADER], jobs.submitted


@pytest.mark.parametrize("retry", [False, True], ids=["start", "retry"])
def test_start_and_retry_refuse_before_anything_is_submitted(monkeypatch, retry) -> None:
    # FAILS WITHOUT THE FIX: the Start was submitted.
    jobs = _Jobs({"job-1": _loaded(_LONG, _counts(_LONG))})
    state = _loaded_state(_LONG)
    hits, submitted = _start_click(monkeypatch, state, jobs, _LONG_INVENTORY, retry=retry)
    assert [h["tone"] for h in hits] == ["error"]
    assert hits[0]["body"].startswith(_LONG_FACT) and hits[0]["body"].endswith(_OPEN)
    assert submitted == []
    assert state.cdc_ops_window_start is None


@pytest.mark.parametrize(
    "inventory",
    [
        # 63-byte database, table and column names, ASCII and Hangul.
        SourceInventory(tables=[_table(f"{S63}.{S63}", S63, K63)]),
        # A long column CDC does not send: Schema Conversion makes it GENERATED.
        SourceInventory(tables=[_table("app.orders", LC)]),
    ],
    ids=["63_bytes", "long_generated_column"],
)
def test_a_table_cdc_can_check_goes_on_to_the_connector_config(monkeypatch, inventory) -> None:
    from dsql_migrator.ui.data_migration import _cdc_ui

    class _Reached(Exception):
        pass

    def _spy(*_a, **_k):
        raise _Reached()

    monkeypatch.setattr(_cdc_ui, "dispatch_source_config", _spy)
    names = [t.name for t in inventory.tables]
    jobs = _Jobs({"job-1": _loaded(names, _counts(names))})
    state = _loaded_state(names)
    if names == ["app.orders"]:
        ddl = (
            f'CREATE TABLE "app"."orders" ("id" INT NOT NULL, "{LC}" SMALLINT '
            'GENERATED ALWAYS AS ((id * 2)) STORED, PRIMARY KEY ("id"))'
        )
        state.set_applied_conversions(
            {"app.orders": SimpleNamespace(target_ddl=ddl)}, preserve_foreign_keys=True
        )
    with pytest.raises(_Reached):
        _start_click(monkeypatch, state, jobs, inventory)


# ---------------------------------------------------------------------------
# 3. Evaluation and Schema Conversion say it before the load
# ---------------------------------------------------------------------------


def _identifier_length(table: TableDef):
    """The IDENTIFIER_LENGTH finding of Evaluation and the note Schema Conversion shows on
    ``table``."""
    from dsql_migrator.core.assessor import IdentifierLengthRule
    from dsql_migrator.core.converter import SchemaConverter

    (finding,) = IdentifierLengthRule().evaluate(SourceInventory(tables=[table]))
    (converted,) = SchemaConverter().convert(SourceInventory(tables=[table])).tables
    (note,) = [w for w in converted.warnings if w.message.startswith("PostgreSQL/Aurora DSQL")]
    return finding, note


@pytest.mark.parametrize(
    "table",
    [
        _table(f"{LS}.orders"),
        _table(f"app.{LT}"),
        _table("app.orders", LC),
        _table("app.items", LK),
    ],
    ids=["database", "table", "column", "hangul_column"],
)
def test_evaluation_and_schema_conversion_say_start_cdc_refuses_the_table(table) -> None:
    # FAILS WITHOUT THE FIX: both read "No rename is needed to migrate" and "Optional", and a
    # Full load + CDC migration first learnt otherwise at Start CDC, after the Full Load.
    from dsql_migrator.core.converter import IDENTIFIER_LENGTH_CDC_REMEDY

    finding, note = _identifier_length(table)
    assert finding.risk == note.message
    assert "No rename is needed for Full Load" in note.message
    assert "so Start CDC refuses it (a long column left out of CDC does not count)" in (
        note.message
    )
    assert note.message.endswith(IDENTIFIER_LENGTH_CDC_REMEDY)
    assert IDENTIFIER_LENGTH_CDC_REMEDY == (
        "For a migration with CDC, shorten the names on the source to 63 bytes or fewer, or "
        "migrate the table with Full load only."
    )
    assert finding.recommendation == (
        IDENTIFIER_LENGTH_CDC_REMEDY
        + " With Full load only, shorten them only if they must match exactly on the target."
    )
    # Still advice: a Full load only migration needs no rename.
    assert finding.classification.name == "MANUAL"


def test_a_long_index_name_alone_says_nothing_about_cdc() -> None:
    from dsql_migrator.core.models import IndexDef

    table = _table("app.orders", "flag")
    table.indexes = [IndexDef(name=LC, columns=["flag"])]
    finding, note = _identifier_length(table)
    assert "CDC" not in note.message
    assert "No rename is needed to migrate" in note.message
    assert finding.recommendation.startswith("Optional: shorten the names on the source")
