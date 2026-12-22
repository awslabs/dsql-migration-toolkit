# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.597: Validation's How to recover card gives Drop & reload for a Full load only table
whose CHECKSUM alone differs.

Such a table's row counts match and its CHECKSUM differs: rows on the target hold other
values than the source's. The card gave it the missing-rows backfill ("Re-run Full Load to
backfill the gap ... it only fills missing rows", "click Start/Re-run to backfill the
missing rows"), an append that keeps every row already on the target, so it cannot repair a
changed row -- next to the table's trigger line, which says Drop & reload. Now Full load
only names Reload specific tables, choosing Drop & reload, for that table, after Retry
unfinished tables if the Full Load step shows it (it offers Reload specific tables only once
no table is left unfinished).

Unchanged: missing rows alone keep the backfill (Full load only) or the Drop & reload re-run
(a CDC type), extra target rows keep their own card, and a CDC type's card for a checksum-only
difference already is a Drop & reload of every table, with its CDC steps.

Doubles only: no AWS, no source, no Aurora DSQL, no UI start.
"""

from __future__ import annotations

import pytest

from dsql_migrator.core.models import (
    ReconcileResult,
    TableValidationResult,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.validation import _render_recovery_section, summarize_validation

from tests import test_v597_validation_checksum_triggers as _checksum
from tests.test_ui_validation import _CopyUi, _drift_na

FLO = MigrationType.FULL_LOAD_ONLY
FLC = MigrationType.FULL_LOAD_AND_CDC
CDC_ONLY = MigrationType.CDC_ONLY

_HEADER = "Reload with Drop & reload — a backfill cannot repair a changed row"
_RETRY_FIRST = (
    "In the Full Load sub-step, if it shows Retry unfinished tables, click that first "
    "('Reload specific tables…' appears once no table is left unfinished)."
)
_RELOAD_STEP = (
    f"{_RETRY_FIRST} Then click 'Reload specific tables…', tick that table and any "
    "table with missing rows, and choose 'Drop & reload': each ticked table is dropped and "
    "rebuilt from the source."
)
_BACKFILL_HEADER = "Re-run Full Load to backfill the gap"
_BACKFILL_STEP = "click Start/Re-run to backfill the missing rows"
_EXTRA_HEADER = "The target holds rows the source does not — a delete never landed"


def _item(name: str = "app.t", *, source: int = 5, target: int = 5,
          checksum: "bool | None" = False, missing: int = 0, extra: int = 0,
          error: "str | None" = None) -> TableValidationResult:
    return TableValidationResult(
        table=name, source_row_count=source, target_row_count=target,
        row_count_match=source == target, checksum_match=checksum, matched=False,
        error=error,
        reconcile=ReconcileResult(
            pk_column="id", source_count=source, target_count=target,
            missing_on_target=missing, extra_on_target=extra,
            consistent=not (missing or extra)),
    )


def _report(*items: TableValidationResult) -> ValidationReport:
    return ValidationReport.build(mode=ValidationMode.CHECKSUM, items=list(items))


# (c) a checksum-only difference, (a) missing rows only, (b) extra target rows.
_CHECKSUM_ONLY = _report(_item())
_MISSING_ONLY = _report(_item(target=4, missing=1))
_EXTRA = _report(_item(target=6, extra=1))


def _card(report: ValidationReport, **kwargs) -> _CopyUi:
    ui = _CopyUi()
    _render_recovery_section(ui, summarize_validation(report), _drift_na(), **kwargs)
    return ui


def _steps(ui: _CopyUi) -> list:
    texts = ui.texts[ui.texts.index("Steps to recover") + 1:]
    return texts[1::2]


# ---------------------------------------------------------------------------
# FAILS WITHOUT THE FIX
# ---------------------------------------------------------------------------


def test_full_load_only_reloads_a_checksum_only_table_with_drop_and_reload() -> None:
    ui = _card(_CHECKSUM_ONLY, migration_type=FLO)
    body = ui.body()
    assert _HEADER in body
    assert (
        "app.t: its row counts match, but its CHECKSUM differs, so rows on the target hold "
        "other values than the source's. A re-run that appends only adds missing rows and "
        "keeps every row already on the target, so it cannot repair a changed row."
    ) in body
    assert _steps(ui) == [
        "Go to the Data Migration step (left nav).",
        _RELOAD_STEP,
        "Come back here and click Re-run validation to confirm a clean match.",
    ]
    # The backfill that cannot repair a changed row is gone, and there is no CDC step.
    for phrase in (_BACKFILL_HEADER, _BACKFILL_STEP, "only fills missing rows",
                   "rows CDC won't re-deliver", "Start CDC", "Delete CDC infrastructure"):
        assert phrase not in body, phrase


def test_beside_a_table_missing_rows_the_reload_takes_both_and_names_the_changed_ones() -> None:
    report = _report(_item("app.a"), _item("app.b"), _item("app.c", target=4, missing=1))
    ui = _card(report, migration_type=FLO)
    body = ui.body()
    assert _HEADER in body
    assert "app.a, app.b: their row counts match, but their CHECKSUM differs" in body
    assert "app.c" not in body
    assert _steps(ui)[1] == _RELOAD_STEP.replace("that table", "those tables")
    assert _BACKFILL_STEP not in body


def test_the_reload_step_names_retry_unfinished_tables_first() -> None:
    # The Full Load step offers Reload specific tables only once no table is left unfinished
    # (Retry unfinished tables until then) -- and a table with missing rows is usually one the
    # Full Load left unfinished. The step named Reload specific tables alone, a button the
    # user cannot find then.
    from dsql_migrator.ui.data_migration._models import split_reload_route

    assert "once no table is left unfinished: Reload specific tables" in split_reload_route(
        ["app.changed"], states=(frozenset(), True)
    )
    for report in (_CHECKSUM_ONLY,
                   _report(_item("app.changed"), _item("app.short", target=2, missing=3))):
        step = _steps(_card(report, migration_type=FLO))[1]
        assert step.startswith(_RETRY_FIRST), step
        assert step.index("Retry unfinished tables") < step.index("Then click 'Reload")
        assert "any table with missing rows" in step


def test_the_screen_gives_the_route_its_trigger_line_gives(monkeypatch) -> None:
    # The live check's screen: a Full load only table whose CHECKSUM differs while its row
    # counts match, with a trigger on Aurora DSQL. Its trigger line and How to recover now
    # both say Reload specific tables, choosing Drop & reload.
    s = _checksum._screen(
        monkeypatch,
        items=[_checksum._checksum_differs(_checksum.ORDERS), _checksum._match(_checksum.ITEMS),
               _checksum._match(_checksum.USERS)],
        triggers={_checksum.ORDERS: [_checksum._trigger("audit"),
                                     _checksum._trigger("legacy", enabled="D")]},
        full_load_record=True,
    )
    s.run()
    assert s.block(_checksum.ORDERS) == [_checksum._CHECKSUM_REASON, _checksum._FULL_LOAD_LINE]
    texts = s.screen()
    assert _HEADER in texts and _RELOAD_STEP in texts
    assert not any(_BACKFILL_STEP in text or "only fills missing rows" in text for text in texts)


def test_the_summary_lists_the_tables_whose_checksum_alone_differs() -> None:
    report = _report(
        _item("app.changed"),
        _item("app.short", target=4, missing=1),  # counts differ: its checksum differs too
        _item("app.same", checksum=True, missing=1, extra=1),  # caught by reconciliation
        _item("app.failed", checksum=None, error="QueryCanceled: boom"),
        _item("app.skipped", checksum=None, missing=1, extra=1),
    )
    assert summarize_validation(report).checksum_only_tables == ("app.changed",)


# ---------------------------------------------------------------------------
# Guards: (a) missing rows only and (b) extra rows keep their cards; a CDC type's card for
# a checksum-only difference already is a Drop & reload re-run.
# ---------------------------------------------------------------------------


def test_full_load_only_missing_rows_keep_the_backfill() -> None:
    ui = _card(_MISSING_ONLY, migration_type=FLO)
    body = ui.body()
    assert _BACKFILL_HEADER in body and "only fills missing rows" in body
    assert _BACKFILL_STEP in " ".join(_steps(ui))
    assert _HEADER not in body and "Drop & reload" not in body


@pytest.mark.parametrize("mtype", [FLO, FLC, CDC_ONLY], ids=["flo", "flc", "cdc_only"])
@pytest.mark.parametrize("beside", [False, True], ids=["alone", "beside_a_changed_table"])
def test_extra_rows_keep_their_card(mtype, beside) -> None:
    items = [_item(target=6, extra=1)] + ([_item("app.changed")] if beside else [])
    body = _card(_report(*items), migration_type=mtype).body()
    assert _EXTRA_HEADER in body
    assert "reload that table on the Full Load step ('Reload specific tables…'" in body
    assert _HEADER not in body and "Steps to recover" not in body


@pytest.mark.parametrize("mtype", [FLC, CDC_ONLY, None], ids=["flc", "cdc_only", "unknown"])
@pytest.mark.parametrize("streamed", [False, True], ids=["never_streamed", "streamed"])
@pytest.mark.parametrize("report", [_CHECKSUM_ONLY, _MISSING_ONLY], ids=["checksum", "missing"])
def test_a_cdc_type_keeps_its_drop_and_reload_re_run(mtype, streamed, report) -> None:
    ui = _card(report, migration_type=mtype, cdc_stack_streamed=streamed)
    body = ui.body()
    assert "Re-run Full Load + CDC to backfill the gap" in body
    assert _HEADER not in body
    joined = " ".join(_steps(ui))
    assert "click Re-run Full Load" in joined and "choose 'Drop & reload'" in joined
    assert "Start CDC" in joined and "Re-run validation" in joined
    assert ("Delete CDC infrastructure" in joined) is streamed
