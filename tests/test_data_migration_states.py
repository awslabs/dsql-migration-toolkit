# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""How the Data Migration page shows a state.

* A state was told by the color of a badge alone, and the amber ones had become plain grey:
  "dropped" in the list of the load read like any other word. A state has an icon and words.
* The prerequisites stood in a fixed order, with PASS / FAIL / SKIP as their results: a failed
  check was one code among twenty rows. What has to be fixed stands first, in words.
* Counts were blue, as links are.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dsql_migrator.core.models import (
    MigrationMode,
    PrerequisiteCheckId as Check,
    PrerequisiteReport,
    PrerequisiteResult,
    PrerequisiteStatus as Status,
)
from dsql_migrator.ui import data_migration
from dsql_migrator.ui.data_migration import (
    _cdc_monitoring,
    _cdc_ui,
    _prereq_ui,
    _state_cell,
)
from dsql_migrator.ui.design import STATE_TONES

from tests.test_cdc_lag_and_stall import TABLE, _Pipeline, _Run, _Ui
from tests.test_cdc_shown_state import BOTH, RUN, SINK, SOURCE, _Jobs, _state

_PAGE = sorted(Path(data_migration.__file__).parent.glob("*.py"))


def _result(check, status, title=None, **fields) -> PrerequisiteResult:
    return PrerequisiteResult(
        check_id=check, title=title or check.name, status=status, detail="What was found.",
        **fields,
    )


class _PrereqUi(_Ui):
    """Keeps the rows of every table, and what each category's header says."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list = []

    def table(self, *_a, **kw):
        self.tables.append([(r["check"], r["status"]["text"]) for r in kw["rows"]])
        return super().table(**kw)

    def labels(self) -> list:
        return [e.text for e in self.elements if e.kind == "label"]


_RESULTS = [
    _result(Check.SOURCE_REACHABLE, Status.PASS),
    _result(Check.TARGET_DSQL_REACHABLE, Status.PASS),
    _result(Check.REPLICATION_GRANTS, Status.PASS, "grants"),
    _result(Check.BINLOG_RETENTION, Status.SKIP, "retention"),
    _result(Check.GTID_MODE, Status.INFO, "gtid", required=False),
    _result(Check.BINLOG_ROW_FORMAT, Status.FAIL, "row format"),
    _result(Check.START_POINT_FENCE, Status.WARN, "start point", required=False),
    _result(Check.TABLE_PRIMARY_KEY, Status.WARN, "b key", required=False),
    _result(Check.TABLE_PRIMARY_KEY, Status.WARN, "a key", required=False),
]


def test_what_has_to_be_fixed_stands_first_in_the_prerequisites() -> None:
    ui = _PrereqUi()
    report = PrerequisiteReport.build(MigrationMode.CDC, _RESULTS)
    _prereq_ui._render_prereq_results(ui, MigrationMode.CDC, report)
    assert ui.tables == [
        [("row format", "Failed"), ("start point", "Warning"), ("grants", "Passed"),
         ("gtid", "For information"), ("retention", "Not applicable")],
        # The same result: as the checks ran.
        [("b key", "Warning"), ("a key", "Warning")],
        [("SOURCE_REACHABLE", "Passed"), ("TARGET_DSQL_REACHABLE", "Passed")],
    ]
    assert "1 failed · 1 warning · 1 passed · 1 for information · 1 not applicable" in ui.labels()
    # The report is what the activity log and the AI panel read: as it was.
    assert report.results == _RESULTS


def test_what_needs_no_action_is_no_recommendation_and_stands_below_what_passed() -> None:
    """A first run with CDC: every check passed, and the CDC infrastructure comes later."""
    from dsql_migrator.core import prerequisites as checks

    ui = _PrereqUi()
    _prereq_ui._render_prereq_results(ui, MigrationMode.CDC, PrerequisiteReport.build(
        MigrationMode.CDC,
        [
            checks.check_msk_available(False),
            checks.check_msk_connect_available(None),  # not known: nobody could read it
            _result(Check.SOURCE_REACHABLE, Status.PASS, "source"),
            _result(Check.REPLICATION_GRANTS, Status.PASS, "grants"),
            checks.check_binlog_retention({}),  # could not be read
        ],
    ))
    assert ui.tables == [
        [("source", "Passed")],
        [("grants", "Passed"),
         ("Binary log retention covers the CDC handoff", "For information")],
        [("MSK cluster is available", "For information"),
         ("MSK Connect is available", "For information")],
    ]
    assert [words for words in ui.labels() if "for information" in words] == [
        "1 passed · 1 for information", "2 for information",
    ]


@pytest.mark.parametrize("failed, states", [
    (None, {"Can proceed": "ok", "Full Load: Can proceed": "ok", "CDC: Can proceed": "ok"}),
    # Only CDC needs the row format.
    (Check.BINLOG_ROW_FORMAT,
     {"Blocked": "bad", "Full Load: Can proceed": "ok", "CDC: Blocked": "bad"}),
    (Check.SOURCE_REACHABLE,
     {"Blocked": "bad", "Full Load: Blocked": "bad", "CDC: Blocked": "bad"}),
])
def test_a_blocked_migration_is_never_green(monkeypatch, failed, states) -> None:
    drawn = _states(monkeypatch, _prereq_ui)
    _prereq_ui._render_prereq_results(
        _PrereqUi(), MigrationMode.CDC,
        PrerequisiteReport.build(MigrationMode.CDC, [
            _result(check, Status.FAIL if check is failed else Status.PASS)
            for check in (Check.SOURCE_REACHABLE, Check.BINLOG_ROW_FORMAT)
        ]),
        combined=True,
    )
    assert {text: tone for text, tone in drawn.items() if text in states} == states
    assert not {text for text in drawn if re.search("proceed|Blocked", text)} - set(states)
    # The section of the failed check as well.
    assert drawn.get("1 failed") == ("bad" if failed else None)


def test_a_check_that_could_not_ask_the_source_is_not_called_not_applicable() -> None:
    ui = _PrereqUi()
    _prereq_ui._render_prereq_table(
        ui, [_result(Check.GTID_MODE, Status.SKIP, not_checked=True)]
    )
    assert ui.tables == [[("GTID_MODE", "Not checked")]]


@pytest.mark.parametrize("status, icon", [
    (Status.FAIL, "error"), (Status.WARN, "warning"), (Status.PASS, "check_circle"),
    # Nothing was found out: not green.
    (Status.INFO, "radio_button_unchecked"), (Status.SKIP, "radio_button_unchecked"),
])
def test_a_result_has_the_icon_of_its_state(status, icon) -> None:
    ui = _PrereqUi()
    _prereq_ui._render_prereq_table(ui, [_result(Check.GTID_MODE, status)])
    assert ui.rows[0]["status"]["icon"] == icon
    assert "props.row.status.icon" in ui.slots["body-cell-status"]


def _per_table_status(monkeypatch, pipe=None, **ops):
    run = _Run(pipe or _Pipeline(), monkeypatch).to(6).refresh_counts()
    run.state.cdc_applied_ops_by_table = ops
    run.row()
    return run.table_ui


def test_changes_are_told_apart_by_their_column_and_not_by_a_color(monkeypatch) -> None:
    ui = _per_table_status(
        monkeypatch, **{TABLE: {"inserts": 12345, "updates": 0, "deletes": 88}}
    )
    (row,) = ui.rows
    assert (row["ins"], row["upd"], row["del"]) == ("12,345", "0", "88")
    assert not {"body-cell-ins", "body-cell-upd", "body-cell-del"} & set(ui.slots)
    assert "blue" not in ui.text()
    # Not reported yet is not a 0.
    (row,) = _per_table_status(monkeypatch).rows
    assert (row["ins"], row["upd"], row["del"]) == ("—", "—", "—")


def test_the_states_of_the_cdc_list_have_an_icon_and_are_explained_below_it(monkeypatch) -> None:
    ui = _per_table_status(monkeypatch)
    (row,) = ui.rows
    assert (row["fl"]["text"], row["fl"]["icon"]) == ("Done", "check_circle")
    assert (row["consistency"]["text"], row["consistency"]["icon"]) == (
        "consistent", "check_circle",
    )
    # A cell reads only what its row has.
    for key, field in re.findall(r"props\.row\.(\w+)\.(\w+)", "".join(ui.slots.values())):
        assert row[key][field]
    shown = ui.text().split("\n")
    assert {words for words, _tone in _cdc_monitoring._CONSISTENCY_STATES.values()} <= set(shown)


@pytest.mark.parametrize("facts, state", [
    ({}, ("consistent", "check_circle")),
    ({"target": 400}, ("rows missing", "error")),
    ({"target": 400, "lag_s": 600}, ("replicating…", "warning")),
    ({"dropped": True}, ("data quarantined", "error")),
    # The counts are older than the last change that was applied.
    ({"freeze": 5}, ("refresh to check", "radio_button_unchecked")),
])
def test_missing_rows_look_like_a_problem_in_the_cdc_list(monkeypatch, facts, state) -> None:
    from datetime import datetime, timezone

    from dsql_migrator.core.models import DataErrorRecord

    pipe = _Pipeline(lag_s=facts.get("lag_s", 0.4), freeze=facts.get("freeze"))
    run = _Run(pipe, monkeypatch).to(1).refresh_counts().to(10)
    run.state.row_count_target[TABLE] = facts.get("target", 1000)
    if facts.get("dropped"):
        run.state.error_log.record("job", DataErrorRecord(
            table=TABLE, error_code="42703", message="undefined_column",
            occurred_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        ))
    run.row()
    (row,) = run.table_ui.rows
    assert (row["consistency"]["text"], row["consistency"]["icon"]) == state


def _states(monkeypatch, module) -> dict:
    """What ``module`` draws as a state from now on, by its words."""
    drawn: dict = {}
    monkeypatch.setattr(
        module, "render_state",
        lambda _ui, text, *, tone="neutral", **_k: drawn.update({text: tone}) or _Ui().label(text),
    )
    return drawn


@pytest.mark.parametrize("facts, state", [
    ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH, "tasks": RUN},
     ("Streaming", "ok")),
    # One of them runs without its task: no change arrives.
    ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH,
      "tasks": {SOURCE: "RUNNING", SINK: "FAILED"}}, ("Incomplete", "warning")),
    # The stack has connectors, and the account shows none.
    ({"kind": "start", "phase": "running", "running": []}, ("Not streaming", "bad")),
    # Listed, and nobody has read whether their tasks run.
    ({"kind": "start", "phase": "running", "names": BOTH, "running": BOTH},
     ("Not read yet", "neutral")),
    ({"kind": "start", "phase": "running", "names": [SOURCE], "running": [SOURCE]},
     ("Incomplete", "warning")),
    ({"phase": "infra", "running": []}, ("Infra ready", "neutral")),
    ({"phase": "unstable", "status": "DELETE_IN_PROGRESS"}, ("Deleting…", "active")),
])
def test_the_pipeline_card_is_green_only_when_it_streams(monkeypatch, facts, state) -> None:
    from tests.test_ui_data_migration import _RecordingUi

    drawn = _states(monkeypatch, _cdc_ui)
    _cdc_ui._render_cdc_start_action(_RecordingUi(), _state(**facts), _Jobs(), lambda: None)
    assert next(iter(drawn.items())) == state  # the card's own state is drawn first


@pytest.mark.parametrize("facts, state", [
    ({"usable": True}, {"Ready": "ok"}),
    ({}, {"Action needed": "warning"}),
    ({"waits_for_load": True}, {"Waits for the Full Load": "active"}),
    ({"usable": True, "locked": True}, {"Locked": "neutral"}),
])
def test_the_start_point_card_is_green_only_when_cdc_can_start(monkeypatch, facts, state) -> None:
    from dsql_migrator.core.cdc import CdcResumePoint
    from dsql_migrator.ui.data_migration import DataMigrationState

    drawn = _states(monkeypatch, _cdc_ui)
    facts = dict(facts)
    usable = facts.pop("usable", False)
    point = CdcResumePoint(binlog_file="bin.000007", binlog_position=4) if usable else None
    _cdc_ui._render_cdc_start_point_card(
        _Ui(), DataMigrationState(), lambda: None, wm_resume=point, wm_usable=usable,
        effective_resume=point, mode="auto", **facts,
    )
    assert drawn == state


def test_a_connector_whose_task_was_not_read_is_not_green(monkeypatch) -> None:
    from dsql_migrator.core.models import LoadKind, LoadStatusView

    drawn = _states(monkeypatch, _cdc_monitoring)
    view = LoadStatusView(kind=LoadKind.CDC, connector_states={SOURCE: "RUNNING"})
    _cdc_monitoring._render_cdc_pipeline_health(_Ui(), view, None, unread=[SOURCE])
    assert drawn == {"Running": "neutral"}
    _cdc_monitoring._render_cdc_pipeline_health(_Ui(), view, None)
    assert drawn == {"Running": "ok"}


@pytest.mark.parametrize("depth, state", [
    (0, {}),  # a count, and never a problem
    (1, {"1 quarantined": "warning"}),  # below the limit of the alarm, and missing all the same
    (49, {"49 quarantined": "warning"}),
    (50, {"50 quarantined": "warning"}),
    (5000, {"5000 quarantined": "bad"}),
])
def test_the_dead_letter_count_is_a_state_when_it_is_a_problem(monkeypatch, depth, state) -> None:
    from dsql_migrator.core.models import LoadKind, LoadStatusView
    from dsql_migrator.ui.data_migration import DataMigrationState

    drawn = _states(monkeypatch, _cdc_monitoring)
    ui = _Ui()
    _cdc_monitoring._render_cdc_dlq_panel(
        ui, DataMigrationState(), _Jobs(), LoadStatusView(kind=LoadKind.CDC, dlq_depth=depth)
    )
    assert drawn == state
    assert state or f"{depth} quarantined" in ui.text()


def test_a_cell_looks_like_a_state_of_the_page() -> None:
    for tone, (icon, color, text_class) in STATE_TONES.items():
        assert _state_cell.state_cell("Failed", tone) == {
            "text": "Failed", "icon": icon, "color": color, "text_class": text_class,
        }


@pytest.mark.parametrize("path", _PAGE, ids=lambda path: path.name)
def test_no_state_is_a_badge_and_no_text_is_blue(path) -> None:
    source = path.read_text("utf-8")
    assert not re.findall(r"ui\.badge\(|<q-badge", source)
    assert not re.findall(r"text-(?:sky|blue|primary)\b[^\"']*", source)
