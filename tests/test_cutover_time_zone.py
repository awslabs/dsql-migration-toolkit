# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.596 step 8: the Cut over block "Before you repoint: set the session time zone".

An Aurora DSQL session runs in UTC unless it sets another zone, and the Cut over runbook never
said so: an application that relies on the session's zone (NOW() written into a DATETIME
column) wrote UTC wall clocks after the repoint. Pinned here:

- the block shows only when Evaluation's report holds a ``SOURCE_TIME_ZONE`` item: not for a
  source in UTC, nor for a report from before Evaluation read the source's time zone, even
  when its settings name a zone;
- a zone an Aurora DSQL session can be set to gets the ``SET TIME ZONE`` the application runs
  on every new connection, on both paths, as a code-surface mono line; a fixed offset is
  written as an INTERVAL (as a string, '+09:00' is read as a POSIX zone, west of UTC);
- a PostgreSQL source whose roles have a TimeZone default of their own gets, under that
  statement, the sentence Evaluation's risk ends with (each role and its zone) and that such an
  application sets its role's zone instead (step 8 review: the block named only the database's
  zone, so an application connecting as such a role was told to set the wrong one);
- when Evaluation could not tell the zone (``SYSTEM`` by its abbreviation, a POSIX rule, an
  unread zone, a PostgreSQL source in UTC with a role of another zone), the item's risk word
  for word -- the zone and the roles it read -- and one fixed sentence, with no code line and
  never the item's recommendation, which points back to Schema Conversion (after the load an
  edited table is a Replace of the loaded rows); a MySQL source then gets one more fixed
  sentence: the DATETIME clock defaults the conversion wrote as UTC stay UTC whatever the
  session sets, and ``ALTER TABLE ... ALTER COLUMN ... SET DEFAULT`` changes them on Aurora
  DSQL (step 8 review);
- the block sits after "re-create triggers and routines" and before the rollback notice,
  leaves the numbered steps and the acknowledgement line as they were, and holds nothing.

No database, no AWS: the items come from the real assessor over an inventory's settings.
"""

from __future__ import annotations

import sys
import types

import pytest

from dsql_migrator.core.assessor import SOURCE_TIME_ZONE_RULE_ID, CompatibilityAssessor
from dsql_migrator.core.models import (
    ColumnDef,
    SourceConnectionConfig,
    SourceInventory,
    SourceType,
    StepStatus,
    TableDef,
    TargetConnectionConfig,
    TargetInventory,
    ValidationMode,
    ValidationReport,
)
from dsql_migrator.ui import cutover as uic
from dsql_migrator.ui.data_migration import MigrationType
from dsql_migrator.ui.design import CODE_SURFACE_CLASSES
from dsql_migrator.ui.evaluation import EvaluationResult, EvaluationStore
from dsql_migrator.ui.validation import _render_cutover_section

from tests.test_cutover_objects_ui import _Connector, _mysql_groups, _steps, _Ui
from tests.test_g127_cutover_identity_review import _item
from tests.test_ui_validation import _cutover_summary, _no_drift

_HEADER = "Before you repoint: set the session time zone"
_OBJECTS_HEADER = "Before you repoint: re-create triggers and routines"
_ROLLBACK = "Keep the source as your rollback anchor"
_ADVISORY = (
    "If the application's sessions run in a zone other than UTC, have the application run SET "
    "TIME ZONE 'Area/City' (that zone) on every new Aurora DSQL connection, and test it before "
    "you repoint."
)
_MYSQL_DEFAULTS = (
    "In that case those DATETIME clock defaults stay UTC whatever the session sets: change each "
    "on Aurora DSQL with ALTER TABLE ... ALTER COLUMN ... SET DEFAULT (now() AT TIME ZONE "
    "'Area/City'), which keeps the loaded rows."
)
_ROLES_ADVICE = (
    "Have such an application run SET TIME ZONE with its role's zone instead of the statement "
    "above."
)
_MY = SourceType.MYSQL
_PG = SourceType.POSTGRES
_TARGET = TargetConnectionConfig(cluster_endpoint="c.dsql.example", region="us-east-1")

# What Evaluation could not tell, one setting of each kind.
_MYSQL_SYSTEM = {"time_zone": "SYSTEM", "system_time_zone": "KST"}
_PG_POSIX_RULE = {"TimeZone": "EST5EDT,M3.2.0,M11.1.0"}
_PG_UTC_WITH_ROLE = {"TimeZone": "UTC", "TimeZone (ALTER ROLE app)": "Asia/Seoul"}
_ADVISORY_CASES = [(_MY, _MYSQL_SYSTEM), (_PG, _PG_POSIX_RULE), (_PG, _PG_UTC_WITH_ROLE)]
# A zone that can be set, with a role of a zone of its own.
_PG_SEOUL_WITH_ROLE = {"TimeZone": "Asia/Seoul", "TimeZone (ALTER ROLE app)": "UTC"}


def _table() -> TableDef:
    return TableDef(
        name="shop.orders",
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False)],
        primary_key=["id"],
    )


def _evaluation(settings: dict, source_type: SourceType = _MY, *, before_g149: bool = False):
    """An Evaluation result over ``settings``, its report from the real assessor;
    ``before_g149`` drops the time-zone item, as a report saved before Evaluation read the
    source's time zone has none."""
    inventory = SourceInventory(tables=[_table()], server_settings=settings)
    report = CompatibilityAssessor(source_type=source_type).assess(inventory)
    if before_g149:
        report = report.model_copy(update={
            "items": [i for i in report.items if i.rule_id != SOURCE_TIME_ZONE_RULE_ID]
        })
    return EvaluationResult(
        inventory=inventory, assessment=report, target_inventory=TargetInventory(schemas=[]),
        target_conflicts=[], source_type=source_type,
    )


def _store(settings: dict, source_type: SourceType = _MY, **kw) -> EvaluationStore:
    store = EvaluationStore()
    store.get_or_create("s1").set_result(_evaluation(settings, source_type, **kw))
    return store


def _session(source_type: SourceType = _MY):
    return types.SimpleNamespace(source_config=types.SimpleNamespace(source_type=source_type))


def _resolved(settings: dict, source_type: SourceType = _MY, **kw):
    return uic._cutover_session_time_zone(
        _store(settings, source_type, **kw), "s1", _session(source_type)
    )


def _section(session_time_zone=None, *, cdc_in_use=True, source_engine="MySQL", **kw) -> _Ui:
    ui = _Ui()
    _render_cutover_section(
        ui, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use, source_engine=source_engine,
        session_time_zone=session_time_zone, **kw,
    )
    return ui


def _block(ui: _Ui) -> "list[str]":
    """The block's texts: from its label to the rollback notice."""
    texts = ui.texts
    return texts[texts.index(_HEADER):texts.index(_ROLLBACK)]


def _mono(ui: _Ui) -> "list[str]":
    return [
        e.text
        for e in ui.kinds("label")
        if any("font-mono" in str(c) for c in e.classes_list)
    ]


# ---------------------------------------------------------------------------
# What the screen reads from Evaluation's report (pure)
# ---------------------------------------------------------------------------


def test_a_named_zone_gives_the_item_and_its_set_time_zone() -> None:
    item, zone, roles = _resolved({"time_zone": "Asia/Seoul"})
    assert item.rule_id == SOURCE_TIME_ZONE_RULE_ID
    assert zone.set_statement() == "SET TIME ZONE 'Asia/Seoul'"
    assert roles == ""
    item, zone, roles = _resolved({"TimeZone": "Asia/Seoul"}, _PG)
    assert item.rule_id == SOURCE_TIME_ZONE_RULE_ID
    assert zone.set_statement() == "SET TIME ZONE 'Asia/Seoul'"
    assert roles == ""


def test_a_postgresql_zone_with_a_role_of_its_own_gives_the_risks_role_sentence() -> None:
    item, zone, roles = _resolved(_PG_SEOUL_WITH_ROLE, _PG)
    assert zone.set_statement() == "SET TIME ZONE 'Asia/Seoul'"
    assert roles == (
        "Some roles have a TimeZone default of their own (ALTER ROLE app 'UTC'): an "
        "application that connects as one of them gets that zone instead."
    )
    # Evaluation's sentence word for word: the one the item's risk ends with.
    assert item.risk.endswith(" " + roles)


def test_a_fixed_offset_is_set_as_an_interval_never_as_a_zone_name() -> None:
    # As a string, '+09:00' is a POSIX zone name: nine hours WEST of UTC.
    for settings, source_type in (({"time_zone": "+09:00"}, _MY), ({"TimeZone": "<+09>-09"}, _PG)):
        _item_, zone, _roles = _resolved(settings, source_type)
        assert zone.set_statement() == "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE"
        assert zone.set_statement() != "SET TIME ZONE '+09:00'"


@pytest.mark.parametrize("source_type, settings", _ADVISORY_CASES)
def test_a_zone_evaluation_could_not_tell_gives_the_item_and_no_statement(
    source_type: SourceType, settings: dict
) -> None:
    item, zone, roles = _resolved(settings, source_type)
    assert item.rule_id == SOURCE_TIME_ZONE_RULE_ID and zone is None
    # The block shows the whole risk, roles included: nothing to add beside it.
    assert roles == ""


def test_no_item_no_block() -> None:
    # A source in UTC has no item.
    assert _resolved({"time_zone": "UTC"}) is None
    assert _resolved({"TimeZone": "UTC"}, _PG) is None
    # A report from before Evaluation read the time zone has none either, even with a zone in
    # its settings: the block follows Evaluation's finding, not the raw settings.
    assert _resolved({"time_zone": "Asia/Seoul"}, before_g149=True) is None
    assert _resolved({"TimeZone": "Asia/Seoul"}, _PG, before_g149=True) is None
    # No Evaluation report.
    assert uic._cutover_session_time_zone(None, "s1", _session()) is None
    assert uic._cutover_session_time_zone(EvaluationStore(), "s1", _session()) is None


# ---------------------------------------------------------------------------
# The block
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_a_named_zone_gives_its_set_time_zone_on_both_paths(cdc_in_use: bool) -> None:
    # FAILS WITHOUT THE FIX: the runbook never said an Aurora DSQL session runs in UTC.
    ui = _section(_resolved({"time_zone": "Asia/Seoul"}), cdc_in_use=cdc_in_use)
    assert _block(ui) == [
        _HEADER,
        "The source runs in time zone 'Asia/Seoul' (Evaluation's SOURCE_TIME_ZONE), and an "
        "Aurora DSQL session runs in UTC unless it sets another zone. If the application "
        "relies on the session's zone (NOW(), CURRENT_TIMESTAMP or CURDATE() written into a "
        "column without a time zone, or compared with one), have it run this on every new "
        "Aurora DSQL connection, and test it before you repoint:",
        "SET TIME ZONE 'Asia/Seoul';",
    ]
    # The statement is a mono line on the code surface, as every other "Before you repoint"
    # block on this screen.
    assert _mono(ui) == ["SET TIME ZONE 'Asia/Seoul';"]
    elements = ui.elements
    at = elements.index(ui.label_el("SET TIME ZONE 'Asia/Seoul';"))
    assert any(CODE_SURFACE_CLASSES in c for c in elements[at - 1].classes_list)


def test_a_postgresql_source_names_its_clock_functions() -> None:
    ui = _section(_resolved({"TimeZone": "Asia/Seoul"}, _PG), source_engine="PostgreSQL")
    (text,) = [t for t in _block(ui) if t.startswith("The source runs in time zone")]
    assert "(now() or CURRENT_DATE written into a column without a time zone, or compared " in (
        text
    )
    assert "NOW()" not in text
    # No role of a zone of its own: the statement ends the block.
    assert _block(ui)[1:] == [text, "SET TIME ZONE 'Asia/Seoul';"]


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_a_postgresql_role_of_a_zone_of_its_own_is_named_under_the_statement(
    cdc_in_use: bool,
) -> None:
    # FAILS WITHOUT THE FIX: the block gave only SET TIME ZONE 'Asia/Seoul', and an
    # application that connects as `app` (UTC on the source) was told to set Seoul's zone.
    ui = _section(
        _resolved(_PG_SEOUL_WITH_ROLE, _PG), cdc_in_use=cdc_in_use, source_engine="PostgreSQL"
    )
    block = _block(ui)
    assert block[2] == "SET TIME ZONE 'Asia/Seoul';"
    assert block[3] == (
        "Some roles have a TimeZone default of their own (ALTER ROLE app 'UTC'): an "
        "application that connects as one of them gets that zone instead. " + _ROLES_ADVICE
    )
    assert len(block) == 4
    # The statement is still the one mono line; the roles line is text.
    assert _mono(ui) == ["SET TIME ZONE 'Asia/Seoul';"]


def test_the_migration_users_own_zone_is_named_as_its_own() -> None:
    settings = {
        "TimeZone": "Asia/Seoul",
        "TimeZone (ALTER ROLE mig, the migration user)": "America/New_York",
    }
    block = _block(_section(_resolved(settings, _PG), source_engine="PostgreSQL"))
    assert block[2] == "SET TIME ZONE 'Asia/Seoul';"
    assert "(the migration user's ALTER ROLE mig 'America/New_York')" in block[3]
    assert "connects as one of them" in block[3] and block[3].endswith(_ROLES_ADVICE)


def test_a_fixed_offset_reads_as_utc_plus_and_is_set_as_an_interval() -> None:
    ui = _section(_resolved({"time_zone": "+09:00"}))
    block = _block(ui)
    assert block[1].startswith("The source runs in time zone UTC+09:00 (Evaluation's ")
    assert block[2] == "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE;"


@pytest.mark.parametrize("cdc_in_use", [True, False])
@pytest.mark.parametrize("source_type, settings", _ADVISORY_CASES)
def test_an_untold_zone_gives_the_finding_and_the_fixed_sentence_never_the_advice(
    source_type: SourceType, settings: dict, cdc_in_use: bool
) -> None:
    # FAILS IF THE RECOMMENDATION IS RENDERED: each says to edit the clock defaults "in Schema
    # Conversion", which after the load is a Replace of the loaded rows (refused under CDC).
    resolved = _resolved(settings, source_type)
    item = resolved[0]
    engine = "PostgreSQL" if source_type is _PG else "MySQL"
    ui = _section(resolved, cdc_in_use=cdc_in_use, source_engine=engine)
    # A MySQL source's DATETIME clock defaults were written as UTC: one more fixed sentence.
    tail = [_MYSQL_DEFAULTS] if source_type is _MY else []
    assert _block(ui) == [_HEADER, item.risk, _ADVISORY, *tail]
    assert "in Schema Conversion" in item.recommendation  # not a vacuous check
    assert item.recommendation not in ui.texts
    assert not [text for text in ui.texts if "in Schema Conversion" in text]
    # Text only: no statement line.
    assert _mono(ui) == []


def test_the_fixed_sentence() -> None:
    assert uic._TIME_ZONE_ADVISORY == _ADVISORY
    assert uic._TIME_ZONE_MYSQL_DEFAULTS == _MYSQL_DEFAULTS
    assert uic._TIME_ZONE_ROLES == _ROLES_ADVICE


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_a_mysql_source_in_an_untold_zone_is_told_how_to_change_its_utc_clock_defaults(
    cdc_in_use: bool,
) -> None:
    # FAILS WITHOUT THE FIX: SET TIME ZONE was the only remedy, and an operator who set the
    # source's zone got the application's NOW() in it while every row that took a DATETIME
    # clock default got UTC -- two zones in one column.
    resolved = _resolved(_MYSQL_SYSTEM)
    item = resolved[0]
    # The risk says what the conversion wrote; the sentence says how to change it after the
    # load (a SET DEFAULT on Aurora DSQL, not a Replace in Schema Conversion).
    assert "a DATETIME column's clock default becomes DEFAULT (now() AT TIME ZONE 'UTC')" in (
        item.risk
    )
    block = _block(_section(resolved, cdc_in_use=cdc_in_use))
    assert block == [_HEADER, item.risk, _ADVISORY, _MYSQL_DEFAULTS]
    assert "in Schema Conversion" not in _MYSQL_DEFAULTS


def test_a_mysql_source_in_a_zone_it_cannot_write_gets_the_same_sentence() -> None:
    # The other MySQL advisory risk (a time_zone that is no zone name or fixed offset).
    resolved = _resolved({"time_zone": "EST5EDT,M3.2.0,M11.1.0"})
    assert resolved is not None and resolved[1] is None
    assert _block(_section(resolved))[-1] == _MYSQL_DEFAULTS


@pytest.mark.parametrize("settings", [_PG_POSIX_RULE, _PG_UTC_WITH_ROLE])
def test_a_postgresql_source_in_an_untold_zone_gets_no_clock_default_sentence(
    settings: dict,
) -> None:
    # Its clock defaults are carried as written and follow the session's zone.
    resolved = _resolved(settings, _PG)
    block = _block(_section(resolved, source_engine="PostgreSQL"))
    assert block == [_HEADER, resolved[0].risk, _ADVISORY]
    assert not [text for text in block if "SET DEFAULT" in text]


def test_a_named_zone_gets_no_clock_default_sentence() -> None:
    # The conversion wrote the source's zone into the defaults: nothing to change.
    block = _block(_section(_resolved({"time_zone": "Asia/Seoul"})))
    assert not [text for text in block if "SET DEFAULT" in text]


def test_a_postgresql_source_in_utc_with_a_role_of_its_own_names_the_role_and_its_zone() -> None:
    block = _block(_section(_resolved(_PG_UTC_WITH_ROLE, _PG), source_engine="PostgreSQL"))
    (risk,) = [text for text in block if text.startswith("The source's default time zone is UTC")]
    assert "ALTER ROLE app 'Asia/Seoul'" in risk
    assert "an application that connects as one of them gets that zone instead" in risk


def test_a_mysql_source_in_the_servers_zone_says_what_it_read() -> None:
    block = _block(_section(_resolved(_MYSQL_SYSTEM)))
    assert block[1].startswith(
        "The source runs in the server's own time zone (time_zone 'SYSTEM', system_time_zone "
        "'KST'), which MySQL reports by its abbreviation"
    )


@pytest.mark.parametrize("cdc_in_use", [True, False])
def test_none_leaves_the_screen_unchanged(cdc_in_use: bool) -> None:
    plain = _Ui()
    _render_cutover_section(plain, _cutover_summary(), _no_drift(), cdc_in_use=cdc_in_use)
    assert _section(None, cdc_in_use=cdc_in_use).texts == plain.texts
    assert "TIME ZONE" not in plain.body()


@pytest.mark.parametrize("cdc_in_use, numbers", [(True, 6), (False, 5)])
def test_the_block_follows_the_triggers_block_and_precedes_the_rollback_notice(
    cdc_in_use: bool, numbers: int
) -> None:
    ui = _section(
        _resolved({"time_zone": "Asia/Seoul"}),
        cdc_in_use=cdc_in_use,
        source_objects=_mysql_groups(),
        standalone_sequences=["public.orders_seq"],
    )
    assert _steps(ui, cdc_in_use) == [str(n) for n in range(1, numbers + 1)]
    body = ui.body()
    standalone = "Before you repoint: move standalone sequences past the source"
    assert body.index(standalone) < body.index(_OBJECTS_HEADER) < body.index(_HEADER)
    assert body.index(_HEADER) < body.index(_ROLLBACK)


# ---------------------------------------------------------------------------
# The screen
# ---------------------------------------------------------------------------


def _screen(monkeypatch, *, evaluation, source_type=_MY,
            mtype=MigrationType.FULL_LOAD_AND_CDC, logged=None):
    from dsql_migrator.core import target_connection
    from dsql_migrator.ui import validation as uiv
    from dsql_migrator.ui.schema_conversion import SchemaConversionStore
    from dsql_migrator.ui.session import SessionStore
    from dsql_migrator.ui.workflow import WorkflowStep, with_status

    ui = _Ui()
    fake = types.ModuleType("nicegui")
    fake.ui = ui  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nicegui", fake)
    _Connector.built = []
    monkeypatch.setattr(target_connection, "DsqlConnector", _Connector)
    if logged is not None:
        monkeypatch.setattr(uic, "log_activity", lambda *a, **k: logged.append((a, k)))
    sessions = SessionStore()
    session = sessions.get_or_create("s1")
    session.set_source(
        SourceConnectionConfig(host="h", database="d", source_type=source_type), None
    )
    session.set_target(_TARGET)
    session.set_migration_type(mtype)
    session.set_workflow(with_status(session.workflow, WorkflowStep.FULL_LOAD, StepStatus.DONE))
    session.set_workflow(with_status(session.workflow, WorkflowStep.VALIDATION, StepStatus.DONE))
    evals = EvaluationStore()
    evals.get_or_create("s1").set_result(evaluation)
    conversions = SchemaConversionStore()
    conversions.get_or_create("s1")
    vstore = uiv.ValidationStore()
    content, runner = uiv.build_cutover_screen(
        sessions, "s1", validation_store=vstore, eval_store=evals, conversion_store=conversions,
    )
    vstore.get_or_create("s1").set_result(ValidationReport.build(
        mode=ValidationMode.CHECKSUM, items=[_item("shop.orders", 1)],
    ))

    def render():
        ui.elements.clear()
        content(render)
        return ui

    return render, runner


@pytest.mark.parametrize("mtype", [MigrationType.FULL_LOAD_AND_CDC, MigrationType.FULL_LOAD_ONLY])
def test_the_screen_gives_the_set_time_zone_evaluation_reported(monkeypatch, mtype) -> None:
    # FAILS WITHOUT THE WIRING: the screen passing Evaluation's item to the runbook.
    render, _runner = _screen(
        monkeypatch, evaluation=_evaluation({"time_zone": "Asia/Seoul"}), mtype=mtype
    )
    texts = render().texts
    assert _HEADER in texts and "SET TIME ZONE 'Asia/Seoul';" in texts
    assert texts.index(_HEADER) < texts.index(_ROLLBACK)
    assert _Connector.built == []  # text only: nothing read


def test_the_screen_resolves_a_postgresql_sessions_zone_as_postgresql(monkeypatch) -> None:
    render, _runner = _screen(
        monkeypatch, evaluation=_evaluation({"TimeZone": "<+09>-09"}, _PG), source_type=_PG
    )
    texts = render().texts
    assert "SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE;" in texts
    assert any(
        text.startswith("The source runs in time zone UTC+09:00")
        and "now() or CURRENT_DATE" in text
        for text in texts
    )


def test_the_screen_shows_no_block_for_a_report_without_the_item(monkeypatch) -> None:
    for evaluation in (
        _evaluation({"time_zone": "UTC"}),
        _evaluation({"time_zone": "Asia/Seoul"}, before_g149=True),
    ):
        render, _runner = _screen(monkeypatch, evaluation=evaluation)
        texts = render().texts
        assert _ROLLBACK in texts and _HEADER not in texts
        assert not [text for text in texts if "SET TIME ZONE" in text]


def _ack(logged) -> str:
    (detail,) = [k["detail"] for a, k in logged if a[1] == "cut over acknowledged"]
    return detail


def test_the_block_adds_nothing_to_the_ack_line_and_holds_nothing(monkeypatch) -> None:
    details, finish = [], []
    for settings in ({"time_zone": "UTC"}, {"time_zone": "Asia/Seoul"}):
        logged: list = []
        render, runner = _screen(monkeypatch, evaluation=_evaluation(settings), logged=logged)
        ui = render()
        finish.append([button.disabled for button in ui.buttons("I've cut over to DSQL")])
        runner()
        details.append(_ack(logged))
    assert details[0] == details[1]
    assert "time zone" not in details[1].lower()
    assert finish[0] == finish[1] and finish[1]
