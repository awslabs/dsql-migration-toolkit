"""Sink plugin v59: a 22001 / 22003 dead letter names the column that cannot hold its value.

Aurora DSQL's 22003 ("numeric field overflow", "integer out of range") and 22001 ("value too
long for type character varying(n)") name no column. Since v59 the CDC sink appends the Full
Load's column note (core.value_range ``unfit_column_note``) right after the server's message,
before ``" | pk:"``; the schema-drift banner reads it so it lists the column and its type.
These tests pin the reader (only that place, only those SQLSTATEs), the summary and banner,
the Java side's reason assembly the reader relies on, the v59 bump, and the older-plugin
notice, which is info-tone for a v58 stack (v59 changed only dead-letter text).
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from dsql_migrator.core import cdc, s3_provision
from dsql_migrator.core.cdc_dlq import parse_dlq_log_message, value_fit_columns_from_reason
from dsql_migrator.core.value_range import unfit_column_note, unfit_columns_from_reason

ROOT = Path(__file__).resolve().parent.parent
_JAVA = ROOT / "connectors" / "dsql-sink" / "src" / "main" / "java" / "dev" / "dsqlmigrator"
_SINK_TASK = _JAVA / "connect" / "DsqlSinkTask.java"
_VALUE_RANGE = _JAVA / "connect" / "ValueRange.java"
_VALUE_FIT = _JAVA / "connect" / "ValueFit.java"

_SQL = ' | sql: UPDATE "shop"."orders" SET "amount" = ?, "code" = ? WHERE "id" = ?'


def _line(reason: str, offset: int = 7, table: str = "orders") -> str:
    """A WARN line as the v59 sink logs it (logger suffix included)."""
    return (
        f"Quarantined record to DLQ (topic=dsqlcdc.shop.{table}, partition=0, "
        f"offset={offset}): {reason} (dev.dsqlmigrator.connect.DsqlSinkTask:2546)"
    )


def _named(reason: str) -> "tuple[str, ...]":
    record = parse_dlq_log_message(_line(reason))
    assert record is not None
    return value_fit_columns_from_reason(record.message)


# ---------------------------------------------------------------------------
# 1. The reader
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        (
            'sqlstate=22003 numeric field overflow [column: "amount" numeric(18,6)] '
            "| pk: id=7 | op: u" + _SQL,
            ("amount numeric(18,6)",),
        ),
        (
            "sqlstate=22003 integer out of range "
            '[columns: "qty" integer, "amount" numeric(10,2)] | pk: id=7 | op: c' + _SQL,
            ("qty integer", "amount numeric(10,2)"),
        ),
        (
            "sqlstate=22001 value too long for type character varying(5) "
            '[column: "code" character varying(5)] | pk: id=7 | op: u' + _SQL,
            ("code character varying(5)",),
        ),
        (
            "sqlstate=22001 value too long for type character(3) "
            '[column: "we""ird, [x]" character(3)] | pk: id=7 | op: c',
            ('we"ird, [x] character(3)',),
        ),
        # No " | pk:" section at all (a record with no key to show).
        ('sqlstate=22003 numeric field overflow [column: "amount" numeric(18,6)]',
         ("amount numeric(18,6)",)),
    ],
)
def test_a_v59_dead_letter_names_each_column_and_its_type(reason, expected) -> None:
    assert _named(reason) == expected


def test_the_sinks_own_value_fit_refusal_is_read_as_before() -> None:
    reason = (
        "Value does not fit target column 'amount' of type numeric(10,2): a number with more "
        "than 2 decimal places would be rounded. Not applied and never retried: the Aurora "
        "DSQL column needs a type that holds the source values. | pk: id=7 | op: u"
    )
    assert _named(reason) == ("amount numeric(10,2)",)


@pytest.mark.parametrize(
    "reason",
    [
        # An older sink (or an unreadable catalog): DSQL's words only, no guess.
        "sqlstate=22003 numeric field overflow | pk: id=7 | op: u" + _SQL,
        # A note-shaped text in the primary key, or in the SQL template.
        'sqlstate=22003 numeric field overflow | pk: k=[column: "x" integer] | op: u',
        'sqlstate=22003 numeric field overflow | pk: id=7 | op: u | sql: INSERT INTO "t" '
        '("a") VALUES (?) [column: "a" integer]',
        # Another SQLSTATE's message, even one shaped like the note.
        'sqlstate=22P02 invalid input syntax for type integer: "x" [column: "id" integer] '
        "| pk: id=7 | op: c",
        'sqlstate=23505 duplicate key [column: "id" integer] | pk: id=7 | op: c',
        # The note-shaped server text the sink defused, and a note that does not end the
        # server's section.
        'sqlstate=22003 numeric field overflow (column: "a" integer) | pk: id=7 | op: u',
        'sqlstate=22003 numeric field overflow [column: "a" integer] tail | pk: id=7 | op: u',
        # No SQLSTATE tag at all.
        'numeric field overflow [column: "a" integer] | pk: id=7 | op: u',
    ],
)
def test_a_note_anywhere_else_is_never_read(reason) -> None:
    assert _named(reason) == ()


def test_the_reader_tolerates_nothing_to_read() -> None:
    for message in (None, "", "DLQ offset=1: sqlstate=22003"):
        assert value_fit_columns_from_reason(message) == ()


def test_the_note_round_trips_through_the_shared_parser() -> None:
    pairs = [("amount", "numeric(18,6)"), ('a "b"', "character varying(40)")]
    note = unfit_column_note(pairs)
    assert note == ' [columns: "amount" numeric(18,6), "a ""b""" character varying(40)]'
    assert unfit_columns_from_reason("numeric field overflow" + note) == tuple(pairs)
    # Each column once, in order, across "; "-joined reasons.
    joined = f'x [column: "amount" numeric(18,6)]; y{note}'
    assert unfit_columns_from_reason(joined) == tuple(pairs)
    assert unfit_columns_from_reason("numeric field overflow") == ()


# ---------------------------------------------------------------------------
# 2. The schema-drift summary and banner
# ---------------------------------------------------------------------------


def _summary(monkeypatch, reasons) -> dict:
    from dsql_migrator.ui.data_migration import _cdc_status

    records = [parse_dlq_log_message(_line(r, offset=i)) for i, r in enumerate(reasons)]
    monkeypatch.setattr(_cdc_status, "cdc_dlq_records", lambda _state, _key: records)
    return {
        (g.table, g.kind): g
        for g in _cdc_status.cdc_schema_drift_summary(SimpleNamespace(), "k")
    }


def test_the_summary_lists_every_column_the_notes_name_once_and_capped(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _cdc_status

    groups = _summary(monkeypatch, [
        'sqlstate=22003 integer out of range [columns: "qty" integer, "amount" numeric(18,6)] '
        "| pk: id=1 | op: c",
        'sqlstate=22003 numeric field overflow [column: "amount" numeric(18,6)] | pk: id=2',
        "sqlstate=22001 value too long for type character varying(5) "
        '[column: "code" character varying(5)] | pk: id=3 | op: u',
        "sqlstate=22003 numeric field overflow | pk: id=4",  # an older sink: no column
    ])
    fit = groups[("shop.orders", "value-does-not-fit")]
    assert fit.count == 4
    assert fit.codes == ["22001", "22003"]
    assert fit.columns == ["qty integer", "amount numeric(18,6)", "code character varying(5)"]

    many = ", ".join(f'"c{i}" integer' for i in range(9))
    groups = _summary(monkeypatch, [f"sqlstate=22003 integer out of range [columns: {many}]"])
    fit = groups[("shop.orders", "value-does-not-fit")]
    limit = _cdc_status._VALUE_FIT_COLUMN_LIMIT
    assert fit.columns == [f"c{i} integer" for i in range(limit)]


def test_the_banner_lists_the_column_and_its_type(monkeypatch) -> None:
    from dsql_migrator.ui.data_migration import _cdc_monitoring as cm
    from dsql_migrator.ui.data_migration._models import MigrationType
    from tests.test_cdc_dlq import _BannerUi

    groups = _summary(monkeypatch, [
        'sqlstate=22003 numeric field overflow [column: "amount" numeric(18,6)] '
        "| pk: id=7 | op: u",
    ])
    ui = _BannerUi()
    cm._render_cdc_schema_drift_banner(
        ui, SimpleNamespace(schema_drift=list(groups.values())), session=None,
        migration_type=MigrationType.FULL_LOAD_AND_CDC, migration_state=None,
    )
    blob = " ".join(ui.texts)
    assert "Rows set aside: a value does not fit its Aurora DSQL column" in blob
    assert "amount numeric(18,6)" in blob
    assert "SQLSTATE 22003" in blob


# ---------------------------------------------------------------------------
# 3. The Java side the reader relies on
# ---------------------------------------------------------------------------


def test_the_sink_appends_the_note_after_the_server_message_and_before_the_key() -> None:
    src = _SINK_TASK.read_text(encoding="utf-8")
    defuse = src.index("String message = ValueRange.defuse(safeCauseMessage(cause));")
    limit = src.index("message += valueLimitNote(event, state, message);", defuse)
    note = src.index("message += unfitColumnNote(event, state);", limit)
    reason = src.index('message + pk + op + " | sql: " + sql', note)
    assert defuse < limit < note < reason
    # The column types are read on the dead-letter path only: one call site, in the note.
    assert src.count("columnRanges(event.table())") == 1
    assert src.count("prepareStatement(ValueRange.CATALOG_SQL)") == 1


def test_the_java_note_and_defuse_match_the_python_ones() -> None:
    src = _VALUE_RANGE.read_text(encoding="utf-8")
    assert '" [column: " : " [columns: "' in src
    assert 'Pattern.compile("\\\\[(columns?): ")' in src
    assert '.replaceAll("($1: ")' in src
    assert "character_maximum_length" in src
    # The steady-state value-fit read is unchanged.
    fit = _VALUE_FIT.read_text(encoding="utf-8")
    assert "character_maximum_length" not in fit


# ---------------------------------------------------------------------------
# 4. The bump and the older-plugin notice
# ---------------------------------------------------------------------------


def test_the_bundled_sink_plugin_is_v59_with_its_history_note() -> None:
    assert s3_provision.PLUGIN_VERSION == "v59"
    src = (ROOT / "src" / "dsql_migrator" / "core" / "s3_provision.py").read_text("utf-8")
    note = src.split("# v59 (the column a 22001 / 22003 refused):", 1)[1]
    note = note.split('PLUGIN_VERSION = "v59"', 1)[0]
    for fact in ("No config key, template property or Start CDC change",
                 "once per table per 10", "fails open", "a stack deployed with v58 streams",
                 "picking up v59 is optional and needs Delete + Deploy CDC"):
        assert fact in " ".join(line.lstrip("# ") for line in note.splitlines()), fact
    assert cdc.plugin_writes_as_bundled("v58")
    assert cdc.plugin_writes_as_bundled("v59")
    for version in ("v57", "v9", None, "", "latest"):
        assert not cdc.plugin_writes_as_bundled(version), version


def _advisories(monkeypatch, deployed: str) -> list:
    from dsql_migrator.ui.data_migration import DataMigrationState
    from tests.test_g128_deploy_review import _card

    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_plugin_version(deployed)
    return _card(state, monkeypatch)


def test_a_v58_stack_gets_an_info_notice_that_says_no_action_is_needed(monkeypatch) -> None:
    (hit,) = _advisories(monkeypatch, "v58")
    assert hit["tone"] == "info"
    assert hit["header"] == "This CDC infrastructure runs an older sink plugin"
    body = hit["body"]
    assert body.startswith(
        "It was deployed with sink plugin v58, and this version of the tool bundles v59. "
        "No action is needed"
    )
    assert "names the column" in body
    assert "Delete CDC infrastructure and deploy it again, which registers v59" in body
    assert "starts again from its start point" in body
    assert "do not reach this pipeline" not in body and "inet" not in body


def test_an_older_stack_still_gets_the_warning(monkeypatch) -> None:
    (hit,) = _advisories(monkeypatch, "v57")
    assert hit["tone"] == "warning"
    assert "do not reach this pipeline" in hit["body"] and "inet" in hit["body"]
    assert "No action is needed" not in hit["body"]
    # The bundled version itself: nothing to say.
    assert _advisories(monkeypatch, "v59") == []
