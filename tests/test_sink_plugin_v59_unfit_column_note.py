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
from tests.test_sink_plugin_v60 import _bundled_v60  # noqa: F401 - a fixture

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


_TIME_REFUSAL = (
    "Value does not fit target column 'dur' of type time: a time outside "
    "00:00:00..24:00:00 is a duration, which a time-of-day column cannot hold (remap the "
    "column to interval at Schema Conversion, as for Full Load). Not applied and never "
    "retried: the Aurora DSQL column needs a type that holds the source values. | pk: id=1 "
    "| op: c/r"
)


def test_a_note_beside_the_sinks_time_refusal_keeps_the_time_explanation(monkeypatch) -> None:
    """FAILS WITHOUT THE FIX: the note's names joined the ones the "is every column a time
    column" check reads, so a MySQL group that mixed the sink's TIME-duration refusal with an
    Aurora DSQL 22003 lost the TIME explanation and gained TINYINT(1) advice. That check is
    about the sink's own refusals; the banner still lists every column."""
    from dsql_migrator.ui.data_migration import _cdc_drift_fix as fix
    from dsql_migrator.ui.data_migration._models import MigrationType

    note = 'sqlstate=22003 numeric field overflow [column: "amount" numeric(10,2)] | pk: id=2'
    for reasons in ([_TIME_REFUSAL, note + " | op: c/r"], [note + " | op: c/r", _TIME_REFUSAL]):
        groups = _summary(monkeypatch, reasons)
        fit = groups[("shop.orders", "value-does-not-fit")]
        assert sorted(fit.columns) == ["amount numeric(10,2)", "dur time"]
        assert fit.codes == ["22003", "VALUE_DOES_NOT_FIT"]
        why = fix._drift_why(fit, is_pg=False)
        assert why == fix._VALUE_FIT_TIME_WHY + fix._VALUE_FIT_SERVER_ALSO
        assert not fix._value_fit_remap([fit])
        runbook = fix._value_fit_runbook(
            MigrationType.FULL_LOAD_AND_CDC, "shop.orders", remap=fix._value_fit_remap([fit])
        )
        assert "TINYINT(1)" not in runbook
        assert fit.sink_columns == ["dur time"]

    # As before v59: the sink's TIME refusal beside a 22003 that names no column.
    old = _summary(monkeypatch, [_TIME_REFUSAL, "sqlstate=22003 numeric field overflow"])
    fit = old[("shop.orders", "value-does-not-fit")]
    assert fit.columns == fit.sink_columns == ["dur time"]
    assert fix._drift_why(fit, is_pg=False) == fix._VALUE_FIT_TIME_WHY + fix._VALUE_FIT_SERVER_ALSO

    # A sink refusal of another kind beside the TIME one still gets the general explanation.
    other = (
        "Value does not fit target column 'qty' of type integer: a number with a fractional "
        "part would be rounded to a whole number. Not applied and never retried: the Aurora "
        "DSQL column needs a type that holds the source values. | pk: id=3 | op: c/r"
    )
    mixed = _summary(monkeypatch, [_TIME_REFUSAL, note, other])
    fit = mixed[("shop.orders", "value-does-not-fit")]
    assert fit.sink_columns == ["dur time", "qty integer"]
    assert not fix._drift_why(fit, is_pg=False).startswith(fix._VALUE_FIT_TIME_WHY)
    assert fix._value_fit_remap([fit])

    # Six names from notes first do not crowd out the sink's own refusal: it is listed first.
    many = ", ".join(f'"c{i}" integer' for i in range(6))
    crowded = _summary(
        monkeypatch, [f"sqlstate=22003 integer out of range [columns: {many}]", _TIME_REFUSAL]
    )
    fit = crowded[("shop.orders", "value-does-not-fit")]
    assert fit.columns == ["dur time"] + [f"c{i} integer" for i in range(5)]
    assert fit.sink_columns == ["dur time"]
    assert fix._drift_why(fit, is_pg=False) == fix._VALUE_FIT_TIME_WHY + fix._VALUE_FIT_SERVER_ALSO


def test_a_postgresql_interval_refused_for_a_time_column_gets_the_time_explanation(
    monkeypatch,
) -> None:
    """FAILS WITHOUT THE FIX: a PostgreSQL group showed the boolean and fraction reason. An
    interval column edited to time meets the same refusal as a MySQL TIME duration."""
    from dsql_migrator.ui.data_migration import _cdc_drift_fix as fix

    fit = _summary(monkeypatch, [_TIME_REFUSAL])[("shop.orders", "value-does-not-fit")]
    assert fix._drift_why(fit, is_pg=True) == fix._VALUE_FIT_TIME_WHY


_TIME6_REFUSAL = _TIME_REFUSAL.replace("'dur' of type time:", "'d' of type time(6):")


def test_the_banner_lists_the_sinks_time_refusal_after_six_note_columns(monkeypatch) -> None:
    """FAILS WITHOUT THE FIX: the banner's list held the notes' names and the sink's own
    refusals first come first served under one cap of six, while the "why" is chosen by the
    sink's alone. Six note columns before a TIME refusal pushed the TIME column out, so the
    banner said to give "the column" the interval type and listed only integer columns. The
    sink's names are listed first, the notes' fill the rest, each once, at most six."""
    from dsql_migrator.ui.data_migration import _cdc_drift_fix as fix
    from dsql_migrator.ui.data_migration import _cdc_monitoring as cm
    from dsql_migrator.ui.data_migration import _cdc_status
    from dsql_migrator.ui.data_migration._models import MigrationType
    from tests.test_cdc_dlq import _BannerUi

    limit = _cdc_status._VALUE_FIT_COLUMN_LIMIT
    reasons = [
        f'sqlstate=22003 integer out of range [column: "n{i}" integer] | pk: id={i} | op: c'
        for i in range(limit)
    ]
    # A note naming the TIME column too, and the TIME refusal twice: each name once.
    reasons.append(
        'sqlstate=22003 integer out of range [columns: "n0" integer, "d" time(6)] | pk: id=8'
    )
    reasons += [_TIME6_REFUSAL, _TIME6_REFUSAL]
    groups = _summary(monkeypatch, reasons)
    fit = groups[("shop.orders", "value-does-not-fit")]
    assert fit.sink_columns == ["d time(6)"]
    assert fit.columns == ["d time(6)"] + [f"n{i} integer" for i in range(limit - 1)]
    why = fix._drift_why(fit, is_pg=False)
    assert why == fix._VALUE_FIT_TIME_WHY + fix._VALUE_FIT_SERVER_ALSO

    ui = _BannerUi()
    cm._render_cdc_schema_drift_banner(
        ui, SimpleNamespace(schema_drift=list(groups.values())), session=None,
        migration_type=MigrationType.FULL_LOAD_AND_CDC, migration_state=None,
    )
    line = next(t for t in ui.texts if t.startswith("shop.orders: "))
    assert "give the column the interval type" in line
    assert "(d time(6), n0 integer, " in line
    assert "n5 integer" not in line

    # The sink's own refusals fill every slot: no note name is listed.
    others = [
        _TIME_REFUSAL.replace("'dur' of type time:", f"'t{i}' of type time:")
        for i in range(limit + 1)
    ]
    full = _summary(monkeypatch, reasons[:limit] + others)
    fit = full[("shop.orders", "value-does-not-fit")]
    assert fit.columns == fit.sink_columns == [f"t{i} time" for i in range(limit)]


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


def test_the_sink_names_at_most_the_columns_the_banner_shows() -> None:
    """A note naming every column could push its own closing ``]`` and ``" | pk:"`` past the
    2,000 characters the control plane keeps (46 varchar columns with 15-character names did),
    and the banner then named none: the sink names the first six, the banner's own cap."""
    from dsql_migrator.ui.data_migration import _cdc_status

    src = _SINK_TASK.read_text(encoding="utf-8")
    limit = _cdc_status._VALUE_FIT_COLUMN_LIMIT
    assert f"static final int UNFIT_NOTE_MAX_COLUMNS = {limit};" in src
    body = src.split("String unfitColumnNote(ChangeEvent event, String sqlState) {", 1)[1]
    body = body.split("\n  }\n", 1)[0]
    # A column the note cannot carry is left out BEFORE the cap, so it takes no one's place.
    judged = body.index("ValueRange.unfitColumns(")
    assert judged < body.index("indexOf('|') < 0") < body.index(".limit(UNFIT_NOTE_MAX_COLUMNS)")


def test_the_longest_note_the_sink_writes_keeps_the_key_in_the_kept_window() -> None:
    from dsql_migrator.core.cdc_dlq import _MAX_MESSAGE_LEN
    from dsql_migrator.ui.data_migration import _cdc_status

    # Six 63-byte names of double quotes (each doubled when quoted), the longest varchar type
    # and the longest server message for it, at the largest offset.
    limit = _cdc_status._VALUE_FIT_COLUMN_LIMIT
    pairs = [('"' * 62 + str(i), "character varying(10485760)") for i in range(limit)]
    reason = (
        "sqlstate=22001 value too long for type character varying(10485760)"
        + unfit_column_note(pairs)
        + " | pk: id=9223372036854775807 | op: c/r"
        + _SQL
    )
    record = parse_dlq_log_message(_line(reason, offset=2**63 - 1))
    assert record is not None
    assert len(record.message) < _MAX_MESSAGE_LEN
    assert " | pk: id=9223372036854775807 | op: c/r" in record.message
    assert value_fit_columns_from_reason(record.message) == tuple(
        f"{name} {type_sql}" for name, type_sql in pairs
    )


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


def test_the_v59_history_note() -> None:
    # v60 (inet held as text) moved past it: tests/test_sink_plugin_v60.py.
    src = (ROOT / "src" / "dsql_migrator" / "core" / "s3_provision.py").read_text("utf-8")
    note = src.split("# v59 (the column a 22001 / 22003 refused):", 1)[1]
    note = note.split("# v60 (", 1)[0]
    for fact in ("No config key, template property or Start CDC change",
                 "once per table per 30 s", "the first six", "fails open", "a stack deployed with v58 streams",
                 "picking up v59 is optional and needs Delete + Deploy CDC"):
        assert fact in " ".join(line.lstrip("# ") for line in note.splitlines()), fact
    assert cdc.dead_letter_changes_since("v58", "v59")  # only dead-letter text
    for version in ("v57", "v9", None, "", "latest"):
        assert not cdc.plugin_writes_as_bundled(version), version


def _advisories(monkeypatch, deployed: str) -> list:
    from dsql_migrator.ui.data_migration import DataMigrationState
    from tests.test_g128_deploy_review import _card

    state = DataMigrationState()
    state.set_cdc_stack_phase("infra", status="CREATE_COMPLETE")
    state.set_cdc_deployed_plugin_version(deployed)
    return _card(state, monkeypatch)


def test_a_v58_stack_gets_an_info_notice_that_says_no_action_is_needed(
    monkeypatch, _bundled_v60
) -> None:
    (hit,) = _advisories(monkeypatch, "v58")
    assert hit["tone"] == "info"
    assert hit["header"] == "This CDC infrastructure runs older CDC plugins"
    body = hit["body"]
    assert body.startswith(
        "It was deployed with CDC plugins v58, and this version of the tool bundles v60. "
        "No action is needed"
    )
    assert "names the column" in body
    assert "Delete CDC infrastructure and deploy it again, which registers v60" in body
    assert "starts again from its start point" in body
    assert "do not reach this pipeline" not in body and "inet" not in body


def test_an_older_stack_still_gets_the_warning(
    monkeypatch, _bundled_v60
) -> None:
    (hit,) = _advisories(monkeypatch, "v57")
    assert hit["tone"] == "warning"
    assert "do not reach this pipeline" in hit["body"] and "inet" in hit["body"]
    assert "No action is needed" not in hit["body"]
    # The bundled version itself: nothing to say.
    assert _advisories(monkeypatch, "v60") == []


_V58_INFO_BODY = (
    "It was deployed with CDC plugins v58, and this version of the tool bundles v60. No action "
    "is needed: this pipeline writes every change the same way on v58, and the changes "
    "since then only add detail to dead-letter reasons (a dead letter for a value its Aurora "
    "DSQL column cannot hold names the column; a dead letter for a row with both an "
    "out-of-range number and a too-long value names the columns of both). To pick them up "
    "anyway, Delete CDC infrastructure and deploy it again, which registers v60; CDC then "
    "starts again from its start point (on PostgreSQL the teardown also drops the replication slot). The Delete "
    "confirmation says what deleting also removes."
)


def test_every_sink_plugin_bump_says_whether_an_older_stack_writes_the_same() -> None:
    """FAILS WITHOUT THE FIX: BUNDLED_WRITES_MIN_PLUGIN_VERSION was moved by hand and nothing
    tied it to PLUGIN_VERSION, so a bump that changed what the sink writes, made without
    moving it, kept telling a v58 or v59 stack that no action is needed. Each bump now has a
    row in core.cdc SINK_PLUGIN_BUMPS (this fails until a bump adds its own), the constant is
    the newest row that changed what the sink writes, and the notice's words come from it."""
    rows = cdc.SINK_PLUGIN_BUMPS
    versions = [version for version, _text in rows]
    assert versions[-1] == s3_provision.PLUGIN_VERSION, (
        "a PLUGIN_VERSION bump needs its row in core.cdc SINK_PLUGIN_BUMPS: None when it "
        "changes what the sink writes, else the dead-letter text it adds"
    )
    first = int(versions[0][1:])
    assert versions == [f"v{n}" for n in range(first, first + len(rows))]  # one row per bump
    assert rows[0][1] is None  # the table starts at a bump that changed what the sink writes
    assert cdc.BUNDLED_WRITES_MIN_PLUGIN_VERSION == [v for v, t in rows if t is None][-1]
    src = (ROOT / "src" / "dsql_migrator" / "core" / "s3_provision.py").read_text("utf-8")
    for version in versions:
        assert f"\n# {version} (" in src, f"{version} has no history note"
    # Today: v63 changed what the sink writes. v58 writes every change as v59 does; the words
    # are the notice's.
    assert cdc.BUNDLED_WRITES_MIN_PLUGIN_VERSION == "v63"
    assert cdc.dead_letter_changes_since("v58", "v59") == (
        "a dead letter for a value its Aurora DSQL column cannot hold names the column",
    )
    for deployed in ("v57", "v9", "v59", "v60", None, "", "latest"):
        assert cdc.dead_letter_changes_since(deployed, "v59") is None, deployed


def test_the_info_notice_is_told_from_the_bumps(
    monkeypatch, _bundled_v60
) -> None:
    """FAILS WITHOUT THE FIX: the info notice hard-coded the v59 change and was chosen by the
    hand-moved constant alone, so a later bump with no row (or one that changed what the sink
    writes) still told a v58 stack no action is needed, in v59's words."""
    (hit,) = _advisories(monkeypatch, "v58")
    assert (hit["tone"], hit["body"]) == ("info", _V58_INFO_BODY)

    # A later bump that changed only dead-letter text: each older stack is told its own changes.
    monkeypatch.setattr(s3_provision, "PLUGIN_VERSION", "v61")
    monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", (*cdc.SINK_PLUGIN_BUMPS, ("v61", "x is named")))
    (hit,) = _advisories(monkeypatch, "v60")
    assert hit["tone"] == "info"
    assert (
        "the same way on v60, and the changes since then only add detail to dead-letter "
        "reasons (x is named). To pick them up anyway"
    ) in hit["body"]
    (hit,) = _advisories(monkeypatch, "v58")
    assert hit["tone"] == "info"
    assert (
        "(a dead letter for a value its Aurora DSQL column cannot hold names the column; a "
        "dead letter for a row with both an out-of-range number and a too-long value names the "
        "columns of both; x is named)"
    ) in hit["body"]

    # A later bump that changed what the sink writes, or one with no row yet: the warning.
    for bumps in ((*cdc.SINK_PLUGIN_BUMPS[:-1], ("v61", None)), cdc.SINK_PLUGIN_BUMPS[:-1]):
        monkeypatch.setattr(cdc, "SINK_PLUGIN_BUMPS", bumps)
        for deployed in ("v58", "v59", "v60"):
            (hit,) = _advisories(monkeypatch, deployed)
            assert hit["tone"] == "warning", (bumps, deployed)
            assert "No action is needed" not in hit["body"]
