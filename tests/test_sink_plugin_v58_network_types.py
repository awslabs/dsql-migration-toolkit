# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Sink plugin v58: a string for a PostgreSQL inet, cidr, macaddr or macaddr8 column is bound
untyped, so CDC streams a column Schema Conversion keeps native since 0.1.592.

The Java behaviour is unit-tested in connectors/dsql-sink (DsqlSinkNetworkTypeBindTest,
ValueFitTest), and test_deployment_artifacts checks the committed ZIP carries it. These pin the
facts the release depends on outside the jar: the PLUGIN_VERSION history note, the
cross-language anchor (the column types are read in the pre-write pass, before any write, for
a delete too), and the sink README. Each FAILS WITHOUT THE FIX (plugin v57).
"""

from __future__ import annotations

import pathlib

from dsql_migrator.core import s3_provision

ROOT = pathlib.Path(__file__).resolve().parents[1]
_SINK = ROOT / "connectors" / "dsql-sink"
_TASK = _SINK / "src/main/java/dev/dsqlmigrator/connect/DsqlSinkTask.java"
_VALUE_FIT = _SINK / "src/main/java/dev/dsqlmigrator/connect/ValueFit.java"


def _flat(text: str) -> str:
    return " ".join(text.replace("#", " ").split())


def test_the_bundled_sink_plugin_streams_network_types() -> None:
    # v59 (the column a 22001 / 22003 refused) moved past v58; the bundled plugin still
    # streams these columns.
    from dsql_migrator.core.cdc import plugin_streams_network_types

    assert plugin_streams_network_types(s3_provision.PLUGIN_VERSION)


def test_the_plugin_history_records_v58() -> None:
    source = pathlib.Path(s3_provision.__file__).read_text(encoding="utf-8")
    history = _flat(source)
    note = history.split("v58 (network-address types):", 1)[1].split(
        "v59 (the column a 22001 / 22003 refused):", 1
    )[0]
    for fact in (
        "a string for an inet, cidr, macaddr or macaddr8 column is bound untyped "
        "(setObject(i, s, Types.OTHER))",
        "Since 0.1.592 Schema Conversion keeps these four PostgreSQL types as themselves",
        "rejected (42804) and each delete keyed on one (42883)",
        "TYPE_CHANGE drift banner",
        "ValueFit.Kind.UNTYPED_TEXT",
        "now for a delete's table too, in the put's pre-write pass, so no catalog read runs "
        "inside a chunk transaction",
        "a one-row replay, a held change's try and a move's delete bind the same way",
        "A text column (the type earlier versions gave these columns), a MySQL table, and a "
        "table whose column types cannot be read bind exactly as before",
        "No config key, template property or Start CDC change",
        "a live cdc-stack needs Delete + Deploy CDC infrastructure to pick up v58",
        "MySQL re-reads from the watermark; the PostgreSQL slot is recreated",
        "Only a stack that streams a native network column needs it",
        "A type mismatch (42804 / 42883) now drops the table's cached types",
        "is read again on the next put instead of binding as varchar",
    ):
        assert fact in note, fact
    # The v57 note ends where the v58 one starts; the history keeps every bump.
    assert history.index("v57 (dotted table names):") < history.index(
        "v58 (network-address types):"
    )


def test_the_sink_reads_the_network_columns_before_any_write() -> None:
    # Cross-language anchor (like test_cdc_dlq's value-fit one): the column types are read in
    # put()'s pre-write pass, between the value-fit guard and batch.add -- for every event, a
    # delete included -- and travel with the event to the one bind site that sends a string
    # untyped (from v61 on for every column that is not text, varchar or char).
    sink = _TASK.read_text(encoding="utf-8")
    pass_ = sink[sink.index("String unfit = valueFitRefusal(record, event, now);") :]
    pass_ = pass_[: pass_.index("batch).add(")]
    # Unconditional: no "a delete needs no types" shortcut (its key may be an inet).
    assert "types = targetTypes.get(event.table(), now);" in " ".join(pass_.split())
    assert "batch).add(new Applicable(record, event, types, sourceRow));" in sink
    assert "ps.setObject(i + 1, text, java.sql.Types.OTHER);" in sink
    assert sink.count("bind(ps, ") == 2
    assert "bind(ps, a.event(), described.meta(), a.types());" in sink
    assert "bind(ps, event, described.meta(), types);" in sink
    # A move run as one event (a one-row replay, a held change's try) deletes its old key with
    # the same types (DsqlSinkNetworkTypeBindTest's move replay test).
    assert "executeStatement(conn, event.moveDelete(), types);" in sink
    value_fit = _VALUE_FIT.read_text(encoding="utf-8")
    # Every type the sink does not judge is kept, these four included, and only a character
    # column takes a string as varchar.
    assert "return kind != Kind.CHARACTER;" in value_fit
    default = value_fit.index("default:\n          return new TargetType(Kind.UNTYPED_TEXT")
    cases = value_fit[value_fit.index("switch (") : default]
    assert "inet" not in cases and "macaddr" not in cases


def test_a_type_mismatch_drops_the_cached_column_types() -> None:
    # The cached types decide how a network-address string binds, so a 42804 / 42883 drops
    # them (as a missing column, table or schema does) and the next put reads them again: a
    # column that became inet after a read must not keep binding as varchar for 10 minutes.
    value_fit = _VALUE_FIT.read_text(encoding="utf-8")
    predicate = value_fit[value_fit.index("static boolean invalidatesTargetTypes(") :]
    predicate = predicate[: predicate.index("}")]
    for state in ("42703", "42P01", "3F000", "42804", "42883"):
        assert f'"{state}".equals(sqlState)' in predicate, state
    sink = _TASK.read_text(encoding="utf-8")
    report = sink[sink.index("if (ValueFit.invalidatesTargetTypes(cause.getSQLState())) {") :]
    assert report.index("targetTypes.invalidate(event.table());") < report.index("}")


def test_the_sink_readme_documents_the_untyped_bind() -> None:
    readme = " ".join((_SINK / "README.md").read_text(encoding="utf-8").split())
    for phrase in (
        "network addresses since v58)**",
        "PostgreSQL's `inet`, `cidr`, `macaddr` and `macaddr8` values arrive as strings too",
        "(`42804` on an insert or update, `42883` on a delete's key compare)",
        "for a delete's table too, so no read runs inside a write transaction",
        "binds a string for any other column untyped (`setObject(i, s, Types.OTHER)`)",
        "A table whose column types cannot be read binds each value by its own type.",
        "A `42804` or `42883` drops the table's cached types",
        "| `ValueFit.java` |",
        "`DsqlSinkNetworkTypeBindTest`",
    ):
        assert phrase in readme, phrase
