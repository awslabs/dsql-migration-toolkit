# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A primary key column whose type on Aurora DSQL keeps less of the source's value.

Aurora DSQL rounds the value it stores and compares with the value it is given. So two source
rows can be one row on the target, and only a topic with one partition keeps their changes in
order. Which type pairs do this was measured through Full Load, the sink and Aurora DSQL's
comparison: a DELETE of such a row found nothing before plugin v63.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from dsql_migrator.core.cdc import (
    CDC_ENV_TOPIC_PARTITIONS,
    CDC_PARAMETER_BYTE_LIMIT,
    cdc_scaling_params,
    compute_cdc_partition_plan,
    one_partition_refusal,
)
from dsql_migrator.core.cdc_kafka_prep import parse_partitions_map
from dsql_migrator.core.key_rounding import one_partition_tables, rounded_keys
from dsql_migrator.core.models import (
    ColumnDef,
    MigrationMode,
    PrerequisiteCheckId,
    PrerequisiteCheckRequest,
    PrerequisiteStatus,
    SourceInventory,
    SourceType,
    TableDef,
)
from dsql_migrator.core.prerequisites import PrerequisiteChecker, check_rounded_key
from dsql_migrator.ui.data_migration import DataMigrationState, _cdc_ui
from dsql_migrator.ui.data_migration._models import cdc_table_list_refusal

_TITLE = "The primary key keeps its whole value on Aurora DSQL"
_REFUSED = "A table needs a Kafka topic with one partition"


def _table(source: str, *, key: bool = True, name: str = "app.items", **column) -> TableDef:
    return TableDef(
        name=name, primary_key=["id", "v"] if key else ["id"],
        columns=[ColumnDef(name="id", mysql_type="bigint", nullable=False),
                 ColumnDef(name="v", mysql_type=source, **column)])


def _ddl(target: str) -> str:
    return f'CREATE TABLE "app"."items" ("id" BIGINT NOT NULL, "v" {target} NOT NULL)'


# Each type below as information_schema has it, with its digits of a second.
_IN_CATALOG = {
    "DATE": "date(0)",
    "TIMESTAMP": "timestamp without time zone(6)",
    "TIMESTAMP(0)": "timestamp without time zone(0)",
    "TIMESTAMP(3)": "timestamp without time zone(3)",
    "TIMESTAMP(6)": "timestamp without time zone(6)",
    "TIMESTAMP(0) WITH TIME ZONE": "timestamp with time zone(0)",
    "TIMESTAMPTZ(3)": "timestamp with time zone(3)",
    "TIMESTAMPTZ(6)": "timestamp with time zone(6)",
    "TIME": "time without time zone(6)",
    "TIME(0)": "time without time zone(0)",
    "TIME(3)": "time without time zone(3)",
    "TIME(0) WITH TIME ZONE": "time with time zone(0)",
    "INTERVAL(0)": "interval(0)",
    "REAL": "real", "FLOAT4": "real", "FLOAT(24)": "real",
    "FLOAT(53)": "double precision", "DOUBLE PRECISION": "double precision",
    "NUMERIC": "numeric", "NUMERIC(12,2)": "numeric", "NUMERIC(12,4)": "numeric",
    "NUMERIC(18,6)": "numeric", "DECIMAL(18,6)": "numeric",
    "TEXT": "text", "VARCHAR(5)": "character varying",
}


# ---------------------------------------------------------------------------
# 1. Which pairs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("source, target", [
    # MySQL. A date and time type without a number keeps whole seconds.
    ("datetime", "DATE"), ("datetime(6)", "DATE"), ("timestamp", "DATE"),
    ("datetime(6)", "TIMESTAMP(0)"), ("datetime(6)", "TIMESTAMP(3)"),
    ("timestamp(6)", "TIMESTAMP(0) WITH TIME ZONE"), ("timestamp(6)", "TIMESTAMPTZ(3)"),
    ("time(6)", "TIME(3)"), ("time(6)", "TIME(0)"),
    ("int", "REAL"), ("bigint unsigned", "REAL"), ("decimal(12,2)", "REAL"), ("double", "REAL"),
    ("double", "FLOAT(24)"), ("float", "NUMERIC(12,2)"), ("double", "NUMERIC(18,6)"),
    # PostgreSQL. The same types without a number keep 6 digits.
    ("timestamp without time zone", "DATE"), ("timestamp with time zone", "DATE"),
    ("timestamp(3) without time zone", "DATE"),
    ("timestamp without time zone", "TIMESTAMP(3)"),
    ("timestamp with time zone", "TIMESTAMP(0) WITH TIME ZONE"),
    ("timestamp(6) with time zone", "TIMESTAMPTZ(3)"),
    ("time without time zone", "TIME(0)"), ("time(4) without time zone", "TIME(3)"),
    ("integer", "REAL"), ("numeric", "REAL"), ("numeric(12,2)", "FLOAT4"),
    ("double precision", "REAL"), ("real", "NUMERIC(12,2)"),
    ("double precision", "DECIMAL(18,6)"),
])
def test_a_key_whose_type_keeps_less(source, target) -> None:
    (found,) = rounded_keys(_table(source), _ddl(target))
    assert (found.column, found.source_type) == ("v", source)
    assert rounded_keys(_table(source), "", (), {"v": _IN_CATALOG[target]})


@pytest.mark.parametrize("source, target", [
    ("datetime", "TIMESTAMP(0)"), ("datetime(3)", "TIMESTAMP(3)"), ("datetime(3)", "TIMESTAMP"),
    ("datetime(6)", "TIMESTAMP(6)"), ("time", "TIME(0)"), ("time(6)", "TIME"),
    ("timestamp(3) with time zone", "TIMESTAMPTZ(3)"),
    ("timestamp without time zone", "TIMESTAMP"), ("timestamp with time zone", "TIMESTAMPTZ(6)"),
    ("date", "DATE"), ("date", "TIMESTAMP(0)"), ("datetime(6)", "TEXT"),
    ("float", "REAL"), ("real", "REAL"), ("real", "DOUBLE PRECISION"), ("float", "FLOAT(53)"),
    ("smallint", "REAL"), ("tinyint", "REAL"), ("mediumint", "REAL"),  # a real holds each value
    ("bigint", "DOUBLE PRECISION"), ("decimal(30,10)", "DOUBLE PRECISION"),
    ("int", "NUMERIC(12,2)"), ("decimal(12,2)", "NUMERIC(12,4)"),
    # Schema Conversion's own choice, which few keys go beyond.
    ("numeric", "NUMERIC"),
    # Text keys: the value's form decides, not the type.
    ("varchar(40)", "TIMESTAMP(0)"), ("text", "VARCHAR(5)"), ("text", "DATE"),
    # A deleted row can stay with every plugin, whatever the partitions.
    ("interval", "INTERVAL(0)"), ("time with time zone", "TIME(0) WITH TIME ZONE"),
])
def test_a_key_that_is_not_reported(source, target) -> None:
    assert rounded_keys(_table(source), _ddl(target)) == []
    assert rounded_keys(_table(source), "", (), {"v": _IN_CATALOG[target]}) == []


def test_only_a_column_of_the_key_counts() -> None:
    assert rounded_keys(_table("datetime", key=False), _ddl("DATE")) == []
    assert rounded_keys(_table("datetime"), "") == []
    # The key CDC applies a change by, where it is not the source's.
    assert rounded_keys(_table("datetime", key=False), _ddl("DATE"), ["v"])


def test_a_domain_counts_by_its_base_type() -> None:
    domain = _table("moment", base_type="timestamp without time zone", type_kind="domain")
    (found,) = rounded_keys(domain, _ddl("DATE"))
    assert found.source_type == "moment"
    assert rounded_keys(domain, _ddl("TIMESTAMP")) == []


@pytest.mark.parametrize("source_type, sources", [
    (SourceType.MYSQL, (
        "tinyint", "smallint", "mediumint", "int", "bigint", "bigint unsigned", "decimal(12,2)",
        "float", "double", "bit(1)", "bit(8)", "char(10)", "varchar(40)", "binary(16)",
        "varbinary(20)", "date", "datetime", "datetime(3)", "datetime(6)", "timestamp",
        "timestamp(6)", "time", "time(3)", "time(6)", "year", "enum('a','b')")),
    (SourceType.POSTGRES, (
        "smallint", "integer", "bigint", "numeric", "numeric(12,2)", "real", "double precision",
        "money", "boolean", "bit(8)", "bit varying(8)", "character(10)",
        "character varying(40)", "text", "bytea", "date", "timestamp without time zone",
        "timestamp(3) without time zone", "timestamp with time zone",
        "timestamp(0) with time zone", "time without time zone", "time(3) without time zone",
        "time with time zone", "interval", "uuid", "inet")),
])
def test_schema_conversions_own_types_are_never_reported(source_type, sources) -> None:
    from dsql_migrator.core.converter import SchemaConverter

    for source in sources:
        table = _table(source, nullable=False)
        converted = SchemaConverter(source_type=source_type).convert_table(table)
        assert rounded_keys(table, converted.target_ddl) == [], (source, converted.target_ddl)


# ---------------------------------------------------------------------------
# 2. One partition
# ---------------------------------------------------------------------------


def _nine(big: "dict[str, int]") -> "dict[str, int]":
    return {**{f"app.t{i}": 1_000 for i in range(9)}, **big}


def test_the_uniform_plan_gives_its_topic_one_partition() -> None:
    plan = dict(cdc_scaling_params(["app.a", "app.b"], "pfx", one_partition=["app.b"], env={}))
    assert (plan["TopicDefaultPartitions"], plan["SinkTopicPartitions"]) == ("4", "pfx.app.b:1")
    assert plan["TopicCreationGroups"] == ""
    assert parse_partitions_map(plan["SinkTopicPartitions"]) == {"pfx.app.b": 1}
    # The operator's own number is for the other tables.
    plan = dict(cdc_scaling_params(
        ["app.a", "app.b"], "pfx", one_partition=["app.b"], env={CDC_ENV_TOPIC_PARTITIONS: "6"}))
    assert (plan["TopicDefaultPartitions"], plan["SinkTopicPartitions"]) == ("6", "pfx.app.b:1")


def test_no_map_when_every_topic_has_one_partition_or_no_table_needs_it() -> None:
    names = list(_nine({}))
    for asked in (dict(one_partition=names[:2]), dict(one_partition=["app.not_captured"]), {}):
        plan = dict(cdc_scaling_params(names, "pfx", env={}, **asked))
        assert (plan["TopicDefaultPartitions"], plan["SinkTopicPartitions"]) == ("1", ""), asked


def test_a_large_table_leaves_the_groups_of_the_skewed_plan() -> None:
    counts = _nine({"app.t0": 500_000, "app.t1": 500_000})
    names = list(counts)
    plan = dict(cdc_scaling_params(
        names, "pfx", row_counts_by_table=counts, one_partition=["app.t0"], env={}))
    partitions = parse_partitions_map(plan["SinkTopicPartitions"])
    assert partitions["pfx.app.t0"] == 1 and partitions["pfx.app.t1"] > 1
    groups = plan["TopicGroupInclude2"] + plan["TopicGroupInclude4"]
    assert r"pfx\.app\.t1" in groups and r"pfx\.app\.t0" not in groups


def test_the_only_large_table_leaves_no_empty_group() -> None:
    counts = _nine({"app.t0": 5_000_000})
    topics = {f"pfx.{name}": rows for name, rows in counts.items()}
    assert compute_cdc_partition_plan(topics, one_partition={"pfx.app.t0"}, env={}) is None
    plan = dict(cdc_scaling_params(
        list(counts), "pfx", row_counts_by_table=counts, one_partition=["app.t0"], env={}))
    assert plan["TopicCreationGroups"] == plan["TopicGroupInclude4"] == ""
    assert plan["TopicDefaultPartitions"] == "1"


def test_the_map_is_judged_against_the_limit_of_one_parameter(monkeypatch) -> None:
    monkeypatch.setenv(CDC_ENV_TOPIC_PARTITIONS, "4")
    # Each name fits the lists of names, and its ":1" is what no longer fits.
    size = len("dsqlcdc.app.,") + 27
    names = [f"app.{'t' * 24}{i:03}" for i in range((CDC_PARAMETER_BYTE_LIMIT + 1) // size)]
    assert cdc_table_list_refusal(names, deploy=True) is None
    fits = (CDC_PARAMETER_BYTE_LIMIT + 1) // (size + len(":1"))
    assert fits < len(names)
    assert cdc_table_list_refusal(names, deploy=True, one_partition=names[:fits]) is None
    assert "(SinkTopicPartitions)" in cdc_table_list_refusal(
        names, deploy=True, one_partition=names[:fits + 1])


def test_the_tables_are_found_by_their_applied_ddl_and_their_key() -> None:
    dated, whole, rekeyed = (_table("datetime", name=f"app.{n}", key=n != "rekeyed")
                             for n in ("dated", "whole", "rekeyed"))
    ddls = {"app.dated": _ddl("DATE"), "app.whole": _ddl("TIMESTAMP"), "app.rekeyed": _ddl("DATE")}
    tables = [dated, whole, rekeyed]
    assert one_partition_tables(tables, ddls, {}) == ["app.dated"]
    assert one_partition_tables(tables, ddls, {"app.rekeyed": ["v"]}) == [
        "app.dated", "app.rekeyed"]
    assert one_partition_tables(tables, {}, {}) == []


def test_the_type_on_aurora_dsql_wins_over_the_applied_ddl() -> None:
    table, live = _table("datetime(6)"), {"app.items": {"v": "date(0)"}}
    for ddl in ("", _ddl("TIMESTAMP")):
        assert one_partition_tables([table], {"app.items": ddl}, {}, live) == ["app.items"]
    kept = {"app.items": {"id": "bigint", "v": "timestamp without time zone(6)"}}
    assert one_partition_tables([table], {"app.items": _ddl("DATE")}, {}, kept) == []
    # Aurora DSQL does not have the column yet.
    absent = {"app.items": {"id": "bigint"}}
    assert one_partition_tables([table], {"app.items": _ddl("DATE")}, {}, absent) == ["app.items"]


# ---------------------------------------------------------------------------
# 3. Deploy CDC infrastructure and Start CDC
# ---------------------------------------------------------------------------


def test_the_refusal_reads_what_the_stack_gives_each_table() -> None:
    def refused(**parameters) -> "str | None":
        return one_partition_refusal(["app.b", "app.a"], parameters)

    assert refused(TopicDefaultPartitions="1") is None
    assert refused() is None
    text = refused(TopicDefaultPartitions="4")
    assert text.startswith("app.a, app.b have a key column")
    assert "No connectors were changed" in text and "Drop & reload" in text
    text = refused(TopicDefaultPartitions="4", SinkTopicPartitions="dsqlcdc.app.a:1")
    assert "app.b" in text and "app.a" not in text and " has a key column" in text
    assert refused(
        TopicDefaultPartitions="4", SinkTopicPartitions="dsqlcdc.app.a:1,dsqlcdc.app.b:1") is None
    # A table that the skewed plan gave more, on a stack with a prefix of its own.
    text = refused(TopicPrefix="own", TopicDefaultPartitions="1", SinkTopicPartitions="own.app.b:2")
    assert "app.b" in text and "app.a" not in text


def _applied(target: str) -> "dict[str, SimpleNamespace]":
    return {"app.items": SimpleNamespace(target_ddl=_ddl(target))}


def _reads(monkeypatch, live) -> None:
    """The read of the target's column types gives ``live`` for the key, or raises it."""
    def _read(*_a, **_k):
        if isinstance(live, Exception):
            raise live
        return {"app.items": {"v": live}} if live else {}

    monkeypatch.setattr(_cdc_ui, "_cdc_fk_connection_factory", lambda _session: object())
    monkeypatch.setattr("dsql_migrator.core.target_introspector.target_column_types", _read)


def _start(
    monkeypatch, *, target: "str | None" = "DATE", live=None, postgres: bool = False, **stack: str
) -> dict:
    """The Start CDC click of ``app.items``, whose key is a date and time on the source.
    ``target``: its type in the applied DDL. ``live``: on Aurora DSQL (:func:`_reads`)."""
    from datetime import datetime, timezone

    from tests.test_ui_data_migration import _run_start_cdc_capture

    from dsql_migrator.core.models import Watermark

    monkeypatch.setattr(_cdc_ui, "_apply_start_cdc_overlay", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_pg_objects_gate_block", lambda *_a, **_k: None)
    monkeypatch.setattr(_cdc_ui, "_live_source_text", lambda *a: a[3])
    _reads(monkeypatch, live)
    monkeypatch.setattr(
        DataMigrationState, "applied_conversions",
        lambda _self: (_applied(target) if target else {}, True))
    start = dict(wal_lsn="0/16B3748", slot_name="s") if postgres else dict(
        binlog_file="mysql-bin.000042", binlog_position=120)
    source = "timestamp without time zone" if postgres else "datetime(6)"
    return _run_start_cdc_capture(
        monkeypatch, catch=True, inventory=SourceInventory(tables=[_table(source)]),
        source_type=SourceType.POSTGRES if postgres else SourceType.MYSQL,
        selected=["app.items"],
        job_watermark=Watermark(
            snapshot_timestamp=datetime(2026, 1, 2, tzinfo=timezone.utc), **start),
        describe_params={"DeploySink": "false", "MskBootstrapServers": "",
                         "EngineType": "postgres" if postgres else "mysql", **stack})


@pytest.mark.parametrize("postgres", [False, True])
def test_start_cdc_refuses_a_stack_that_gives_the_table_more_partitions(
    monkeypatch, postgres
) -> None:
    run = _start(monkeypatch, postgres=postgres, PluginVersion="v63", TopicDefaultPartitions="4")
    assert _REFUSED in str(run["error"])
    assert "app.items" in str(run["error"])
    assert run["kwargs"] == {}, "nothing was sent"


@pytest.mark.parametrize("target, stack", [
    ("DATE", dict(PluginVersion="v63", TopicDefaultPartitions="1")),
    ("DATE", dict(PluginVersion="v63", TopicDefaultPartitions="4",
                  SinkTopicPartitions="dsqlcdc.app.items:1")),
    ("TIMESTAMP(6)", dict(PluginVersion="v63", TopicDefaultPartitions="4")),
    # Older plugins do not find such a row at all, and the prerequisite check says so.
    ("DATE", dict(PluginVersion="v62", TopicDefaultPartitions="4")),
])
def test_start_cdc_goes_on_otherwise(monkeypatch, target, stack) -> None:
    run = _start(monkeypatch, target=target, **stack)
    assert run["error"] is None and run["kwargs"], run["notices"]


@pytest.mark.parametrize("target", [None, "TIMESTAMP(6)"])
@pytest.mark.parametrize("live", ["date(0)", "timestamp without time zone(3)"])
def test_start_cdc_judges_a_type_that_this_session_does_not_know(
    monkeypatch, target, live
) -> None:
    stack = dict(PluginVersion="v63", TopicDefaultPartitions="4")
    run = _start(monkeypatch, target=target, live=live, **stack)
    assert _REFUSED in str(run["error"]) and run["kwargs"] == {}
    run = _start(
        monkeypatch, target=target, live=live, SinkTopicPartitions="dsqlcdc.app.items:1", **stack)
    assert run["error"] is None and run["kwargs"], run["notices"]
    # Loaded again since with a type that keeps the whole value.
    run = _start(monkeypatch, target="DATE", live="timestamp without time zone(6)", **stack)
    assert run["error"] is None and run["kwargs"], run["notices"]


def test_start_cdc_does_not_guess_the_key_types(monkeypatch) -> None:
    run = _start(monkeypatch, target=None, live=RuntimeError("gone"), PluginVersion="v63",
                 TopicDefaultPartitions="4")
    assert "The column types on Aurora DSQL could not be read" in str(run["error"])
    assert run["kwargs"] == {}


@pytest.mark.parametrize("target, live, one, warned", [
    ("DATE", None, ["app.items"], False),  # not on Aurora DSQL yet
    # A session that does not know the type: the topics that Start CDC then asks for.
    ("TIMESTAMP", "date(0)", ["app.items"], False),
    # A table of an earlier run, which a load with Drop & reload creates again as DATE.
    ("DATE", "timestamp without time zone(6)", ["app.items"], False),
    ("TIMESTAMP(6)", "timestamp without time zone(6)", [], False),
    ("DATE", RuntimeError("gone"), ["app.items"], True),
])
def test_deploy_gives_the_table_one_partition(monkeypatch, target, live, one, warned) -> None:
    import nicegui.run as nrun

    import dsql_migrator.core.ec2_metadata as _em
    from dsql_migrator.core.cdc import MskSeedAdmission

    from tests.test_g12_table_set_after_load import _Jobs
    from tests.test_g131_table_list_warning import _deploy_ready

    class _Stop(Exception):
        pass

    sent: dict = {}
    events: list = []

    def _dispatch(*_a, **kw):
        sent.update(kw)
        raise _Stop()

    async def _io_bound(fn, *a, **k):
        return fn(*a, **k)

    monkeypatch.setattr(nrun, "io_bound", _io_bound)
    monkeypatch.setattr(_cdc_ui, "_estimate_cdc_table_rows", lambda *_a: None)
    monkeypatch.setattr(_em, "build_ec2_client", lambda *_a, **_k: object())
    monkeypatch.setattr(_em, "verify_subnet_egress", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(_cdc_ui, "_cdc_target_region",
                        lambda *_a, **_k: (SimpleNamespace(region="us-east-1"), "us-east-1"))
    monkeypatch.setattr(_cdc_ui, "_cdc_infra_prefill", lambda *_a, **_k: {
        "vpc_id": "vpc-app", "dsql_cluster_arn": "arn:aws:dsql:us-east-1:1:cluster/c",
        "connector_subnet_ids": "subnet-a,subnet-b"})
    monkeypatch.setattr(_cdc_ui, "_resolve_cdc_source_secret", lambda *_a, **_k: SimpleNamespace(
        ok=True, arn="arn:secret", name="sec", error=None, error_type=None))
    monkeypatch.setattr(_cdc_ui, "_msk_seed_admission", lambda *_a, **_k: MskSeedAdmission())
    monkeypatch.setattr(_cdc_ui, "dispatch_cdc_infra_params", _dispatch)
    monkeypatch.setattr(
        DataMigrationState, "applied_conversions", lambda _self: (_applied(target), True))
    _reads(monkeypatch, live)
    monkeypatch.setattr(_cdc_ui, "_log_cdc_event", lambda action, **kw: events.append(kw["detail"]))
    inventory = SourceInventory(tables=[_table("datetime(6)"), _table("datetime(6)", name="app.b")])
    with pytest.raises(_Stop):
        asyncio.run(_cdc_ui._start_cdc_infra_deploy(
            SimpleNamespace(notify=lambda *_a, **_k: None),
            _deploy_ready(["app.items", "app.b"]), _Jobs({}), lambda: None, inventory=inventory,
            session=SimpleNamespace(
                aws_profile=None, target_config=SimpleNamespace(region="us-east-1"),
                source_config=SimpleNamespace(source_type=SourceType.MYSQL, database="shop")),
        ))
    assert sent["one_partition"] == one
    assert ["(RuntimeError)" in detail and "applied DDL" in detail for detail in events] == (
        [True] if warned else [])


# ---------------------------------------------------------------------------
# 4. The prerequisite check
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("tier", ["", "v62"])
def test_older_plugins_leave_the_deleted_row(tier) -> None:
    result = check_rounded_key(_table("datetime"), _ddl("DATE"), plugin_tier=tier)
    assert (result.status, result.required) == (PrerequisiteStatus.WARN, False)
    assert (result.check_id, result.title) == (PrerequisiteCheckId.COLUMN_REPLICABLE, _TITLE)
    assert result.target == "app.items"
    assert "`v` (datetime, date on Aurora DSQL) is part of the primary key" in result.detail
    assert "when the time is 00:00:00" in result.detail
    assert "stays on Aurora DSQL, and nothing is dead-lettered" in result.detail
    assert "one row on Aurora DSQL" not in result.detail
    assert "deploy it again with this version of the tool" in result.remediation
    assert "Drop & reload" in result.remediation
    assert "compare the row counts in Validation" in result.remediation


def test_this_versions_plugins_find_the_row_that_two_source_rows_share() -> None:
    result = check_rounded_key(_table("datetime"), _ddl("DATE"))
    assert (result.status, result.required) == (PrerequisiteStatus.WARN, False)
    assert "are one row on Aurora DSQL" in result.detail
    assert "a DELETE of either one removes it" in result.detail
    assert "Full Load stops a table that has such rows" in result.detail
    assert "one partition" in result.detail
    assert "stays on Aurora DSQL" not in result.detail
    assert "Drop & reload" in result.remediation


def test_each_such_column_of_the_key_is_named() -> None:
    table = TableDef(name="app.items", primary_key=["id", "v"], columns=[
        ColumnDef(name="id", mysql_type="bigint", nullable=False),
        ColumnDef(name="v", mysql_type="time(6)", nullable=False)])
    result = check_rounded_key(
        table, 'CREATE TABLE "app"."items" ("id" REAL NOT NULL, "v" TIME(0) NOT NULL)')
    assert "`id` (bigint, real on Aurora DSQL), `v` (time(6), time(0) on Aurora DSQL) are part" in (
        result.detail)
    assert "set the key columns back" in result.remediation
    assert check_rounded_key(table, _ddl("TIME(6)")) is None


@pytest.mark.parametrize("source_type", [SourceType.MYSQL, SourceType.POSTGRES])
@pytest.mark.parametrize("mode, target, tier, judged", [
    (MigrationMode.CDC, "DATE", "v62", "v62"),
    (MigrationMode.CDC, "DATE", "v63", "v63"),
    (MigrationMode.CDC, "TIMESTAMP", "v62", None),
    (MigrationMode.FULL_LOAD, "DATE", "v62", None),
])
def test_the_report_warns_in_a_cdc_migration_and_keeps_the_judged_plugins(
    source_type, mode, target, tier, judged
) -> None:
    from tests.test_prerequisites import _FakeMsk, _FakeSource, _FakeTarget, _pg_facts_healthy

    from dsql_migrator.ui.data_migration._models import prereq_judged_other_sink

    table = _table(
        "datetime" if source_type is SourceType.MYSQL else "timestamp without time zone")
    report = PrerequisiteChecker(
        source_probe=_FakeSource(cdc_facts=_pg_facts_healthy()),
        target_probe=_FakeTarget(existing={table.name}),
        msk_probe=_FakeMsk(),
    ).check(
        PrerequisiteCheckRequest(mode=mode, tables=[table.name], source_type=source_type),
        tables=[table], applied_ddls={table.name: _ddl(target)}, plugin_tier=tier,
    )
    warned = [r.title for r in report.results if r.status is PrerequisiteStatus.WARN]
    assert (_TITLE in warned) is (judged is not None)
    assert report.plugin_tier == judged
    # Only plugins of another tier ask for a new run.
    assert prereq_judged_other_sink(report, tier) is None
    assert (prereq_judged_other_sink(report, "") is not None) is (judged is not None)
