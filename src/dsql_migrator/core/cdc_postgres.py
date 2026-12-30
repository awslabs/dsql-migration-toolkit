# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""PostgreSQL CDC control-plane: source config + cdc-stack parameter builders.

Sibling of :mod:`dsql_migrator.core.cdc` for the PostgreSQL source, kept in its own
module so MySQL and PostgreSQL CDC logic never tangle (same split as
``converter_postgres`` / ``assessor_postgres`` / ``exporter_postgres`` /
``validator_postgres``).

PostgreSQL CDC is Debezium's PostgreSQL connector (``pgoutput``): logical
replication via a **publication** + a **logical replication slot**, with NO
``server.id`` / GTID / schema-history. The gapless Full-Load -> CDC handoff resumes
from the WAL **LSN** captured in the Full Load watermark (the slot pins the WAL from
that LSN), so ``snapshot.mode=never``; a stand-alone CDC snapshots first
(``snapshot.mode=initial``).

The engine-neutral half of the pipeline -- the MSK infra, the DSQL sink, topic
creation, scaling, and every customer-environment parameter -- is identical to the
MySQL path. Rather than duplicate that ~35-parameter assembly (a drift hazard the
"declared-in-template" guard would catch), the builders here REUSE the MySQL
builders (:func:`~dsql_migrator.core.cdc.build_cdc_infra_params` /
:func:`~dsql_migrator.core.cdc.build_cdc_stack_params`) for the neutral base via a
source-config adapter, then swap the three MySQL-only source parameters
(``DebeziumPluginS3Key`` / ``SourceDbServerId`` / ``SnapshotMode``) for the
PostgreSQL ones (``EngineType`` / ``DebeziumPostgresPluginS3Key`` / the ``Pg*``
params). MySQL output is untouched (byte-identical). Pure: no AWS, no I/O.

PostgreSQL CDC is enabled (see
:func:`dsql_migrator.ui.data_migration.source_supports_cdc`); this module is the
deploy-side foundation for it, alongside the live slot / publication lifecycle in
:mod:`dsql_migrator.core.cdc_pg_slot` and the gapless offset handoff.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal, Mapping, Optional, Sequence

from pydantic import BaseModel, ConfigDict, Field

from dsql_migrator.core.cdc import (
    CDC_DEFAULT_STACK_NAME,
    CDC_DEFAULT_TOPIC_PREFIX,
    CDC_PARAMETER_BYTE_LIMIT,
    CdcInfraParams,
    CdcResumePoint,
    CdcStackParams,
    DebeziumSourceConfig,
    SinkConnectorConfig,
    build_cdc_infra_params,
    build_cdc_stack_params,
    sink_keyable_rekeys,
)
from dsql_migrator.core.models import SourceType, TableDef, Watermark

# The MySQL-only source parameters emitted by the shared MySQL builders that do NOT
# apply to a PostgreSQL source connector; dropped from the reused neutral base.
# (SourceDbServerId = MySQL binlog replication client id; SnapshotMode = the MySQL
# recovery/schema_only enum; DebeziumPluginS3Key = the MySQL plugin, whose
# CustomPlugin resource is gated off for a PostgreSQL stack.)
_MYSQL_ONLY_INFRA_KEYS: frozenset[str] = frozenset(
    {"DebeziumPluginS3Key", "SourceDbServerId", "SnapshotMode"}
)
_MYSQL_ONLY_STACK_KEYS: frozenset[str] = frozenset({"SnapshotMode"})

# The default PostgreSQL source port (Debezium database.port + connector egress).
PG_DEFAULT_SOURCE_PORT = 5432


class PostgresSourceConfig(BaseModel):
    """Tool-generated config for the managed Debezium PostgreSQL source connector.

    The PostgreSQL analog of :class:`~dsql_migrator.core.cdc.DebeziumSourceConfig`.
    Identifies the capture by ``database_name`` + a pre-created ``publication_name``
    + a logical replication ``slot_name`` (pgoutput), rather than MySQL's
    ``server.id`` / binlog coordinates. ``snapshot_mode`` is ``never`` on the gapless
    handoff (the slot holds the start LSN) and ``initial`` for a stand-alone CDC.
    The neutral ``table_include_list`` / ``column_exclude_list`` /
    ``message_key_columns`` / ``sink_keyable`` mean the same as on the MySQL config.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    table_include_list: list[str] = Field(default_factory=list)
    database_name: str = Field(default="", description="Debezium database.dbname.")
    slot_name: str = Field(default="", description="Debezium slot.name (pre-created).")
    publication_name: str = Field(
        default="", description="Debezium publication.name (pre-created, scoped)."
    )
    publication_autocreate_mode: Literal["disabled", "filtered", "all_tables"] = (
        "disabled"
    )
    snapshot_mode: Literal["never", "initial", "no_data"] = "never"
    column_exclude_list: list[str] = Field(default_factory=list)
    message_key_columns: dict[str, list[str]] = Field(default_factory=dict)
    sink_keyable: dict[str, list[str]] = Field(default_factory=dict)
    require_tls: bool = Field(
        default=False,
        description="Debezium database.sslmode=require (the source's Require TLS).",
        exclude_if=lambda v: not v,
    )

    def as_neutral_source(self) -> DebeziumSourceConfig:
        """Adapt to a :class:`DebeziumSourceConfig` carrying only the neutral fields.

        Used to drive the shared MySQL builders for the engine-neutral parameter
        base (table/topic/column/message-key derivation). The MySQL-only fields it
        emits (snapshot_mode/server_id/plugin key) are dropped afterward, so the
        placeholder ``snapshot_mode`` here is irrelevant.
        """
        return DebeziumSourceConfig(
            name=self.name,
            table_include_list=list(self.table_include_list),
            snapshot_mode="schema_only",
            column_exclude_list=list(self.column_exclude_list),
            message_key_columns={
                table: list(cols) for table, cols in self.message_key_columns.items()
            },
            sink_keyable={table: list(cols) for table, cols in self.sink_keyable.items()},
            require_tls=self.require_tls,
        )


def build_pg_source_config(
    name: str,
    tables: Sequence[TableDef],
    watermark: Optional[Watermark],
    *,
    database_name: str,
    slot_name: str,
    publication_name: str,
    column_exclude_list: Optional[Sequence[str]] = None,
    message_key_columns: Optional[Mapping[str, Sequence[str]]] = None,
    resume_override: Optional[CdcResumePoint] = None,
    force_initial_snapshot: bool = False,
    require_tls: bool = False,
) -> PostgresSourceConfig:
    """Build the Debezium PostgreSQL source config for the selected tables.

    ``snapshot.mode`` is chosen automatically, mirroring the MySQL builder's logic
    but on the PostgreSQL resume signal (the WAL LSN):

    - **Gapless (watermark) path:** ``never`` -- the tool pre-created a logical
      replication slot at the Full Load LSN, so Debezium resumes streaming from the
      slot without taking a snapshot (the row data is already loaded).
    - **Stand-alone / no-LSN path:** ``initial`` -- no slot LSN to resume from, so
      Debezium snapshots the tables first, then streams.

    ``force_initial_snapshot`` forces ``initial`` even when a gapless slot LSN is
    present -- the PostgreSQL analog of the operator's **Manual** start choice. Unlike
    MySQL (whose manual binlog file:position is seeded into ``connect-offsets``), Debezium
    PostgreSQL resumes only from the replication slot's position and cannot be told to
    start from an arbitrary WAL LSN, so the honest manual option is to re-snapshot all
    tables from scratch (``initial``) instead of using the gapless slot. There is no
    manual WAL-LSN value to carry, so this is a plain flag, not a ``resume_override``.

    ``slot_name`` / ``publication_name`` name the objects the connector will use. Exactly
    ONE thing creates them in production: the Full Load's provisioning step
    (``_full_load_engine._capture_postgres_watermark`` ->
    ``cdc_pg_slot.provision_pg_replication``), and only when that run is part of a CDC
    plan. NOTHING creates them for a CDC-only start -- which is why a late start must
    either FIND them already on the source or let Debezium autocreate the publication and
    re-snapshot (``publication_autocreate_mode="filtered"`` + ``snapshot_mode="initial"``).
    Late provisioning is not an option: a slot cannot be created at a past LSN, so it
    would start streaming from now and silently skip the load-to-start window.
    ``column_exclude_list`` and ``message_key_columns`` mean the same as on the MySQL
    source config. Pure.
    """
    mode = pg_snapshot_mode(
        watermark,
        resume_override=resume_override,
        force_initial_snapshot=force_initial_snapshot,
    )
    return PostgresSourceConfig(
        name=name,
        table_include_list=[table.name for table in tables],
        database_name=database_name,
        slot_name=slot_name,
        publication_name=publication_name,
        # DERIVED from the snapshot mode, never passed in: see
        # pg_publication_autocreate_mode for why these two cannot be separate values.
        publication_autocreate_mode=pg_publication_autocreate_mode(mode),  # type: ignore[arg-type]
        snapshot_mode=mode,  # type: ignore[arg-type]
        column_exclude_list=list(column_exclude_list or []),
        message_key_columns={
            table: list(cols) for table, cols in (message_key_columns or {}).items()
        },
        sink_keyable=sink_keyable_rekeys(
            message_key_columns or {}, {table.name: list(table.primary_key) for table in tables}
        ),
        require_tls=require_tls,
    )


def pg_snapshot_mode(
    watermark,
    *,
    resume_override: Optional[CdcResumePoint] = None,
    force_initial_snapshot: bool = False,
) -> str:
    """Return the Debezium ``snapshot.mode`` for a PostgreSQL start: ``never`` or ``initial``.

    Extracted so the CONFIG and every GATE that must mirror it read one function instead of
    re-deriving the same decision. ``never`` requires the RECORD of provisioning -- only a
    Full-Load-+-CDC run writes ``slot_name`` onto the watermark, and only then is the slot
    known to sit AT this LSN. A Full-load-only watermark carries a ``wal_lsn`` and NO slot,
    so ``never`` would resume from a slot of unknown position -- or from one Debezium creates
    at NOW, silently dropping every change committed since the load. A logical replication
    slot cannot be created at, or rewound to, a past LSN (live-verified on PostgreSQL 16 and
    18: the function takes no LSN argument, CREATE_REPLICATION_SLOT rejects one,
    pg_replication_slot_advance only moves forward, and START_REPLICATION silently clamps),
    so the honest fallback is ``initial``: snapshot, then stream from the slot Debezium
    made -- no window between the two, so nothing is lost. Note the ``slot_name`` PARAMETER
    is always non-empty (derived from the stack name) and must NOT be used for this test.
    Pure.
    """
    resume = (
        resume_override
        if resume_override is not None
        else (CdcResumePoint.from_watermark(watermark) if watermark is not None else None)
    )
    has_lsn = (
        not force_initial_snapshot
        and resume_override is None
        and resume is not None
        and resume.can_resume_from_lsn()
        and bool(getattr(watermark, "slot_name", None))
    )
    return "never" if has_lsn else "initial"


def pg_publication_autocreate_mode(snapshot_mode: str) -> str:
    """Return ``publication.autocreate.mode`` for a given ``snapshot.mode``. Pure.

    **The two are ONE decision, which is why this is a function and not a setting.** They
    were independent state for three releases and the pair broke twice: an operator could
    reach ``snapshot.mode=initial`` + ``publication.autocreate.mode=disabled``, which is
    guaranteed death -- ``initial`` means "Debezium creates its own slot and snapshots", and
    that requires a publication, while ``disabled`` means "Debezium may not create one". The
    task dies on "Publication autocreation is disabled, please create one and restart the
    connector" seconds after both billable connectors exist, and CloudFormation then rolls
    the whole cdc-stack back -- taking the healthy sink connector with it. It was reachable
    from the start-position radio, from a session restore (the flag was never persisted) and
    from two config call sites that did not pass it at all. Discipline ("always set both")
    had already been written into three call sites and still did not hold, so the pairing is
    now structural: there is no flag to forget and nothing to pass.

    ``initial`` -> ``filtered``: the connector's own database user creates the publication
    over exactly the captured tables (``table.include.list``). The TOOL still never writes to
    the source; this is the documented Property-1 exception.

    ``never`` -> ``disabled``: the run resumes from a slot the Full Load provisioned, so the
    publication provisioned alongside it must already be there. Letting the connector touch
    it would be an unrequested write on the gapless path.

    NOTE, and it corrects a claim this repo previously recorded: ``filtered`` does NOT leave
    an existing publication alone. The shipped plugin (debezium-connector-postgres-2.7.4)
    special-cases FILTERED in ``initPublication()`` and issues ``ALTER PUBLICATION <name>
    SET TABLE <table.include.list>`` when the publication already exists. That is bounded
    but real: the name is always tool-derived (``pg_publication_name(stack)``, sha1-suffixed,
    or the one recorded on the watermark -- which the tool itself wrote), and the new table
    list is exactly the captured set, so it rewrites the tool's OWN publication to the tool's
    OWN intent, on the same database user that created it. It is not a customer publication
    and it is not data loss. Two residual edges are deliberately not graded: the ALTER needs
    ownership, and Debezium aborts if the existing publication happens to be FOR ALL TABLES
    (the tool's ``create_publication`` only ever emits ``FOR TABLE <exact tables>``, so only
    a hand-made publication under the tool's sha1-suffixed name could be one).
    """
    return "filtered" if snapshot_mode == "initial" else "disabled"


def _pg_source_param_tuples(source_config: PostgresSourceConfig) -> list[tuple[str, str]]:
    """Return the PostgreSQL-specific cdc-stack source parameter tuples.

    These replace the dropped MySQL-only source params. ``EngineType=postgres``
    selects the PostgreSQL source connector in the (single) cdc-stack template; the
    rest map to the Debezium PostgreSQL connector's slot/publication/dbname/
    snapshot.mode. The ``DebeziumPostgresPluginS3Key`` value is filled by the deploy
    plugin-upload step (see ``cdc_deployer._patch_plugin_params``); here it is left
    empty so it is present (and thus fillable) in the parameter set.
    """
    return [
        ("EngineType", "postgres"),
        ("DebeziumPostgresPluginS3Key", ""),
        ("PgDatabaseName", source_config.database_name),
        ("PgSlotName", source_config.slot_name),
        ("PgPublicationName", source_config.publication_name),
        ("PgPublicationAutocreateMode", source_config.publication_autocreate_mode),
        ("PgSnapshotMode", source_config.snapshot_mode),
    ]


def build_pg_cdc_infra_params(
    source_config: PostgresSourceConfig,
    sink_config: SinkConnectorConfig,
    *,
    source_db_port: int = PG_DEFAULT_SOURCE_PORT,
    **infra_kwargs: object,
) -> CdcInfraParams:
    """Build the cdc-stack ``create_stack`` parameter set for a PostgreSQL source.

    Reuses :func:`~dsql_migrator.core.cdc.build_cdc_infra_params` for the entire
    engine-neutral base (VPC/subnets, plugin bucket + sink key, DSQL target,
    table/topic/scaling params, MSK/DeploySink pins, SeedMode, ...), then swaps the
    MySQL-only source params for the PostgreSQL ones. ``**infra_kwargs`` are the same
    neutral keyword arguments accepted by the MySQL builder (``vpc_id``,
    ``plugin_bucket_arn``, ``dsql_sink_plugin_s3_key``, ``source_db_hostname``,
    ``source_secret_arn`` / ``source_secret_name``, ``dsql_cluster_arn``,
    ``target_endpoint``, ``stack_name`` / ``topic_prefix`` / ``plugin_version``,
    scaling inputs, ``seed_mode``, ...). ``source_db_port`` defaults to 5432.

    ``debezium_plugin_s3_key`` (the MySQL plugin key) is forced empty and dropped:
    the MySQL source plugin resource is gated off for a PostgreSQL stack.

    ``seed_mode`` is forced to ``"external"``: PostgreSQL resumes streaming from a
    pre-created logical replication slot (not a seeded Kafka connect-offset), so the
    in-VPC binlog offset-seeder Lambda + its CdcStartPrepResource must NOT be created
    (they are ``IsMySqlSource``-gated in the template). Leaving the MySQL default
    ``"lambda"`` would emit ``SeedMode=Lambda`` and, at Start, create
    ``CdcStartPrepResource`` referencing the excluded seeder -> a CloudFormation
    rollback. (The PostgreSQL in-process topic pre-creation that External implies is
    wired in a later phase.) Pure.
    """
    infra_kwargs.pop("debezium_plugin_s3_key", None)  # MySQL plugin key: dropped
    infra_kwargs.pop("source_db_server_id", None)  # MySQL binlog server id: dropped
    infra_kwargs["seed_mode"] = "external"  # PG uses a slot, not the Lambda seeder
    base = build_cdc_infra_params(
        source_config.as_neutral_source(),
        sink_config,
        source_db_port=source_db_port,
        debezium_plugin_s3_key="",
        **infra_kwargs,  # type: ignore[arg-type]
    )
    filled = [(k, v) for (k, v) in base.filled if k not in _MYSQL_ONLY_INFRA_KEYS]
    filled.extend(_pg_source_param_tuples(source_config))
    return CdcInfraParams(
        filled=filled, stack_name=base.stack_name, topic_prefix=base.topic_prefix
    )


def build_pg_cdc_stack_params(
    source_config: PostgresSourceConfig,
    sink_config: SinkConnectorConfig,
    **stack_kwargs: object,
) -> CdcStackParams:
    """Build the Start-CDC connector parameter set for a PostgreSQL source.

    Reuses :func:`~dsql_migrator.core.cdc.build_cdc_stack_params` for the neutral
    connector params (table/topic/sink/DLQ/message-key/DSQL target/sink compute/
    DeploySink), then swaps the MySQL ``SnapshotMode`` for ``EngineType=postgres`` +
    the ``Pg*`` source params, and adds a ``DebeziumPostgresPluginS3Key`` placeholder
    for the manual CLI-deploy path. Pure.
    """
    base = build_cdc_stack_params(
        source_config.as_neutral_source(), sink_config, **stack_kwargs  # type: ignore[arg-type]
    )
    filled = [(k, v) for (k, v) in base.filled if k not in _MYSQL_ONLY_STACK_KEYS]
    # DebeziumPostgresPluginS3Key is a plugin Location param and is left to the deploy's
    # plugin-upload step / carried forward as UsePreviousValue on the Start update -- it must
    # NOT be a filled-empty here. Emitting it "" (as _pg_source_param_tuples does for the
    # INFRA create, where _patch_plugin_params fills it) would, on the Start update_stack,
    # blank the CustomPlugin's FileKey and force CloudFormation to REPLACE the custom-named
    # AWS::KafkaConnect::CustomPlugin -- which it refuses ("custom-named resource requires
    # replacing"), rolling the Start back. So drop it from filled; it stays a placeholder
    # below (the manual CLI-deploy path), exactly as the MySQL DebeziumPluginS3Key does.
    filled.extend(
        (k, v)
        for (k, v) in _pg_source_param_tuples(source_config)
        if k != "DebeziumPostgresPluginS3Key"
    )
    # Placeholder set: swap the MySQL plugin-key placeholder for the PostgreSQL one
    # (the customer-environment values -- VPC, secrets, bucket -- are engine-neutral).
    placeholders: list[tuple[str, str]] = []
    for key, value in base.placeholders:
        if key == "DebeziumPluginS3Key":
            placeholders.append(
                (
                    "DebeziumPostgresPluginS3Key",
                    value.replace("Debezium MySQL plugin", "Debezium PostgreSQL plugin"),
                )
            )
        else:
            placeholders.append((key, value))
    return CdcStackParams(
        filled=filled,
        placeholders=placeholders,
        stack_name=base.stack_name,
        topic_prefix=base.topic_prefix,
        # The re-keyed tables Start CDC may key on the source primary key (G15). Without it a
        # PostgreSQL stack would silently keep the composite-key routing.
        sink_keyable=base.sink_keyable,
    )


# ---------------------------------------------------------------------------
# Source-engine dispatch -- one branch point the UI uses so the CDC config/param
# builders pick the MySQL or PostgreSQL implementation by source_type. The MySQL
# branch is byte-identical to the prior direct calls; the PostgreSQL branch feeds the
# PG builders the database name + the deterministic slot/publication names (from the
# stack name -- the SAME names created at Full Load and dropped at teardown). Gated
# behind the still-closed CDC tile for PostgreSQL, so this is reached only when PG CDC
# is enabled (Phase F).
# ---------------------------------------------------------------------------


def dispatch_source_config(
    source_type: SourceType,
    tables: Sequence[TableDef],
    watermark: Watermark,
    *,
    database: str = "",
    stack_name: str = "",
    column_exclude_list: Optional[Sequence[str]] = None,
    resume_override: Optional[CdcResumePoint] = None,
    force_initial_snapshot: bool = False,
    message_key_columns: Optional[Mapping[str, Sequence[str]]] = None,
    start_facts=None,
    require_tls: bool = False,
):
    """Build the source connector config for ``source_type`` (MySQL or PostgreSQL).

    ``start_facts`` (a :class:`~dsql_migrator.core.cdc.MysqlStartFacts`) feeds the MySQL
    ``snapshot.mode`` choice (:func:`~dsql_migrator.core.cdc.mysql_snapshot_mode`);
    PostgreSQL ignores it -- its mode comes from :func:`pg_snapshot_mode` alone.

    PostgreSQL -> :func:`build_pg_source_config`. The connector must resume from the EXACT
    slot/publication the Full Load created, so it uses the names RECORDED on the watermark
    (``watermark.slot_name`` / ``watermark.publication_name``) when present -- not a name
    re-derived from the (mutable) live ``stack_name``, which could drift after Full Load
    and point the connector at a slot that does not exist. Falls back to the deterministic
    names from ``stack_name`` only when the watermark carries none (e.g. a stand-alone CDC
    with no Full Load in this session). ``force_initial_snapshot`` (the PostgreSQL Manual
    start choice = re-snapshot) is honored only on the PG path. MySQL -> the orchestrator's
    ``build_source_config`` exactly as before (byte-identical; the flag does not apply --
    MySQL's manual start is a seeded binlog file:position ``resume_override``).

    ``publication.autocreate.mode`` is NOT a parameter here: it is DERIVED from the snapshot
    mode inside :func:`build_pg_source_config` (see :func:`pg_publication_autocreate_mode`).
    It used to be one, defaulting to ``"disabled"``, and two of this function's three call
    sites never passed it -- so the connector-config PREVIEW disagreed with the deploy, and a
    re-snapshot start could be configured ``snapshot.mode=initial`` with autocreation
    disabled, which kills the Debezium task on first contact after both connectors are paid
    for. There is now nothing to pass and nothing to forget.
    """
    if source_type is SourceType.POSTGRES:
        from dsql_migrator.core import cdc_pg_slot

        slot_name = getattr(watermark, "slot_name", None) or cdc_pg_slot.pg_slot_name(
            stack_name
        )
        publication_name = getattr(
            watermark, "publication_name", None
        ) or cdc_pg_slot.pg_publication_name(stack_name)
        return build_pg_source_config(
            "postgres-source",
            tables,
            watermark,
            database_name=database,
            slot_name=slot_name,
            publication_name=publication_name,
            column_exclude_list=column_exclude_list,
            message_key_columns=message_key_columns,
            resume_override=resume_override,
            force_initial_snapshot=force_initial_snapshot,
            require_tls=require_tls,
        )
    from dsql_migrator.core.cdc import CdcPipelineOrchestrator

    return CdcPipelineOrchestrator().build_source_config(
        "mysql-source",
        tables,
        watermark,
        column_exclude_list=column_exclude_list,
        resume_override=resume_override,
        message_key_columns=message_key_columns,
        start_facts=start_facts,
        require_tls=require_tls,
    )


def dispatch_cdc_stack_params(source_config, sink_config, **kwargs) -> CdcStackParams:
    """Build the Start-CDC params for whichever engine ``source_config`` is."""
    if isinstance(source_config, PostgresSourceConfig):
        return build_pg_cdc_stack_params(source_config, sink_config, **kwargs)
    from dsql_migrator.core.cdc import build_cdc_stack_params

    return build_cdc_stack_params(source_config, sink_config, **kwargs)


def dispatch_cdc_infra_params(source_config, sink_config, **kwargs) -> CdcInfraParams:
    """Build the infra-create params for whichever engine ``source_config`` is."""
    if isinstance(source_config, PostgresSourceConfig):
        return build_pg_cdc_infra_params(source_config, sink_config, **kwargs)
    from dsql_migrator.core.cdc import build_cdc_infra_params

    return build_cdc_infra_params(source_config, sink_config, **kwargs)


# ---------------------------------------------------------------------------
# Replication-slot health monitoring (WAL-pressure warning). A PostgreSQL logical
# slot pins the source WAL until CDC consumes it; if CDC stalls or is stopped the
# WAL accumulates and can fill the source disk. This surfaces that BEFORE it does.
# MySQL has no analog (binlog auto-expires), so this is PostgreSQL-only.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SlotHealth:
    """Read-only health of a PostgreSQL logical replication slot (pg_replication_slots).

    ``active`` is whether a consumer (the CDC connector) is attached -- an inactive slot
    still pins WAL. ``wal_status`` (PG13+) is 'reserved' (safe) / 'extended' (kept beyond
    the safe limit) / 'unreserved' (WAL about to be removed) / 'lost' (WAL already gone --
    the slot is invalidated and gapless resume is broken). ``safe_wal_size`` (PG13+) is
    the bytes of WAL that can still be written before this slot risks losing required WAL
    (a negative value means it is already past that). All optional/best-effort.
    """

    slot_name: str
    exists: bool = False
    active: bool = False
    wal_status: Optional[str] = None
    safe_wal_size: Optional[int] = None
    restart_lsn: Optional[str] = None
    confirmed_flush_lsn: Optional[str] = None
    # Bytes of WAL the slot is pinning (pg_current_wal_lsn - restart_lsn). Reported as a
    # FACT, never graded against an invented threshold: retained bytes growing while the
    # stream is live is normal (measured), so an absolute alarm level would be a guess
    # presented to the operator as a limit. The tone still keys on `active` / `wal_status`.
    retained_bytes: Optional[int] = None


def classify_slot_health(health: Optional[SlotHealth]) -> tuple[str, str, str]:
    """Classify slot health into ``(tone, headline, detail)`` for a WAL-pressure notice.

    Tones are the design-system notice tones (info / success / warning / error):

    * ``error``   -- ``wal_status='lost'``: the slot is invalidated, required WAL was
      removed, so CDC cannot resume gaplessly. The detail names no way out: the CDC
      monitor appends the route rule's (``cdc_pg_slot.pg_cdc_route``, G25), which knows the
      stack was started and the migration type -- new CDC topics before any Full Load re-run,
      and no Full Load step with CDC only.
    * ``warning`` -- WAL pressure: ``unreserved``/``extended``, a non-positive
      ``safe_wal_size``, or an inactive slot (no consumer, so WAL is accumulating).
    * ``success`` -- ``reserved`` and active (a healthy, consumed slot).
    * ``info``    -- unknown (slot missing / status unreadable).

    Pure (mirrors :func:`~dsql_migrator.core.cdc.classify_schema_drift`).
    """
    if health is None or not health.exists:
        return (
            "info",
            "Replication slot status unavailable",
            "Could not read the source replication slot's WAL retention.",
        )
    status = (health.wal_status or "").strip().lower()
    if status == "lost":
        return (
            "error",
            "Replication slot invalidated",
            "The source removed WAL this slot needed, so CDC cannot resume gaplessly.",
        )
    low_headroom = health.safe_wal_size is not None and health.safe_wal_size <= 0
    if status in ("unreserved", "extended") or low_headroom:
        return (
            "warning",
            "Replication slot is pinning WAL",
            "The source is retaining WAL for this slot beyond the safe limit. If CDC "
            "does not catch up, the source disk can fill -- speed up or resume CDC, or "
            "raise max_slot_wal_keep_size on the source.",
        )
    if not health.active:
        return (
            "warning",
            "Replication slot has no consumer",
            # The two remedies are NOT alternatives of equal weight, and offering them as
            # "X, or Y" invited the destructive one: deleting the CDC infrastructure drops
            # the slot, and with it every change the slot is holding for the target -- the
            # exact backlog a restart would have replayed. Live-seen with a stale reading
            # while CDC was in fact running and draining 15 MB of retained WAL.
            "CDC is not attached to the slot, so the source keeps accumulating WAL for "
            "it. Start CDC to consume it. Delete the CDC infrastructure only if you are "
            "abandoning this CDC run: that drops the slot AND every change it is still "
            "holding for the target, which cannot be recovered afterwards.",
        )
    return (
        "success",
        "Replication slot healthy",
        "The source replication slot is active and its WAL retention is within safe "
        "limits.",
    )


def source_text_candidates(tables: "Sequence[TableDef]") -> "dict[str, list[str]]":
    """``{table: [column, ...]}`` of the columns the source connector can send as text
    (``SourceTextColumns``): a bit varying and a numeric without a precision, also through a
    domain. Pure."""
    from dsql_migrator.core.prerequisites_postgres import SOURCE_TEXT_FORMS, _source_form

    found = {
        table.name: [
            column.name for column in table.columns
            if not column.generated and _source_form(column) in SOURCE_TEXT_FORMS
        ]
        for table in tables
    }
    return {name: columns for name, columns in found.items() if columns}


def source_text_columns(
    tables: "Sequence[TableDef]",
    target_types: "Mapping[str, Mapping[str, str]]",
    message_key_columns: "Optional[Mapping[str, Sequence[str]]]" = None,
) -> "tuple[str, list[str]]":
    """``(SourceTextColumns, columns left out)`` for the captured ``tables``: a regular
    expression over ``schema.table.column`` of the :func:`source_text_candidates` that Aurora
    DSQL holds as text, varchar or char.

    ``target_types`` is ``{table: {column: type}}``; a bit varying that is not in it is text,
    as Schema Conversion makes it. Any other column stays as Debezium sends it: two spellings
    of one number are one record key that way, and two when they are sent as text.

    The value holds the key columns first, then the bit varying columns without a length: a row
    with a value in one that is not listed is set aside (core.prerequisites_postgres
    ``set_aside_unless_text``). The columns of a table that do not fit in one CloudFormation
    parameter are left out, table by table in the order of their names; the key columns never
    are, so with too many of them the value is over the limit
    (:func:`~dsql_migrator.core.cdc.source_text_size_refusal`). Pure."""
    from dsql_migrator.core.prerequisites_postgres import (
        change_key_columns,
        held_as_text,
        set_aside_unless_text,
    )

    wanted = source_text_candidates(tables)
    groups: dict[tuple[int, str], list[str]] = {}
    for table in tables:
        types = target_types.get(table.name, {})
        candidates = set(wanted.get(table.name, ()))
        of_key = change_key_columns(table, (message_key_columns or {}).get(table.name, ()))
        for column in table.columns:
            if column.name in candidates and held_as_text(column, types.get(column.name)):
                rank = 0 if column.name in of_key else 1 if set_aside_unless_text(column) else 2
                groups.setdefault((rank, table.name), []).append(column.name)
    listed: dict[str, list[str]] = {}
    entries: dict[str, str] = {}
    size = len("^()$") - 1
    left_out: list[str] = []
    for (rank, name), columns in sorted(groups.items()):
        together = sorted([*listed.get(name, ()), *columns])
        entry = _source_text_entry(name, together)
        added = len(entry) - len(entries[name]) if name in entries else len(entry) + 1
        if rank and size + added > CDC_PARAMETER_BYTE_LIMIT:
            left_out += [f"{name}.{column}" for column in sorted(columns)]
            continue
        listed[name], entries[name] = together, entry
        size += added
    value = f"^({'|'.join(entries[name] for name in sorted(entries))})$" if entries else ""
    return value, left_out


def _source_text_entry(table: str, columns: "Sequence[str]") -> str:
    return f"{_java_literal(table)}\\.({'|'.join(map(_java_literal, columns))})"


def _java_literal(text: str) -> str:
    """``text`` as a Java regular expression in ASCII, so that no step on the way to the
    connector can change a letter."""
    return re.sub(r"[^\x00-\x7f]", lambda m: f"\\x{{{ord(m[0]):x}}}", re.escape(text))


__all__ = [
    "PG_DEFAULT_SOURCE_PORT",
    "PostgresSourceConfig",
    "SlotHealth",
    "classify_slot_health",
    "build_pg_source_config",
    "build_pg_cdc_infra_params",
    "build_pg_cdc_stack_params",
    "dispatch_source_config",
    "dispatch_cdc_stack_params",
    "dispatch_cdc_infra_params",
    "source_text_candidates",
    "source_text_columns",
]
