# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The CDC control plane: data contracts, the pipeline orchestrator, the cdc-stack parameters.

Continuous CDC (Requirement 12) runs as Kafka Connect connectors on managed MSK
Connect: a Debezium source connector -> Amazon MSK -> the custom DSQL sink
connector plugin -> Aurora DSQL. Those connectors are the data plane; this module
is the tool's side of the pipeline:

- the data contracts the UI, the deployer and the monitors share -- the start
  point (:class:`CdcResumePoint`), connector status and error records, and the
  schema-drift reading of a sink rejection (:func:`classify_schema_drift`);
- :class:`CdcPipelineOrchestrator`, which builds the connector configs, reports
  connector status and surfaces connector and DLQ errors into the downloadable
  error log;
- the cdc-stack parameter builders (:func:`build_cdc_stack_params`,
  :func:`build_cdc_infra_params`, :func:`build_watermark_params`), the refusals
  that stop a deploy CloudFormation or Kafka would reject, and the scaling,
  partition and cost estimates that size the pipeline.

Resume-from-watermark contract (Property 11): CDC starts from the exact
consistency point the Full Load captured (:mod:`dsql_migrator.core.watermark`)
-- a MySQL source's binlog ``file:position`` and/or GTID set
(``gtid_executed``), a PostgreSQL source's WAL LSN -- recorded on the
:class:`~dsql_migrator.core.models.Watermark`. :class:`CdcResumePoint` carries
that point, so streaming begins where the snapshot ended, with no gap and no
overlap.

Read-only source (Property 1): nothing in this module writes to or alters the
source; the sink connector applies the changes to the target DSQL cluster.
"""

from __future__ import annotations

import os
import re
import string
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Callable,
    Container,
    Iterable,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
)

from pydantic import BaseModel, ConfigDict, Field

from dsql_migrator.core.cdc_coords import normalize_gtid_set
from dsql_migrator.core.error_log import ErrorLogStore
from dsql_migrator.core.models import (
    DataErrorRecord,
    ErrorLogSummary,
    LoadKind,
    LoadStatusView,
    SchemaDriftSummary,
    SourceType,
    TableDef,
    TableStatusRow,
    Watermark,
)
from dsql_migrator.core.pg_names import pg_stored_name

if TYPE_CHECKING:  # pragma: no cover - typing only, keeps this module boto3-free
    from dsql_migrator.core.ec2_metadata import HostLookup


class CdcResumePoint(BaseModel):
    """The exact binlog/GTID coordinates a CDC run resumes from (Property 11).

    Built from the :class:`~dsql_migrator.core.models.Watermark` captured at
    export start so catch-up begins precisely where the snapshot ended, or from the
    operator's Manual start point. The start offset is keyed on the binlog
    ``file:position``; on a ``gtid_mode=ON`` source Debezium positions by the GTID set
    instead (it streams every transaction NOT in that set), so a point used there needs
    the GTID set executed at that position too.
    """

    model_config = ConfigDict(extra="forbid")

    binlog_file: Optional[str] = Field(
        default=None, description="MySQL binlog file name to resume from."
    )
    binlog_position: Optional[int] = Field(
        default=None, ge=0, description="Position within the binlog file to resume from."
    )
    gtid_executed: Optional[str] = Field(
        default=None,
        description="GTID set ('@@GLOBAL.gtid_executed') to resume from, if available.",
    )
    server_uuid: Optional[str] = Field(
        default=None,
        description="Source server UUID the coordinates belong to, if available.",
    )
    wal_lsn: Optional[str] = Field(
        default=None,
        description=(
            "PostgreSQL WAL LSN to resume from (the PG analog of MySQL's "
            "binlog:pos). Captured at the Full Load consistency point; consumed by "
            "the PostgreSQL CDC path (a logical replication slot pins the WAL from "
            "this LSN). None for a MySQL source."
        ),
    )

    @classmethod
    def from_watermark(cls, watermark: Watermark) -> "CdcResumePoint":
        """Derive the resume coordinates from an export-start watermark.

        Copies the binlog coordinates, GTID set, ``server_uuid``, and the PG WAL
        LSN recorded on the watermark so a CDC run can resume from the same
        consistency point (Property 11). Coordinates absent from the watermark stay
        ``None`` (a MySQL watermark has no ``wal_lsn``; a PG one has no binlog/GTID).
        """
        return cls(
            binlog_file=watermark.binlog_file,
            binlog_position=watermark.binlog_position,
            gtid_executed=watermark.gtid_executed,
            server_uuid=watermark.server_uuid,
            wal_lsn=watermark.wal_lsn,
        )

    def can_resume_from_lsn(self) -> bool:
        """True when a PostgreSQL WAL LSN is present to resume streaming from.

        The PG analog of :meth:`can_seed_offset`: the PostgreSQL CDC path resumes
        from a pre-created logical replication slot positioned at this LSN, so a
        present ``wal_lsn`` means the gapless Full-Load -> CDC handoff is possible
        (``snapshot.mode=never``). Absent -> a stand-alone CDC that must snapshot
        first (``snapshot.mode=initial``).
        """
        return bool(self.wal_lsn)

    def has_coordinates(self) -> bool:
        """Return True when at least one usable resume coordinate is present.

        A real CDC run requires either a GTID set or a binlog ``file:position``
        to know where to start; without them the source's binlog/GTID metadata
        was unavailable at export time and CDC cannot resume.

        NOTE: this is the broad "something to resume from" test. It is NOT sufficient
        for the automatic gapless handoff -- see :meth:`can_seed_offset`.
        """
        has_binlog = self.binlog_file is not None and self.binlog_position is not None
        return bool(self.gtid_executed) or has_binlog

    def can_seed_offset(self) -> bool:
        """True when these coordinates can actually seed the CDC start offset.

        The gapless handoff works by writing the Full Load's position into MSK's
        ``connect-offsets`` topic before the source connector starts. That offset record
        is keyed on the binlog ``file`` + ``pos`` -- the in-VPC seeder REJECTS a watermark
        without them (``"watermark has no binlog file:position; cannot seed offset"``),
        and ``build_watermark_params`` returns all-empty parameters, which makes the
        template skip the seeder entirely so the connector starts from the CURRENT binlog.

        A GTID set alone therefore does NOT give a gapless start: the offset is keyed on
        the coordinate, so a GTID set cannot replace it. On a ``gtid_mode=ON`` source the
        GTID set the seeder adds to the offset is what Debezium positions by, so a
        seedable point there also needs it (Start CDC checks that before it seeds).
        Keeping this distinct from
        :meth:`has_coordinates` is what stops the UI promising "gapless from Full Load"
        for a watermark that would silently resume from the live binlog and lose every
        change made during the load.

        This case is reachable, not theoretical: the two coordinates are read by SEPARATE
        queries that degrade independently -- ``SHOW MASTER STATUS`` needs
        ``REPLICATION CLIENT`` (commonly restricted on RDS/Aurora) while
        ``@@GLOBAL.gtid_executed`` is a plain global read.
        """
        return self.binlog_file is not None and self.binlog_position is not None


# ---------------------------------------------------------------------------
# CDC pipeline orchestration (managed Debezium + MSK + custom DSQL Sink Connector)
# ---------------------------------------------------------------------------
#
# Large-scale, continuous CDC (Requirement 12) runs as a pipeline whose data plane
# is Kafka Connect connectors on managed MSK Connect (design Decision Log 결정
# 변경 8): a Debezium MySQL source connector -> Amazon MSK -> our custom DSQL Sink
# Connector plugin -> Aurora DSQL. This tool is the **control plane**: it builds
# connector configs, seeds the source start offset from the Full Load watermark
# for a gapless handoff, monitors connector/task status, and surfaces connector/
# DLQ errors to the downloadable error log. It does NOT implement a sink consumer
# or any per-event apply loop (that is the Java connector plugin's job), and an
# LLM is never on the data plane (Req 12.15). All reads here are read-only and
# the source is never written (Property 1).


class ConnectorState(str, Enum):
    """Lifecycle state of a Kafka Connect connector/task (from DescribeConnector)."""

    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    FAILED = "FAILED"
    UNASSIGNED = "UNASSIGNED"


class ConnectorStatus(BaseModel):
    """Read-only status of one connector for monitoring (Req 12.9).

    ``lag_seconds`` and ``caught_up_to`` (sink consumer lag / cutover readiness)
    come from managed signals (CloudWatch / Debezium ``MilliSecondsBehindSource``),
    not computed here.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    state: ConnectorState
    tasks_total: int = Field(default=0, ge=0)
    tasks_failed: int = Field(default=0, ge=0)
    lag_seconds: Optional[float] = Field(default=None, ge=0.0)
    caught_up_to: Optional[datetime] = None


class DebeziumSourceConfig(BaseModel):
    """Tool-generated config for the managed Debezium MySQL source connector.

    The selected tables map to ``table_include_list``. ``snapshot_mode`` is chosen by
    :func:`mysql_snapshot_mode` (the bulk loader already loaded the rows, so neither mode
    re-reads them):

    - ``recovery`` when Start seeds a NEW start offset (the Full Load watermark, a newer
      Manual point, the first Start after Delete CDC infrastructure). The schema-history
      topic has never seen the binlog up to that offset, so Debezium rebuilds it from the
      source tables AS THEY ARE NOW and reads from the offset (gapless -- Property 11).
      That is correct only while the captured tables are unchanged since the offset, so
      Start CDC first compares them with the fingerprint recorded at the start point
      (``Watermark.table_fingerprints``).
    - ``schema_only`` when Start RESUMES a stopped stack's committed offset: Debezium
      replays its recorded schema history up to that offset and applies later DDL in
      binlog order, like a live change. It also starts a connector with nothing seeded.
      It dies ("The db history topic is missing") only when an offset exists and the
      history does not; the next Start then uses ``recovery`` (after the same check).

    See the cdc-stack template's source connector config for the full rationale.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    table_include_list: list[str] = Field(default_factory=list)
    snapshot_mode: Literal["recovery", "schema_only", "initial"] = "recovery"
    start_gtid: Optional[str] = None
    start_binlog_file: Optional[str] = None
    start_binlog_pos: Optional[int] = Field(default=None, ge=0)
    column_exclude_list: list[str] = Field(
        default_factory=list,
        description=(
            "Fully-qualified columns (db.table.column) dropped at capture via "
            "Debezium column.exclude.list -- oversized LOB columns whose values "
            "can exceed the Aurora DSQL 1 MiB per-value limit (spike H13). "
            "Maps to the cdc-stack ColumnExcludeList parameter. Empty = none."
        ),
    )
    message_key_columns: dict[str, list[str]] = Field(
        default_factory=dict,
        description=(
            "Per-table composite record-key override: {db.table: [leading, pk...]}. "
            "For a table whose TARGET has a composite primary key (leading column "
            "prepended), Debezium must key the change record on the SAME composite "
            "columns so the sink's ON CONFLICT / DELETE match the target key. Maps "
            "to Debezium message.key.columns; empty = key on the source PK "
            "(unchanged behavior). Start CDC moves the sink_keyable tables to "
            "SinkKeyColumns instead on infrastructure whose sink plugin reads it "
            "(choose_rekey_routing). The leading column is read from the source "
            "row/before-image, so it must NOT be in column_exclude_list."
        ),
    )
    sink_keyable: dict[str, list[str]] = Field(
        default_factory=dict,
        description=(
            "The message_key_columns tables whose composite key is the WHOLE source "
            "primary key plus at least one added column (sink_keyable_rekeys). On a stack "
            "whose sink plugin reads SinkKeyColumns, Start CDC keys their change records on "
            "the SOURCE primary key and has the sink write them by this composite key "
            "(choose_rekey_routing). Not a stack parameter itself."
        ),
    )
    require_tls: bool = Field(
        default=False,
        description="Debezium database.ssl.mode=required (the source's Require TLS).",
        exclude_if=lambda v: not v,
    )


class SinkConnectorConfig(BaseModel):
    """Tool-generated config for the custom DSQL Sink Connector plugin.

    The Python control plane only *builds* this config; the connector plugin (our
    Java artifact on MSK Connect) consumes it. Keying/idempotency knobs make the
    connector apply PK-keyed upsert/delete with DLQ quarantine (Req 12.3-12.6);
    OCC (40001) / server-unavailable (XX000) retry of each whole transaction (a <=3,000-row
    chunk, or one row in the record-by-record fallback) and the batching live in the plugin.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    topics: list[str] = Field(default_factory=list)
    pk_mode: Literal["record_key"] = "record_key"
    insert_mode: Literal["upsert"] = "upsert"
    delete_enabled: bool = True
    dlq_topic: str = Field(min_length=1)


class SchemaDriftKind(str, Enum):
    """The kind of schema mismatch a permanent sink rejection reveals.

    CDC does NOT propagate DDL: a source ``ALTER TABLE`` never changes the target,
    and the DDL event itself never reaches the sink. What DOES reach the sink is
    the first row written under the *new* source schema, whose column set no longer
    matches the target -- DSQL rejects it with a telltale SQLSTATE and the sink
    quarantines the row to the DLQ. Mapping that SQLSTATE back to a drift kind lets
    the tool surface "the schema changed" instead of an opaque quarantine.
    Detection only -- the recovery stays operator-driven (the tool never auto-alters the
    target: Property 6, no silent schema mutation). That recovery is a manual target
    ALTER to stop NEW rows being set aside, then, to backfill the ones already set aside,
    re-run Step 1 (Evaluation) + stop CDC + reload the table with 'Drop & reload': the
    Full Load's column list comes from the Step 1 inventory (so it would not even read
    the new column) and an append reload never rewrites a primary key the target already
    has, so a plain per-table Reload repairs neither half.

    Most kinds are SOURCE-side, but ``MISSING_TABLE`` is TARGET-side: the target table
    the sink writes to has gone away underneath a live stream. It is in this enum
    because it surfaces through the identical channel (a permanent rejection carrying a
    telltale SQLSTATE) and needs the same banner -- and because without it the most
    destructive case of all rendered as an anonymous poison row.
    """

    ADD_COLUMN = "add-column"      # 42703 undefined_column: source added a column the target lacks
    # 23502 not_null_violation: a NOT NULL target column got no value -- the record did not
    # carry it (a dropped or excluded column, or a PostgreSQL unchanged TOAST value). A 23502
    # whose record DID send the column (as NULL) is NULLABILITY_CHANGE instead, told apart by
    # the SQL template in the reason (see :func:`not_null_evidence`).
    DROP_COLUMN = "drop-column"
    # 42804 datatype_mismatch / 42883 undefined_function (a DELETE comparing a retyped key
    # column): the source changed a column's type incompatibly, or Schema Conversion gave it a
    # type the deployed sink plugin cannot write (edited_type_warning).
    TYPE_CHANGE = "type-change"
    MISSING_TABLE = "missing-table"  # 42P01 / 3F000: the TARGET table (or schema) is gone
    # 23505 unique_violation. NOT a schema change and not target-schema loss -- a KEY-MODEL
    # conflict, classified because it is the only signal that a row may have VANISHED from
    # the target (or kept a stale image). It is what an UPDATE to a re-keyed table's leading
    # key column can produce. Where the change records are keyed on the COMPOSITE key (CDC
    # infrastructure deployed by an earlier version), Debezium splits that UPDATE into
    # delete(old key) + create(new key), the two carry different keys so they land on
    # different partitions and tasks with no ordering between them, and while both key forms
    # coexist the uniqueness index over the ORIGINAL primary key rejects the insert. The sink
    # classifies 23505 as permanent, so the insert is dead-lettered with its offset committed;
    # if the delete then lands, the row is gone from the target with only this poison row to
    # show for it. Where they are keyed on the SOURCE primary key (G15, sink plugin v51+) the
    # UPDATE is one ordered record applied as delete-old + insert-new in one transaction, so it
    # arises only when the change does not carry the old value (PostgreSQL REPLICA IDENTITY
    # below FULL): the insert is dead-lettered and the old row stays.
    # The same split hits ANY table with a unique index besides its primary key (live, G23):
    # an UPDATE of the primary key is delete(old key) + create(new key) on different
    # partitions, and the create meets the old row on that index. Sink plugin v53+ holds such
    # a change on its partition for up to 5 minutes until the freeing change applies, so it
    # reaches the DLQ only when the conflict outlasts that (a value the target holds from
    # outside the stream, or a freeing change further behind); v52 and earlier dead-letter it
    # at once and the row goes missing once the old row's delete lands.
    UNIQUE_CONFLICT = "unique-conflict"  # 23505 unique_violation
    # 07006 invalid_parameter_type. Also not a schema change: the sink CANNOT BIND the value
    # at all, so EVERY insert and update for the table dead-letters -- certain, ongoing,
    # total row loss for as long as the stream runs. Classified because it was completely
    # invisible: an UPDATE dead-letter changes no row count, so the table reads
    # `src=15 tgt=15 missing=0 extra=0` while every value is stale, and under 50 records the
    # DLQ badge stays quiet.
    #
    # Live cause, on Aurora PostgreSQL 17.7: a source ARRAY column. Schema Conversion
    # substitutes `<t>[]` -> jsonb (DSQL has no array type), Debezium delivers the value as a
    # java.util.ArrayList under a `SchemaBuilder.array(...)` schema with NO logical name, so
    # the sink's converter passes it through untouched and `ps.setObject` hands pgjdbc a type
    # it cannot map. The Full Load is unaffected because it converts on the SOURCE, in SQL
    # (`CAST(to_jsonb(col) AS text)`), so only a str is ever bound -- the two write paths
    # differ in exactly one place: WHERE the array becomes JSON.
    UNBINDABLE_VALUE = "unbindable-value"  # 07006 invalid_parameter_type
    # A source TRUNCATE. Not a schema change and not a target-side loss -- the OPPOSITE of
    # every kind above: the target ends up with EXTRA rows, not missing ones. Classified
    # because it is otherwise completely silent. Debezium's `skipped.operations` defaults to
    # "t", so a source TRUNCATE produced no record at all (live-measured on PostgreSQL 17.7:
    # source 1 row, target 10 rows, permanently, with a flat SourceRecordPollRate for that
    # minute); both cdc-stack source connectors (PostgreSQL and MySQL) set `skipped.operations:
    # none`, and since Aurora DSQL has no TRUNCATE statement there is no correct apply, so the
    # sink dead-letters the event by name (DebeziumEvents.truncateNotApplicable). This is what
    # turns that single, sub-badge-threshold quarantine into a banner -- otherwise only
    # Validation's row count/checksum would ever report it, after the cut-over decision was
    # already being made.
    SOURCE_TRUNCATE = "source-truncate"  # sink code SOURCE_TRUNCATE (no SQLSTATE)
    # The sink's own PRE-WRITE refusal of a value Aurora DSQL would ACCEPT and silently
    # change, so there is no server error and no SQLSTATE (sink ValueFit, plugin v51+): a
    # number other than 0 or 1 for a boolean column (stored as true/false), more decimal
    # places than a numeric(p,s) keeps, or a fraction for an integer column (both rounded).
    # NOT always a DDL change: a MySQL TINYINT(1) can hold 2..127 with no ALTER at all, and a
    # type narrowed in Schema Conversion produces it too -- so the banner must not announce a
    # source schema change for it. Before the guard these values landed changed, with no
    # dead letter; only a CHECKSUM could see them.
    # Aurora DSQL's own 22001 (string longer than a varchar/char) and 22003 (number outside an
    # integer/numeric range) share this kind: the same "the column needs a type that holds the
    # value" cause and the same recreate remedy, and never a claim that the source changed a
    # type (ordinary data or a narrower Schema Conversion type raises them with no DDL).
    VALUE_DOES_NOT_FIT = "value-does-not-fit"  # sink code VALUE_DOES_NOT_FIT (no SQLSTATE)
    # 42P10 invalid_column_reference: no primary key or unique index matches the records'
    # ON CONFLICT key, so EVERY insert and update for the table is dead-lettered (deletes,
    # keyed by WHERE, still apply). The source primary key changed, or the table was
    # re-applied with another key than the deployed CDC infrastructure writes by. The value
    # is the source schema re-check's (G4) "key-change", so the two dedupe.
    KEY_CHANGE = "key-change"
    # 23502 where the record SENT the column, as NULL: the source column now allows NULL (or
    # Debezium could not convert the value). Never a map value -- only record evidence
    # (classify_schema_drift with the message) yields it. The value is the re-check's
    # "nullability-change".
    NULLABILITY_CHANGE = "nullability-change"
    # 23514 check_violation: a CHECK rejected a value -- usually the CHECK Schema Conversion
    # gives a MySQL ENUM / PostgreSQL enum column, after the source type gained a value.
    CHECK_VIOLATION = "check-violation"
    # 428C9 generated_always: the target column is GENERATED (made so in Schema Conversion
    # for a MySQL generated column), and the change records carry a value for it, so EVERY
    # insert and update for the table is rejected. Not a source change.
    GENERATED_COLUMN = "generated-column"


# SQLSTATE -> drift kind. Only rejections a source schema change explains map to drift;
# a per-VALUE data exception with no schema meaning does NOT (see classify_schema_drift).
# 42804 (datatype_mismatch) and 42883 (undefined_function: a DELETE comparing a retyped key
# column with the old type) are the type-change signal. 22001/22003 (a value its Aurora DSQL
# column cannot hold: too long / out of range) are grouped with the sink's own value-fit
# refusals, NEVER as a type-change claim -- ordinary data or a narrower Schema Conversion type
# raises them with no DDL at all. The rest of class 22 (22P02 malformed text, 22007/22008
# datetime, 22021, 22023, ...), 54000 and 23503 stay UNMAPPED: per-value bad data a recreate
# does not fix. They are still counted by the dead-letter ledger and held at Cut over.
# 42P10 means the records' ON CONFLICT key matches no unique key (the primary key changed),
# 23514 a CHECK rejected the value (usually a source ENUM gained a value).
#
# 42P01 (undefined_table) / 3F000 (undefined_schema) are the TARGET-side entry: they
# mean the table the sink writes to no longer exists, which happens when the target
# schema is dropped and recreated while the stream runs (a Schema Conversion REPLACE, or
# an out-of-band DROP). It is NOT transient by the sink's classifier, so every event for
# that table is dead-lettered with the offset committed and no retry -- a silent,
# per-table data hole. Unmapped, it rendered as an ordinary poison row: no banner, and
# under 50 records not even an amber DLQ badge.
#
# SOURCE_TRUNCATE and VALUE_DOES_NOT_FIT are the keys that are NOT a SQLSTATE: the sink refuses
# a source TRUNCATE, and a value its target column would silently change, before it sends
# anything to DSQL, so there is no server error and no SQLSTATE to report -- exactly like the
# oversized-value guard, whose synthetic OVERSIZED_VALUE_CODE is deliberately left UNMAPPED
# here. These two ARE mapped because the divergence each reports is real and invisible to
# every other CDC-time surface. The synthetic codes are non-5-character by construction, so
# none can ever collide with a real SQLSTATE.
_DRIFT_BY_SQLSTATE: dict[str, SchemaDriftKind] = {
    "42703": SchemaDriftKind.ADD_COLUMN,
    "23502": SchemaDriftKind.DROP_COLUMN,
    "42804": SchemaDriftKind.TYPE_CHANGE,
    "42883": SchemaDriftKind.TYPE_CHANGE,
    "42P01": SchemaDriftKind.MISSING_TABLE,
    "3F000": SchemaDriftKind.MISSING_TABLE,
    "23505": SchemaDriftKind.UNIQUE_CONFLICT,
    "07006": SchemaDriftKind.UNBINDABLE_VALUE,
    "42P10": SchemaDriftKind.KEY_CHANGE,
    "23514": SchemaDriftKind.CHECK_VIOLATION,
    "428C9": SchemaDriftKind.GENERATED_COLUMN,
    "22001": SchemaDriftKind.VALUE_DOES_NOT_FIT,
    "22003": SchemaDriftKind.VALUE_DOES_NOT_FIT,
    "SOURCE_TRUNCATE": SchemaDriftKind.SOURCE_TRUNCATE,
    "VALUE_DOES_NOT_FIT": SchemaDriftKind.VALUE_DOES_NOT_FIT,
}


# The column a 23502 names, from the server's PRIMARY message (the sink keeps only that):
# PostgreSQL 13+ ``null value in column "x" of relation "t" violates not-null constraint``,
# PostgreSQL 12 ``null value in column "x" violates not-null constraint``. The server prints
# the raw name (an embedded quote is NOT doubled), so the lookahead, not a closing quote,
# ends it. Unverified on Aurora DSQL (its wording is not documented): an unfamiliar message
# simply yields no column, and the record keeps the neutral DROP_COLUMN label.
_NOT_NULL_COLUMN = re.compile(
    r'null value in column "(?P<column>.+?)"(?= of relation "| violates not-null constraint)'
)
# The sink's rendered INSERT head (DsqlDialect.upsertSql): ``INSERT INTO "s"."t" (`` with
# every identifier double-quoted and an embedded quote doubled.
_SQL_TEMPLATE_MARK = " | sql: "
_INSERT_HEAD = re.compile(r'INSERT INTO (?:"(?:[^"]|"")*"\.)*"(?:[^"]|"")*" \(')


def not_null_evidence(message: Optional[str]) -> tuple[Optional[str], Optional[bool]]:
    """What a 23502 dead-letter reason proves: ``(column, sent)``. Pure.

    ``column`` is the NOT NULL column the server named, ``sent`` whether the record's INSERT
    column list (the sink's SQL template, ``... | sql: INSERT INTO ... (cols) VALUES ...``)
    carries it: ``True`` -- the record SENT it, as NULL (the source column now allows NULL,
    or Debezium could not convert the value); ``False`` -- it did not (a dropped or excluded
    column, or a PostgreSQL TOAST value an update left unchanged). ``(None, None)`` when no
    column is named (an older sink, a non-PostgreSQL wording), ``(column, None)`` when the
    template is absent or was cut before ``) VALUES (`` by the 2000-character message bound.
    Matching is case-exact, like the sink's quoted identifiers. Linear ``str.find`` plus two
    anchored regexes over at most the bounded message; value-free (identifiers only).
    """
    if not message:
        return None, None
    named = _NOT_NULL_COLUMN.search(message)
    if named is None:
        return None, None
    column = named.group("column")
    mark = message.find(_SQL_TEMPLATE_MARK + "INSERT INTO ")
    if mark < 0:
        return column, None
    head = _INSERT_HEAD.match(message, mark + len(_SQL_TEMPLATE_MARK))
    if head is None:
        return column, None
    end = message.find(") VALUES (", head.end() - 1)
    if end < 0:
        return column, None
    columns = message[head.end() - 1 : end + 1]  # "(" + the quoted column list + ")"
    quoted = '"' + column.replace('"', '""') + '"'
    sent = any(
        piece in columns
        for piece in (f"({quoted},", f"({quoted})", f", {quoted},", f", {quoted})")
    )
    return column, sent


# How long a cdc-stack DELETE takes, and WHY -- the single source of truth, because the
# estimate was written out at eight UI/doc sites that disagreed with each other for the same
# operation ("~15-25 min", "up to ~20 min", "~15-45 min", "~45 min") and every one of them was
# ENGINE-BLIND.
#
# The wall clock is dominated by ONE resource: the in-VPC offset-seeder Lambda. AWS reclaims a
# VPC-attached function's hyperplane ENIs asynchronously, and they pin the connector security
# group and the owned subnets until they are gone -- measured at 18m30s, against MSK
# Serverless's own 93s (both recorded in deploy/cdc-stack/cdc-stack.yaml). Everything else --
# connectors, plugins, worker configs, the IAM role, the log group, the SG rules -- deletes in
# well under a minute.
#
# That Lambda is NOT always there. Its CloudFormation condition chain requires
# ``IsMySqlSource`` AND ``SeedMode=Lambda``, and a PostgreSQL stack is forced to the
# no-Lambda path (``SeedByExternal = Or(SeedMode=External, IsPostgresSource)``; the app
# hard-codes ``seed_mode="external"`` for PostgreSQL in ``build_pg_cdc_infra_params``). So a
# PostgreSQL teardown -- and equally a MySQL teardown that seeded externally -- has no ENI
# reclamation to wait for and finishes in a couple of minutes. Live-measured on a real
# PostgreSQL stack: submitted 10:55:57, "CDC infrastructure deleted" 10:58:04.
CDC_TEARDOWN_ESTIMATE_WITH_SEEDER = "~15-25 min"
CDC_TEARDOWN_ESTIMATE_NO_SEEDER = "~2-5 min"


def cdc_teardown_estimate(*, has_seeder_lambda: Optional[bool]) -> str:
    """Return the wall-clock estimate for deleting the cdc-stack. Pure.

    ``has_seeder_lambda`` is whether the deployed stack contains the in-VPC offset-seeder
    Lambda -- the only slow resource in the teardown. ``None`` means the caller cannot tell
    (a surface with no engine/seed-mode in reach), and gets a range covering both, which is
    still an improvement on the four mutually inconsistent fixed numbers it replaces.
    """
    if has_seeder_lambda is None:
        return f"{CDC_TEARDOWN_ESTIMATE_NO_SEEDER.rstrip()} to {CDC_TEARDOWN_ESTIMATE_WITH_SEEDER.lstrip('~')}"
    return (
        CDC_TEARDOWN_ESTIMATE_WITH_SEEDER
        if has_seeder_lambda
        else CDC_TEARDOWN_ESTIMATE_NO_SEEDER
    )


def cdc_teardown_reason(*, has_seeder_lambda: Optional[bool]) -> str:
    """Return the WHY that goes with :func:`cdc_teardown_estimate`. Pure.

    Naming the cause is what makes a long wait legible as progress rather than a hang -- and
    saying it only when it applies is what stops a PostgreSQL operator being told to expect
    20 minutes of ENI cleanup for a Lambda their stack never had.
    """
    if has_seeder_lambda is False:
        return (
            "this stack has no in-VPC seeder Lambda, so there are no network interfaces to "
            "wait for"
        )
    if has_seeder_lambda:
        return "the in-VPC seeder Lambda's network interfaces take time to detach"
    return (
        "a stack with the in-VPC seeder Lambda waits for its network interfaces to detach; "
        "one without it finishes in a couple of minutes"
    )


def stack_has_seeder_lambda(
    source_type: Optional[SourceType], seed_mode: Optional[str]
) -> bool:
    """Does a cdc-stack for this engine/seed mode contain the offset-seeder Lambda? Pure.

    Mirrors the template's own condition chain (``DeploySeederFunctionLambda`` =
    ``IsMySqlSource`` AND ``SeedMode=Lambda``). PostgreSQL is always externally seeded, so it
    never has the Lambda whatever the seed-mode value says.
    """
    if source_type is not None and source_type is not SourceType.MYSQL:
        return False
    return (seed_mode or "lambda").strip().lower() == "lambda"


def cdc_start_seed_mode(source_type: SourceType, host_seed_mode: str) -> str:
    """Engine-aware CDC-Start SeedMode -- ONE source of truth shared with the infra build. Pure.

    A PostgreSQL cdc-stack is ALWAYS created ``SeedMode=External`` (no in-VPC offset-seeder
    Lambda; it resumes from a logical replication slot, and ``build_pg_cdc_infra_params``
    hard-codes ``seed_mode="external"``). The External path does its Kafka prep -- creating
    the pinned offset / DLQ / per-table data topics + seeding the offset -- **in-process at
    Start** (``run_cdc_start``'s ``if seed_mode == "external"`` branch). So Start MUST also
    use ``"external"`` for a PostgreSQL source, derived from the SOURCE ENGINE and NOT from
    the host's ``cdc_seed_mode``: on a host whose ``cdc_seed_mode`` is the default (not
    external) that branch would be skipped, the topics never created, and PG CDC never
    streams. MySQL keeps deriving from the host config (the in-VPC EC2 host sets
    ``external``; Fargate/local -> ``lambda``), so MySQL behavior is unchanged.
    """
    if source_type is SourceType.POSTGRES:
        return "external"
    return host_seed_mode


UNSEEDED_START_HEADER = "This deployment of the tool cannot start this CDC stack"


def unseeded_start_refusal(
    seed_mode: str, stack_name: str, current_parameters: "Optional[Mapping[str, object]]"
) -> Optional[str]:
    """Why a first Start CDC with ``seed_mode`` would leave the start position and the CDC
    topics to nobody, or ``None``. Pure.

    A MySQL stack created ``SeedMode=External`` (the single EC2 host) has no seeder Lambda:
    the app that starts it prepares Kafka itself. A Fargate or local app leaves that to the
    Lambda, so neither happens, and the source connector fails minutes later. A Start does not
    switch the mode: both sink variants use one connector name. A stack that was started
    before has its topics and position, so any deployment may start it again.
    """
    params = current_parameters or {}
    if (
        seed_mode == "external"
        or str(params.get("SeedMode") or "") != "External"
        or str(params.get("EngineType") or "mysql") != "mysql"
        or cdc_stack_params_started(params)
    ):
        return None
    return (
        f"'{stack_name}' was deployed by the tool on an EC2 host. For such a stack, the tool on "
        "that host prepares the CDC topics and the start position itself, and this deployment "
        "of the tool cannot. No connectors were created. Start CDC from the EC2 host that "
        "deployed it. Or choose Delete CDC infrastructure on the CDC step, deploy it again "
        "from here, and then Start CDC."
    )


def classify_schema_drift(
    error_code: Optional[str], message: Optional[str] = None
) -> Optional[SchemaDriftKind]:
    """Map a sink-quarantine SQLSTATE (or synthetic sink code) to a drift kind, else ``None``.

    Pure: the single source of truth for "which code means which drift" -- the banner, the
    dead-letter ledger, :attr:`CdcConnectorError.drift_kind`, the gate and the AI payload all
    go through it. The keys of ``_DRIFT_BY_SQLSTATE``:

    * ``42703`` (a column the target lacks -> ADD COLUMN: added or renamed at the source);
    * ``23502`` (a NOT NULL target column got no value -> DROP COLUMN), refined below;
    * ``42804`` datatype_mismatch, and ``42883`` (a DELETE comparing a retyped key column)
      -> TYPE CHANGE;
    * ``42P01`` / ``3F000`` (the TARGET table or schema is gone -> MISSING TABLE);
    * ``23505`` (a unique index rejected the row -> UNIQUE CONFLICT);
    * ``07006`` (the sink could not bind a value -> UNBINDABLE VALUE);
    * ``42P10`` (no unique key matches the records' ON CONFLICT key -> KEY CHANGE);
    * ``23514`` (a CHECK rejected the value -> CHECK VIOLATION);
    * ``428C9`` (a value sent for a generated column -> GENERATED COLUMN);
    * ``22001`` / ``22003`` (too long / out of range for the Aurora DSQL column) and the
      sink's synthetic ``VALUE_DOES_NOT_FIT`` -> VALUE DOES NOT FIT;
    * the synthetic ``SOURCE_TRUNCATE`` -> SOURCE TRUNCATE.

    The 23502 split: with ``message`` (the dead-letter reason) given and
    :func:`not_null_evidence` proving the record SENT the named column (as NULL), the kind is
    NULLABILITY_CHANGE; anything less (no message, no column named, the SQL template absent or
    cut) keeps DROP_COLUMN, whose label is neutral ("a NOT NULL column got no value"). A
    code-only call is therefore unchanged.

    The class-22 split: 22001/22003 join VALUE_DOES_NOT_FIT -- the column needs a type that
    holds the value, the same recreate remedy as the sink's own refusals -- and are NEVER a
    type change (ordinary data raises them with no DDL; mapping them to TYPE_CHANGE once fired
    a false "source changed a column's type" banner). The rest of class 22 (``22P02``,
    ``22007``/``22008``, ``22021``, ``22023``, ...), ``54000``, ``23503`` and any other unknown
    or ``None`` code return ``None``: an ordinary quarantine, still counted by the ledger and
    held at Cut over.
    """
    if not error_code:
        return None
    code = error_code.strip().upper()
    kind = _DRIFT_BY_SQLSTATE.get(code)
    if (
        kind is SchemaDriftKind.DROP_COLUMN
        and message
        and not_null_evidence(message)[1] is True
    ):
        return SchemaDriftKind.NULLABILITY_CHANGE
    return kind


class CdcConnectorError(BaseModel):
    """A read-only connector task failure or DLQ record for error surfacing.

    Credential-free (Property 7): ``table`` names the affected table/topic (or
    connector), ``message`` is an English reason, and ``error_code`` is an
    optional SQLSTATE-like code. ``occurred_at`` is provided by the source when
    known; otherwise the orchestrator stamps the current time. For a DLQ record
    the ``message`` may carry the failed row's primary key (``... | pk: id=14``):
    PK column names always, surrogate PK values (integer / UUID) only, and any
    natural-key value that may be sensitive withheld -- so still no arbitrary row
    values.
    """

    model_config = ConfigDict(extra="forbid")

    table: str = Field(min_length=1)
    message: str = Field(min_length=1)
    error_code: Optional[str] = None
    # The failed row's PK, the DML op, and the Kafka coordinates -- promoted out of the free
    # text because an operator cannot decide a recovery from prose. ``op`` is what splits the
    # two recoveries: a quarantined INSERT/UPDATE converges by re-reading the source's current
    # row, a quarantined DELETE never can (the row is gone from the source, so no source query
    # reveals that the target still holds it). ``topic``/``partition``/``offset`` locate the
    # ORIGINAL record on the dead-letter topic, which for a quarantined DELETE is the only
    # place that row still exists. All None on a record from a sink older than plugin v43, or
    # from a path with no op to report -- never guessed.
    pk: Optional[str] = None
    op: Optional[str] = None
    topic: Optional[str] = None
    partition: Optional[int] = None
    offset: Optional[int] = None
    occurred_at: Optional[datetime] = None

    @property
    def drift_kind(self) -> Optional[SchemaDriftKind]:
        """The source-schema-drift kind this error reveals (from ``error_code``, and for a
        23502 the record shape its ``message`` proves), or ``None`` for an ordinary
        quarantine. Derived, not stored -- :func:`classify_schema_drift` is the single source
        of truth."""
        return classify_schema_drift(self.error_code, self.message)


# Read-only suppliers of monitoring/error data. Injected so the control plane is
# unit-testable with fakes and never reaches AWS/MSK; a real wiring would read
# MSK Connect DescribeConnector + CloudWatch (status) and connector task state /
# DLQ topic (errors). Absent sources mean "no pipeline deployed yet".
StatusSource = Callable[[], Sequence[ConnectorStatus]]
ErrorSource = Callable[[], Sequence[CdcConnectorError]]


# cdc-stack deploy naming convention -- the SINGLE source of truth shared by
# the parameter generator (build_cdc_stack_params) and the connector-scoping
# filter in the UI. These must match deploy/cdc-stack/cdc-stack.yaml, where the
# connectors are named ``${AWS::StackName}-debezium-source`` / ``-dsql-sink`` and
# per-table topics are ``<TopicPrefix>.<db>.<table>`` (TopicPrefix default
# ``dsqlcdc``). Defining them once keeps "which connectors are mine" deterministic.
CDC_DEFAULT_STACK_NAME = "dsql-cdc-stack"
CDC_DEFAULT_TOPIC_PREFIX = "dsqlcdc"
CDC_DEFAULT_DLQ_TOPIC = "dsql-sink-dlq"
CDC_SOURCE_SUFFIX = "-debezium-source"
CDC_SINK_SUFFIX = "-dsql-sink"

# --- CDC throughput smart defaults ------------------------------------------
# The connector-scaling knobs (MSK Connect MCUs, sink tasks.max, per-table topic
# partition count) are NOT surfaced in the UI: partition count is IRREVERSIBLE
# (a topic's partitions can only be increased, never decreased -- and only by
# recreating the MSK cluster in practice), the knobs interact non-trivially, and
# a CDC connector change is a 15-20 min redeploy (unlike Full Load, there is no
# cheap retune loop). So the tool INFERS them from the one input it has -- the
# number of captured tables -- and an operator who truly needs to override can
# set an env var. This mirrors the product principle "infer anything that can be
# inferred instead of asking".
#
# The model is grounded in a throughput test (2026-07-08):
#   * Debezium (source) is single-task per MySQL server (one binlog stream); with
#     the v14 producer tuning it sustains ~30k rec/s and is NOT the bottleneck.
#   * The sink is DSQL-write-latency-bound. Throughput scales with the number of
#     partitions consumed in parallel (one sink task per partition), but only
#     SUBLINEARLY -- 4->8 partitions gave ~1.4x, not 2x, as concurrent upserts to
#     one table start contending in DSQL. So total effective sink parallelism is
#     capped at CDC_MAX_SINK_PARALLELISM; beyond that, more partitions mostly add
#     cost (MCU) without throughput.
#   * total effective parallelism = partitions_per_topic * num_tables (each table
#     is its own topic). When there are few tables we raise partitions_per_topic
#     to reach the cap; when there are many tables the tables themselves provide
#     the parallelism, so 1 partition each suffices.
CDC_MAX_SINK_PARALLELISM = 8  # effective sink-task ceiling before DSQL contention
CDC_DEFAULT_MCU_COUNT = 2  # MSK Connect MCUs per worker (cost-conscious default)
# Sink MCUs, sized SEPARATELY from the source (CDC_DEFAULT_MCU_COUNT above). The sink
# is the CPU-bound half -- once the per-row round-trips were removed it ran ~80% CPU /
# ~21,000 rows/s at 4 MCU -- while the single-task Debezium source has spare CPU. This
# must stay equal to the cdc-stack template's ``SinkMcuCount`` default: for a stack
# deployed before the tool began passing the parameter, CloudFormation reports the
# template default, and any other value here would read as a config change and bounce
# both RUNNING connectors on the next Start CDC. Unlike the source's, this one IS
# operator-tunable (config.cdc_sink_mcu_count / Settings -> Performance -> CDC).
CDC_DEFAULT_SINK_MCU_COUNT = 4
# Env overrides (read fresh, DSQL_MIGRATOR_ prefix). Empty/invalid -> smart default.
CDC_ENV_SINK_TASKS_MAX = "DSQL_MIGRATOR_CDC_SINK_TASKS_MAX"
CDC_ENV_MCU_COUNT = "DSQL_MIGRATOR_CDC_MCU_COUNT"
CDC_ENV_TOPIC_PARTITIONS = "DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS"
# ConnectorMcuCount is an AllowedValues enum in the template; keep overrides legal.
_CDC_ALLOWED_MCU = (1, 2, 4, 8)


@dataclass(frozen=True)
class CdcScalingDefaults:
    """The inferred (or overridden) CDC connector-scaling knobs for a deploy.

    ``source`` is the effect on the two connectors that actually matters:
    ``partitions_per_topic`` fixes the per-table topic partition count (set once,
    irreversibly, at create), ``sink_tasks_max`` the sink write parallelism, and
    ``mcu_count`` the MSK Connect compute per worker.
    """

    partitions_per_topic: int
    sink_tasks_max: int
    mcu_count: int
    num_tables: int


def _cdc_env_int(env: Mapping[str, str], key: str) -> Optional[int]:
    """Return a positive int override from ``env[key]``, or None if unset/invalid."""
    raw = (env.get(key) or "").strip()
    if not raw:
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value >= 1 else None


def compute_cdc_scaling_defaults(
    num_tables: int, env: Optional[Mapping[str, str]] = None
) -> CdcScalingDefaults:
    """Infer the CDC connector-scaling knobs from the captured-table count.

    Pure. ``num_tables`` is the number of tables being captured (one Kafka topic
    each). Env overrides (:data:`CDC_ENV_SINK_TASKS_MAX` /
    :data:`CDC_ENV_MCU_COUNT` / :data:`CDC_ENV_TOPIC_PARTITIONS`) take precedence
    when set to a valid positive integer; the MCU override is additionally snapped
    to the template's AllowedValues (1/2/4/8).

    Smart default (see :data:`CDC_MAX_SINK_PARALLELISM`): pick the smallest
    partitions-per-topic that brings total parallelism (partitions * tables) up to
    the sink cap, so few-table captures still parallelise while many-table
    captures use 1 partition each. ``sink_tasks_max`` matches total parallelism (a
    sink task can only consume up to the partition count anyway).
    """
    source = os.environ if env is None else env
    tables = max(1, int(num_tables))

    # Partitions per topic: reach the sink-parallelism cap when tables are few.
    part_override = _cdc_env_int(source, CDC_ENV_TOPIC_PARTITIONS)
    if part_override is not None:
        partitions = part_override
    else:
        # ceil(cap / tables), but never below 1 -- so tables>=cap -> 1 each.
        partitions = max(1, -(-CDC_MAX_SINK_PARALLELISM // tables))

    total_parallelism = min(partitions * tables, CDC_MAX_SINK_PARALLELISM)

    tasks_override = _cdc_env_int(source, CDC_ENV_SINK_TASKS_MAX)
    sink_tasks_max = tasks_override if tasks_override is not None else total_parallelism

    mcu_override = _cdc_env_int(source, CDC_ENV_MCU_COUNT)
    if mcu_override is not None and mcu_override in _CDC_ALLOWED_MCU:
        mcu_count = mcu_override
    else:
        mcu_count = CDC_DEFAULT_MCU_COUNT

    return CdcScalingDefaults(
        partitions_per_topic=partitions,
        sink_tasks_max=sink_tasks_max,
        mcu_count=mcu_count,
        num_tables=tables,
    )


# --- Size-proportional partition plan (skewed-workload fix) -----------------
#
# compute_cdc_scaling_defaults spreads partitions UNIFORMLY, which assumes write
# load is even across tables. When tables >= CDC_MAX_SINK_PARALLELISM the uniform
# default collapses to 1 partition per topic, and a Kafka topic with 1 partition
# is consumed by at most ONE sink task -- so a "hot" table (a few tables carrying
# most of the writes, e.g. a sysbench run) is serialized on a single task while
# the rest sit idle. This plan instead gives the hot tables MORE partitions (by
# scan-free row-count estimate) so each streams across several tasks in parallel,
# leaving small tables at 1. It is a no-op under uniform load (nothing is elevated)
# and is gated to the many-tables regime where the uniform default actually hurts.
#
# Partitions are discretized into a FIXED tier set so the plan maps onto a small,
# bounded number of Debezium ``topic.creation`` groups (the CloudFormation
# template carries a fixed number of group blocks). 4 is the per-table ceiling:
# the 2026-07-08 throughput test showed a single table's gain flattens past ~4
# partitions (4->8 was only ~1.4x) as concurrent upserts to one table contend in
# DSQL, so more partitions on one table mostly add MCU cost without throughput.
CDC_PARTITION_TIERS = (2, 4)  # elevated per-table partition counts (>1); default 1
# A table is elevated when its estimated rows, as a multiple of the AVERAGE
# captured table's rows ("excess over fair share" = rows * num_tables / total),
# cross these thresholds. 1.0 == an average-sized table; only clearly-dominant
# tables are lifted, so an even workload keeps 1 partition each. Highest first.
_CDC_TIER_THRESHOLDS = ((4.0, 4), (2.0, 2))


@dataclass(frozen=True)
class CdcTopicGroup:
    """One Debezium ``topic.creation`` group: a partition count + its topics.

    ``name`` is the group name used in the connector config (``p2`` / ``p4``);
    ``topics`` are the fully-qualified topic names (``<prefix>.<db>.<table>``)
    that should be auto-created with ``partitions`` partitions.
    """

    name: str
    partitions: int
    topics: tuple[str, ...]


@dataclass(frozen=True)
class CdcPartitionPlan:
    """A size-proportional per-topic partition allocation for a skewed workload.

    ``partitions_by_topic`` is the full topic->partition map; ``groups`` are just
    the elevated tiers (>1 partition) that have at least one topic, rendered as
    Debezium ``topic.creation`` groups; tier-1 topics use ``default_partitions``.
    ``sink_tasks_max`` sizes the sink so the elevated partitions can be consumed
    concurrently (capped for cost); ``total_partitions`` is the sum across topics.
    """

    partitions_by_topic: dict[str, int]
    default_partitions: int
    groups: tuple[CdcTopicGroup, ...]
    sink_tasks_max: int
    total_partitions: int


def compute_cdc_partition_plan(
    row_counts_by_topic: Mapping[str, int],
    *,
    one_partition: "Container[str]" = (),
    env: Optional[Mapping[str, str]] = None,
) -> Optional[CdcPartitionPlan]:
    """Allocate Kafka topic partitions proportional to per-table size, or ``None``.

    ``row_counts_by_topic`` maps each captured table's topic name to its estimated
    row count (scan-free ``information_schema`` estimates are fine -- only the
    RELATIVE sizes matter). Returns a :class:`CdcPartitionPlan` when a hot table is
    worth elevating, else ``None`` so the caller falls back to the uniform
    :func:`compute_cdc_scaling_defaults`. A topic of ``one_partition`` keeps 1, whatever its
    size. Pure. Returns ``None`` (uniform) when:

    * an explicit ``DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS`` override is set (the
      operator asked for a fixed uniform count);
    * fewer than :data:`CDC_MAX_SINK_PARALLELISM` tables -- the uniform default
      already gives each topic several partitions in that regime;
    * no usable size signal (empty / all-zero counts); or
    * load is even (no table crosses a tier threshold), so 1 each is already right.
    """
    source = os.environ if env is None else env
    if _cdc_env_int(source, CDC_ENV_TOPIC_PARTITIONS) is not None:
        return None

    counts = {t: max(0, int(c)) for t, c in row_counts_by_topic.items() if t}
    num_tables = len(counts)
    if num_tables < CDC_MAX_SINK_PARALLELISM:
        return None
    total_rows = sum(counts.values())
    if total_rows <= 0:
        return None

    fair_share = 1.0 / num_tables
    partitions_by_topic: dict[str, int] = {}
    elevated = False
    for topic, rows in counts.items():
        excess = (rows / total_rows) / fair_share  # 1.0 == an average-sized table
        partitions = 1
        for min_excess, tier in _CDC_TIER_THRESHOLDS:  # highest tier first
            if excess >= min_excess and topic not in one_partition:
                partitions = tier
                elevated = True
                break
        partitions_by_topic[topic] = partitions
    if not elevated:
        return None

    groups: list[CdcTopicGroup] = []
    for tier in sorted(set(CDC_PARTITION_TIERS)):
        topics = tuple(
            sorted(t for t, p in partitions_by_topic.items() if p == tier)
        )
        if topics:
            groups.append(CdcTopicGroup(name=f"p{tier}", partitions=tier, topics=topics))

    total_partitions = sum(partitions_by_topic.values())
    tasks_override = _cdc_env_int(source, CDC_ENV_SINK_TASKS_MAX)
    sink_tasks_max = (
        tasks_override
        if tasks_override is not None
        else min(total_partitions, CDC_MAX_SINK_PARALLELISM)
    )
    return CdcPartitionPlan(
        partitions_by_topic=partitions_by_topic,
        default_partitions=1,
        groups=tuple(groups),
        sink_tasks_max=sink_tasks_max,
        total_partitions=total_partitions,
    )


# Every cdc-stack name MUST start with one of two accepted prefixes. The CANONICAL,
# source-neutral prefix is "dsql-cdc-" (the tool now migrates MySQL AND PostgreSQL
# sources, so a "mysql-" name is misleading); NEW stacks are always built with it.
# The LEGACY prefix "mysql-dsql-cdc-" is STILL accepted so existing deployments keep
# working (their stacks were created under the old name and must remain discoverable
# / adoptable / manageable). The deploy role's IAM scopes BOTH families
# (see deploy/cloudformation.yaml CdcDeployRole) so one app can run many cdc-stacks
# concurrently (one per source DB) -- but only within these two families. Enforcing a
# prefix here keeps the tool's stack names inside the role's authority and out of the
# parent app stack's namespace.
CDC_STACK_NAME_PREFIX = "dsql-cdc-"
CDC_STACK_NAME_LEGACY_PREFIX = "mysql-dsql-cdc-"
# CloudFormation stack names: letters/digits/hyphens, start with a letter, <=128.
_CDC_STACK_NAME_RE = re.compile(r"^[a-zA-Z][-a-zA-Z0-9]*$")
CDC_STACK_NAME_MAX_LEN = 128


def cdc_stack_name_is_valid(name: str) -> bool:
    """True when ``name`` is a usable cdc-stack name within the deploy role's scope.

    A name is valid when it starts with EITHER the canonical
    :data:`CDC_STACK_NAME_PREFIX` (``dsql-cdc-``) OR the legacy
    :data:`CDC_STACK_NAME_LEGACY_PREFIX` (``mysql-dsql-cdc-``), has at least one
    character after that prefix, uses only the CloudFormation stack charset
    (letters, digits, hyphens; leading letter), and is at most
    :data:`CDC_STACK_NAME_MAX_LEN` characters. The prefix requirement is what keeps
    a name inside the ``dsql-cdc-*`` / ``mysql-dsql-cdc-*`` IAM families the deploy
    role grants; a name outside both would deploy resources the role cannot manage
    (AccessDenied). Accepting the legacy prefix keeps a previously-persisted
    ``mysql-dsql-cdc-*`` name (and existing deployments) valid.
    """
    if not name or len(name) > CDC_STACK_NAME_MAX_LEN:
        return False
    prefix = next(
        (p for p in (CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX)
         if name.startswith(p)),
        None,
    )
    if prefix is None:
        return False
    if len(name) <= len(prefix):
        return False  # prefix only, no distinguishing suffix
    return bool(_CDC_STACK_NAME_RE.match(name))


def cdc_stack_name_suffix(name: Optional[str]) -> str:
    """Return the part of a cdc-stack name AFTER whichever prefix it carries.

    The UI edits only this suffix (the prefix is shown fixed), so a user can never
    type a name outside the ``dsql-cdc-*`` / ``mysql-dsql-cdc-*`` families. Strips
    whichever of the two prefixes matches: ``dsql-cdc-orders`` -> ``orders``, the
    default ``dsql-cdc-stack`` -> ``stack``, and a legacy ``mysql-dsql-cdc-orders``
    -> ``orders``. A name without either prefix (shouldn't happen) yields the whole
    name; ``None`` yields the default suffix. Pure.
    """
    full = (name or CDC_DEFAULT_STACK_NAME)
    for prefix in (CDC_STACK_NAME_PREFIX, CDC_STACK_NAME_LEGACY_PREFIX):
        if full.startswith(prefix):
            return full[len(prefix):]
    return full


def build_cdc_stack_name(suffix: str) -> Optional[str]:
    """Build a full cdc-stack name from a user-entered suffix, or None if invalid.

    Prepends the CANONICAL (source-neutral) prefix :data:`CDC_STACK_NAME_PREFIX`
    (``dsql-cdc-``) and validates the whole name, so the UI can offer a suffix-only
    field: ``orders`` -> ``dsql-cdc-orders``. NEW stacks are always built with the
    canonical prefix (the legacy ``mysql-dsql-cdc-`` is only ACCEPTED, never minted).
    Returns ``None`` when the resulting name is invalid (e.g. the suffix has illegal
    characters or is empty), so the caller can keep the current name and explain the
    rule. Pure.
    """
    candidate = CDC_STACK_NAME_PREFIX + (suffix or "").strip()
    return candidate if cdc_stack_name_is_valid(candidate) else None


# Rough hourly USD cost components for the CDC pipeline while it is deployed.
# Order-of-magnitude figures for us-east-1 (2025), NOT a quote -- pricing varies by
# region and (for MSK Serverless / NAT data processing) by actual throughput. Used
# only to give the operator a ballpark before they create billable resources.
#   - MSK Serverless: ~$0.75/hr base per cluster (partition-hours + storage extra).
#   - MSK Connect:    ~$0.11/hr per MCU, two connectors at 1 MCU each = ~$0.22/hr.
#   - NAT gateway:    ~$0.045/hr per gateway (one), plus per-GB data processing.
# This tool runs CDC only for the duration of a migration cut-over, so the estimate
# is expressed per HOUR (not per month). Kept as a function so it is unit-testable
# and the caveat travels with the number.
_CDC_HOURLY_USD = {
    "msk_serverless": 0.75,
    "nat_gateway": 0.045,
}
# MSK Connect bills per MCU-hour (~$0.11 in us-east-1). The estimate must track the
# ACTUAL deployed compute -- the source connector's MCUs (CDC_DEFAULT_MCU_COUNT) PLUS
# the sink's (CDC_DEFAULT_SINK_MCU_COUNT) -- not a flat "two connectors at 1 MCU each":
# the defaults deploy 2 + 4 = 6 MCU, so a flat 0.22 understated MSK Connect ~3x and the
# whole estimate ~30-40%, the opposite of the cost/footprint-awareness principle.
_MSK_CONNECT_USD_PER_MCU_HOUR = 0.11


@dataclass(frozen=True)
class CdcCostEstimate:
    """A ballpark hourly cost for a deployed CDC pipeline (NOT a quote)."""

    hourly_low_usd: float
    hourly_high_usd: float
    includes_nat: bool
    caveat: str


def estimate_cdc_hourly_cost(
    *,
    includes_nat: bool = True,
    source_mcu: int = CDC_DEFAULT_MCU_COUNT,
    sink_mcu: int = CDC_DEFAULT_SINK_MCU_COUNT,
) -> CdcCostEstimate:
    """Return a rough hourly USD range for a running CDC pipeline.

    ``includes_nat`` adds the NAT gateway base when the stack creates its own NAT
    (it is omitted when existing NAT-egress subnets are reused). ``source_mcu`` /
    ``sink_mcu`` are the deployed MSK Connect MCUs (defaulting to the deploy defaults),
    so the MSK Connect component tracks the real compute (2 + 4 = 6 MCU by default)
    rather than a flat two. The range pads the base figure by ~40% on the high side to
    acknowledge throughput-driven costs (MSK Serverless partition-hours/storage, NAT
    data processing) that a flat base cannot capture. Pure; the caveat makes the
    estimate's nature clear.
    """
    msk_connect = (int(source_mcu) + int(sink_mcu)) * _MSK_CONNECT_USD_PER_MCU_HOUR
    hourly = _CDC_HOURLY_USD["msk_serverless"] + msk_connect
    if includes_nat:
        hourly += _CDC_HOURLY_USD["nat_gateway"]
    low = round(hourly, 2)
    high = round(hourly * 1.4, 2)
    caveat = (
        "Rough estimate for us-east-1 while deployed — actual cost varies by region "
        "and throughput (MSK Serverless partition-hours/storage, NAT data "
        "processing). Billing accrues only while the CDC infrastructure is deployed; "
        "delete it after cut-over to stop charges."
    )
    return CdcCostEstimate(
        hourly_low_usd=low,
        hourly_high_usd=high,
        includes_nat=includes_nat,
        caveat=caveat,
    )


class MysqlStartFacts(NamedTuple):
    """What a MySQL Start CDC knows about the stack it is about to start (pure data).

    ``resumes``: the start continues the stack's COMMITTED offset (the stack streamed,
    was stopped, and the offered seed is at or before where it was last seeded from), so
    nothing new is seeded. ``live_mode``: the ``SnapshotMode`` of a stack whose connectors
    exist (running, or a partial pipeline Retry CDC completes), else ``None``.
    ``history_missing``: a schema_only resume of this stack already failed because its
    Debezium schema history is missing.
    """

    resumes: bool = False
    live_mode: Optional[str] = None
    history_missing: bool = False


_MYSQL_SNAPSHOT_MODES = ("recovery", "schema_only")


def mysql_snapshot_mode(can_seed_offset: bool, facts: Optional[MysqlStartFacts]) -> str:
    """The Debezium ``snapshot.mode`` a MySQL Start CDC sends. Pure; ONE rule for the
    connector-config preview, Start CDC and its worker-thread re-check.

    Evaluated in order:

    1. A stack whose connectors exist keeps its live mode: changing ``SnapshotMode`` would
       make Start re-create RUNNING connectors (``config_changed``), burning MSK partition
       quota.
    2. A RESUME of a committed offset with its schema history present -> ``schema_only``:
       Debezium replays the recorded history to the offset (no schema rebuild) and applies
       later DDL in binlog order -- so a DDL made while CDC was stopped is decoded like a
       live one, never as if it had always been there.
    3. A resume whose history is known to be missing -> ``recovery``: it rebuilds the
       history from the current tables at the committed offset (the start-point check
       runs first).
    4. A seedable start point (binlog file:position) moves the offset FORWARD -> ``recovery``
       (the history never saw that binlog range), after the start-point check.
    5. Nothing to seed -> ``schema_only`` (a new connector reads the current schema).

    ``facts=None`` (no stack facts) is today's choice exactly: rules 4 and 5. When it is
    unclear whether a start resumes, the caller must not claim it does: recovery plus the
    check is the safe side, ``schema_only`` with a skipped binlog range never is.
    """
    if facts is not None:
        if facts.live_mode in _MYSQL_SNAPSHOT_MODES:
            return str(facts.live_mode)
        if facts.resumes:
            return "recovery" if facts.history_missing else "schema_only"
    return "recovery" if can_seed_offset else "schema_only"


def start_point_check_due(snapshot_mode: str, facts: Optional[MysqlStartFacts]) -> bool:
    """Must Start CDC compare the captured tables with their start-point fingerprint? Pure.

    Only a ``recovery`` start that creates connectors: recovery rebuilds the schema
    history from the tables as they are NOW and then reads OLDER binlog rows with it. A
    stack whose connectors exist (Retry CDC, a live re-Start) keeps its mode and is not
    re-checked.
    """
    return snapshot_mode == "recovery" and (facts is None or facts.live_mode is None)


def cdc_expected_connector_names(
    stack_name: str = CDC_DEFAULT_STACK_NAME,
) -> tuple[str, str]:
    """Return the ``(source_name, sink_name)`` a cdc-stack with this name creates.

    The cdc-stack CloudFormation template names its connectors
    ``${AWS::StackName}-debezium-source`` and ``${AWS::StackName}-dsql-sink``, so
    a deployment with ``stack_name`` produces exactly these two connector names.
    Used both to scope "my connectors" when monitoring and to label the generated
    deploy config, so the two never drift apart.
    """
    return f"{stack_name}{CDC_SOURCE_SUFFIX}", f"{stack_name}{CDC_SINK_SUFFIX}"


class CdcPipelineOrchestrator:
    """Control plane for the managed CDC pipeline: configure, seed, monitor.

    Builds the Debezium source and custom DSQL sink connector configs, seeds the
    source start offset from the Full Load watermark (gapless handoff --
    Property 11), reports connector status (read-only), and surfaces connector/
    DLQ errors into the single downloadable error log (Property 15). It runs no
    sink consumer/apply loop (decision-change 8) and never writes the source
    (Property 1). ``status_source``/``error_source`` are injectable read-only
    suppliers; when absent, status is empty and error surfacing is a no-op.
    """

    def __init__(
        self,
        *,
        status_source: Optional[StatusSource] = None,
        error_source: Optional[ErrorSource] = None,
        now: Optional[Callable[[], datetime]] = None,
    ) -> None:
        """Create an orchestrator with optional read-only status/error sources."""
        self._status_source = status_source
        self._error_source = error_source
        self._now = now or (lambda: datetime.now(timezone.utc))

    def build_source_config(
        self,
        name: str,
        tables: Sequence[TableDef],
        watermark: Watermark,
        *,
        column_exclude_list: Optional[Sequence[str]] = None,
        resume_override: Optional[CdcResumePoint] = None,
        message_key_columns: Optional[Mapping[str, Sequence[str]]] = None,
        start_facts: Optional[MysqlStartFacts] = None,
        require_tls: bool = False,
    ) -> DebeziumSourceConfig:
        """Build the Debezium source config for the selected tables.

        Maps the resolved selection to ``table.include.list`` and seeds the start
        offset from the Full Load ``watermark`` via
        :meth:`CdcResumePoint.from_watermark`, so streaming resumes exactly where
        the snapshot ended (gapless -- Property 11).

        ``snapshot_mode`` comes from :func:`mysql_snapshot_mode` over whether the resume
        point can seed an offset and the stack ``start_facts`` (``None`` = no stack facts,
        today's choice exactly):

        - **A new start offset:** ``recovery`` — chosen whenever the resume point — the
          watermark, or a Manual ``resume_override`` — can actually seed the offset
          (:meth:`CdcResumePoint.can_seed_offset` — binlog ``file`` + ``pos`` present)
          and the start does not resume a committed one. Debezium rebuilds its schema
          history from the source tables as they are now (without re-reading rows; the
          topic need not pre-exist -- verified in the Seoul E2E: "Snapshot step 6 -
          Persisting schema history" then "Snapshot step 7 - Skipping snapshotting of
          data") and reads from the seeded offset. Start CDC checks first that the
          captured tables still match their start-point fingerprint.
        - **A resume of a stopped stack** (``start_facts.resumes``): ``schema_only`` —
          the recorded history is replayed to the committed offset and later DDL is
          applied in binlog order. ``recovery`` only when that history is known to be
          missing (``start_facts.history_missing``).
        - **Nothing to seed:** ``schema_only`` — Debezium reads the current source schema
          and begins streaming from the current position. Used when nothing can seed an
          offset: no coordinates, or a GTID set without a binlog file:position (a
          GTID-only watermark when ``SHOW MASTER STATUS`` was restricted, or a GTID-only
          Manual entry): choosing ``recovery`` there would leave the connector in
          recovery with no seeded offset — a task-start failure or a silent resume
          from the live binlog.
        - **Connectors exist** (``start_facts.live_mode``): that mode is kept, so the
          Start never re-creates running connectors just to change it.

        ``column_exclude_list`` (optional) names fully-qualified columns
        (``db.table.column``) to drop at capture via Debezium
        ``column.exclude.list`` -- oversized LOB columns the user opted to exclude
        (spike H13); it flows to the cdc-stack ``ColumnExcludeList`` parameter.

        ``resume_override`` (optional) is the Manual start position the operator
        entered in the UI. When given it takes precedence over the watermark, so CDC
        can be seeded when no Full Load watermark exists in this session or when the
        operator needs a custom offset. Its binlog ``file:position`` is seeded together
        with its GTID set (:func:`cdc_seed_watermark`), which is what Debezium positions
        by on a ``gtid_mode=ON`` source, so ``start_gtid`` reports that set (normalized)
        for a seedable override and ``None`` for a GTID-only one, which seeds nothing:
        the config states exactly what is seeded. When ``None`` the gapless watermark
        path is used.

        ``message_key_columns`` (optional) maps ``{db.table: [target key cols]}``
        for tables whose DSQL target has a composite primary key; Debezium then
        keys the change record on those columns so the sink's record-key apply
        matches the target key. Empty/omitted = key on the source PK (default). Its
        tables whose key is the whole source primary key plus an added column are
        also recorded as ``sink_keyable`` (:func:`sink_keyable_rekeys`): Start CDC
        keys those on the source primary key instead when the deployed sink plugin
        supports it (:func:`choose_rekey_routing`).
        """
        resume = (
            resume_override
            if resume_override is not None
            else CdcResumePoint.from_watermark(watermark)
        )
        # recovery: rebuilds schema-history from the tables AS THEY ARE NOW and reads
        # from a seeded offset. Requires a seeded connect-offsets entry (the position the
        # offset seeder writes); it REBUILDS the schema-history topic, so that topic need
        # not pre-exist -- which is also why it mis-decodes older rows when a captured
        # table changed after the offset (Start CDC's start-point check refuses that).
        # schema_only: with a committed offset AND a recorded history, replays the
        # history to the offset and applies later DDL in binlog order (a resume); with
        # no offset, reads the current schema and starts from the CURRENT binlog
        # position (the nothing-to-seed path). With an offset and NO history it dies at
        # task start: "The db history topic is missing".
        #
        # A seedable point (can_seed_offset == binlog file+pos present -- the seeder's
        # own precondition: it REJECTS a point without them and build_watermark_params
        # then returns empty, so the seeder is skipped) gets recovery unless the start
        # resumes the committed offset. A GTID-only point (SHOW MASTER STATUS restricted
        # but @@GLOBAL.gtid_executed readable, or a GTID-only Manual entry) has no
        # binlog file:pos, so recovery there would be recovery-with-NO-seeded-offset --
        # a task-start failure or a silent resume from the CURRENT binlog. schema_only
        # starts the connector cleanly; the UI refuses such a Manual entry and discloses
        # such a watermark separately.
        mode = mysql_snapshot_mode(resume.can_seed_offset(), start_facts)
        return DebeziumSourceConfig(
            name=name,
            table_include_list=[table.name for table in tables],
            snapshot_mode=mode,
            # The GTID set the seed carries with its file:position (cdc_seed_watermark),
            # normalized as it is seeded: on a gtid_mode=ON source Debezium starts after
            # it. A GTID-only override seeds nothing, so it reports none -- the preview
            # must print exactly what is seeded.
            start_gtid=(
                normalize_gtid_set(resume.gtid_executed) or None
                if resume_override is None or resume.can_seed_offset()
                else None
            ),
            start_binlog_file=resume.binlog_file,
            start_binlog_pos=resume.binlog_position,
            column_exclude_list=list(column_exclude_list or []),
            message_key_columns={
                table: list(cols)
                for table, cols in (message_key_columns or {}).items()
            },
            sink_keyable=sink_keyable_rekeys(
                message_key_columns or {},
                {table.name: list(table.primary_key) for table in tables},
            ),
            require_tls=require_tls,
        )

    def build_sink_config(
        self,
        name: str,
        tables: Sequence[TableDef],
        dlq_topic: str,
        *,
        allow_empty: bool = False,
    ) -> SinkConnectorConfig:
        """Build the custom DSQL Sink Connector config for the selected tables.

        Produces one topic per table with PK keying + idempotent upsert/delete +
        a DLQ for poison messages (Req 12.3-12.6). Only config is built here; the
        connector plugin performs the apply on MSK Connect.

        Requires at least one table by default. Unlike the SOURCE config (an empty
        ``table.include.list`` is valid -- Debezium reads it as "all tables"), a
        Kafka Connect SINK MUST be given ``topics``/``topics.regex``: an empty
        ``topics`` makes MSK Connect reject the connector at ``POST /connectors``
        with HTTP 400 ("Must configure one of topics or topics.regex"), which only
        surfaces minutes later as an opaque connector CREATE failure. Failing here
        turns that into an early, actionable error before any (billable, slow)
        connector deploy is attempted.

        ``allow_empty=True`` is for the "provision infrastructure early" path only:
        the first cdc-stack deploy creates MSK / networking / plugins with
        ``DeploySink=false`` (no connector yet), so an empty topic list is harmless
        there -- the real, non-empty ``SinkTopics`` is supplied later at Start CDC.
        """
        if not tables and not allow_empty:
            raise ValueError(
                "Cannot start CDC without selecting at least one table: a Kafka "
                "Connect sink requires a non-empty topic list (SinkTopics). Choose "
                "the tables to replicate before starting CDC."
            )
        return SinkConnectorConfig(
            name=name,
            topics=[table.name for table in tables],
            dlq_topic=dlq_topic,
        )

    def status(self) -> list[ConnectorStatus]:
        """Return current connector/task status (read-only; empty if no source).

        A real wiring reads MSK Connect ``DescribeConnector`` + CloudWatch; this
        method only relays what the injected source reports (Req 12.9).
        """
        if self._status_source is None:
            return []
        return list(self._status_source())

    def surface_errors(self, job_id: str, error_log: ErrorLogStore) -> None:
        """Append connector/DLQ errors to the single error log (Property 15).

        Reads the injected read-only error source and records one credential-free
        :class:`~dsql_migrator.core.models.DataErrorRecord` per error under
        ``job_id``, so Full Load and CDC errors converge in one downloadable log
        (Req 13.2). A no-op when no error source is wired.
        """
        if self._error_source is None:
            return
        for error in self._error_source():
            error_log.record(
                job_id,
                DataErrorRecord(
                    table=error.table,
                    error_code=error.error_code,
                    # The structured PK, so the downloadable error log and the DLQ card can
                    # show it as a column instead of leaving the operator to regex the JSON.
                    # chunk_id is deliberately left None: is_cdc_error_record() uses
                    # "chunk_id is None" as the ONLY CDC-vs-Full-Load discriminator, in both
                    # directions, so filling it would empty the DLQ card and dump every
                    # quarantine into the Full Load error log.
                    pk=error.pk,
                    message=error.message,
                    occurred_at=error.occurred_at or self._now(),
                ),
            )


def composite_key_columns_for_cdc(
    tables: Sequence[TableDef],
    table_conversions: "Mapping[str, object]",
) -> dict[str, list[str]]:
    """Map ``{db.table: [target key cols]}`` for tables with a composite target PK.

    For each selected table whose APPLIED target primary key differs from its
    source PK (a composite ``(leading, id)`` key chosen in Schema Conversion),
    return the target key columns. Debezium is then told to key the change record
    on exactly those columns (``message.key.columns``) so the sink's record-key
    ON CONFLICT / DELETE match the target key -- except the tables
    :func:`sink_keyable_rekeys` accepts, which Start CDC keys on the source primary key
    and lists for the sink instead (``SinkKeyColumns``, :func:`choose_rekey_routing`) when
    the deployed sink plugin supports it.

    Pure: reads each applied :class:`TableConversion`'s ``target_ddl`` and compares
    its parsed primary key to ``table.primary_key``. A table with no applied
    conversion, or an unparseable/absent target PK, is treated as unchanged (the
    parser returning ``[]`` means "unknown") and omitted -- it keeps the source-PK
    record key (today's behavior). Keys are the fully-qualified ``db.table`` names.
    """
    from dsql_migrator.core.converter import parse_target_primary_key

    result: dict[str, list[str]] = {}
    for table in tables:
        conversion = table_conversions.get(table.name)
        target_ddl = getattr(conversion, "target_ddl", None)
        if not target_ddl:
            continue
        target_pk = parse_target_primary_key(target_ddl)
        if target_pk and target_pk != list(table.primary_key):
            result[table.name] = target_pk
    return result


def format_message_key_columns(message_key_columns: "Mapping[str, Sequence[str]]") -> str:
    """Render the Debezium ``message.key.columns`` value from a per-table key map.

    Debezium syntax: table entries separated by ``;``, the table pattern and its
    columns separated by ``:``, and columns separated by ``,`` -- e.g.
    ``app.orders:customer_id,id;app.items:tenant_id,id``. The table part is a Java
    regex matched against ``db.table``; dots in the name are escaped so
    ``app.orders`` matches literally (not ``appXorders``). Sorted for a stable,
    reviewable value; empty input yields ``""`` (key on the source PK). Pure.
    """
    entries: list[str] = []
    for table in sorted(message_key_columns):
        cols = list(message_key_columns[table])
        if not cols:
            continue
        pattern = table.replace(".", r"\.")
        entries.append(f"{pattern}:{','.join(cols)}")
    return ";".join(entries)


def sink_keyable_rekeys(
    message_key_columns: "Mapping[str, Sequence[str]]",
    table_primary_keys: "Mapping[str, Sequence[str]]",
) -> dict[str, list[str]]:
    """The re-keys the sink can write by their composite key from SOURCE-keyed records. Pure.

    A table qualifies when its composite key holds EVERY source primary-key column plus at
    least one more (Schema Conversion's Composite key is ``[leading] + source PK``): a record
    keyed on the source primary key then identifies the row, and the sink builds the composite
    key from the row image. Debezium keys such a table on the source primary key once it is
    left out of ``message.key.columns`` -- so every change to one row, including an UPDATE of
    the leading column, stays on one Kafka partition, in source order (G15).

    Not eligible, and kept on today's ``message.key.columns`` path: a pure REORDER of the
    source primary key (it adds nothing), a key that omits a source primary-key column (an
    edited DDL: the source key would not identify the target row), a key with a repeated
    column, and a table whose source primary key is unknown. ``{table: key columns}``.
    """
    eligible: dict[str, list[str]] = {}
    for table, key in message_key_columns.items():
        cols = [str(c) for c in (key or ())]
        primary_key = {str(c) for c in (table_primary_keys.get(table) or ())}
        if not primary_key or len(set(cols)) != len(cols):
            continue
        if primary_key < set(cols):
            eligible[str(table)] = cols
    return eligible


def composite_cdc_excluded_key_columns(
    message_key_columns: "Mapping[str, Sequence[str]]",
    column_exclude_list: Sequence[str],
) -> list[str]:
    """Return ``db.table.column`` key columns that are wrongly in the exclude list.

    A composite key column is read from the source row / before-image, so it must
    NOT be dropped at capture via ``column.exclude.list`` -- if it were, Debezium
    could not populate the record key and every change for that table would fail.
    This is the ONE composite-CDC precondition to gate on before starting CDC
    (the rest works via the source re-key). Returns the offending fully-qualified
    columns (sorted); empty means safe to start. Pure.
    """
    excluded = set(column_exclude_list)
    offending: list[str] = []
    for table, cols in message_key_columns.items():
        for col in cols:
            qualified = f"{table}.{col}"
            if qualified in excluded:
                offending.append(qualified)
    return sorted(offending)


class CdcBlockingForeignKeys(NamedTuple):
    """Enforced target foreign keys that block CDC, split by whether we may drop them.

    ``ours`` are ``(table, constraint)`` pairs this migration's own conversion renders,
    so removing them is reversible -- cut over re-creates exactly these. ``foreign`` are
    enforced FKs the target has that this migration does NOT account for (created by the
    user, or by a migration whose conversion state we no longer hold): they block CDC
    just the same, but the tool must never drop what it cannot put back.
    ``unknown_tables`` are tables whose catalog could not be read, which must be treated
    as blocking (fail closed), never as "clean".
    """

    ours: list[tuple[str, str]]
    foreign: list[tuple[str, str]]
    unknown_tables: list[str]

    @property
    def blocking(self) -> bool:
        """Whether CDC must not start yet (anything enforced, or anything unreadable)."""
        return bool(self.ours or self.foreign or self.unknown_tables)


def cdc_blocking_foreign_keys(
    target_foreign_keys: "Mapping[str, Optional[Sequence[str]]]",
    preserved_foreign_keys: "Mapping[str, Sequence[str]]",
) -> CdcBlockingForeignKeys:
    """Classify enforced target FKs into ours / foreign / unknown for the CDC gate. Pure.

    An enforced foreign key cannot coexist with a live CDC stream: the sink applies
    change records across several tasks with no parent-before-child ordering, so a child
    row can arrive before its parent, get SQLSTATE 23503, and be dead-lettered
    permanently (the sink classifies 23503 as a poison row -- no retry -- so the row is
    silently lost while offsets advance). A preceding ``Full load only`` run leaves FKs
    applied and validated, which is exactly how a session that later switches to CDC
    ends up here.

    ``target_foreign_keys`` is what the catalog reported per table, with the
    :func:`~dsql_migrator.core.target_introspector.target_foreign_keys` contract:
    ``None`` == unreadable/unknown (NOT "none"), ``[]`` == genuinely none.
    ``preserved_foreign_keys`` maps table -> the constraint names THIS migration renders.

    Ownership is decided on the ``(table, constraint name)`` PAIR only. ``convalidated``
    is deliberately not consulted: it is False right after ``ADD ... NOT VALID`` and True
    after the async VALIDATE, so it says nothing about who created a constraint. Matching
    is case-SENSITIVE because the converter emits quoted identifiers, so target names
    preserve the source's case exactly.
    """
    ours: list[tuple[str, str]] = []
    foreign: list[tuple[str, str]] = []
    unknown_tables: list[str] = []
    for table, constraints in target_foreign_keys.items():
        if constraints is None:
            unknown_tables.append(table)
            continue
        expected = set(preserved_foreign_keys.get(table) or ())
        # PostgreSQL/DSQL truncate an identifier to 63 bytes (NAMEDATALEN), so a long
        # source FK name is stored TRUNCATED in pg_constraint while the rendered DDL
        # carries it in full. Without this the tool would disown its own constraint and
        # block CDC with no way out (it refuses to drop what it does not own).
        truncated = {pg_stored_name(name): name for name in expected}
        for constraint in constraints:
            if constraint in expected or constraint in truncated:
                ours.append((table, constraint))
            else:
                foreign.append((table, constraint))
    return CdcBlockingForeignKeys(
        ours=sorted(ours), foreign=sorted(foreign), unknown_tables=sorted(unknown_tables)
    )


def build_cdc_status_view(
    statuses: Sequence[ConnectorStatus],
    error_summary: Optional[ErrorLogSummary] = None,
    *,
    dlq_depth: Optional[int] = None,
    schema_drift: Optional[Sequence[SchemaDriftSummary]] = None,
) -> LoadStatusView:
    """Map CDC connector statuses + error summary to the unified LoadStatusView.

    This is the CDC *provider* for the unified monitoring component (Req 13.1 /
    Task 24.4): a thin reader that relays managed signals without recomputation
    (Req 13.5). ``lag_seconds`` is the worst (max) reported connector lag and
    ``caught_up_to`` the latest applied point across connectors; per-table rows
    come from the single :class:`ErrorLogSummary` (Req 13.2), since CDC status is
    connector-centric rather than row-count-centric. ``schema_drift`` (when the
    caller has classified the DLQ) surfaces source DDL the target has not caught up
    to; see :func:`classify_schema_drift`.
    """
    connector_states = {status.name: status.state.value for status in statuses}
    lags = [s.lag_seconds for s in statuses if s.lag_seconds is not None]
    caught = [s.caught_up_to for s in statuses if s.caught_up_to is not None]
    by_table = error_summary.errors_by_table if error_summary is not None else {}
    rows = [
        TableStatusRow(table=table, state="STREAMING", errors=count)
        for table, count in sorted(by_table.items())
    ]
    return LoadStatusView(
        kind=LoadKind.CDC,
        tables=rows,
        lag_seconds=max(lags) if lags else None,
        caught_up_to=max(caught) if caught else None,
        connector_states=connector_states,
        dlq_depth=dlq_depth,
        schema_drift=list(schema_drift) if schema_drift else [],
        error_summary=error_summary,
    )


# Customer-environment cdc-stack parameters the tool cannot know -- each becomes
# a labeled placeholder the customer must fill before deploying. (key, description).
_CDC_PLACEHOLDER_PARAMS: tuple[tuple[str, str], ...] = (
    ("VpcId", "your VPC ID (must reach source MySQL and Aurora DSQL privately)"),
    ("ConnectorSubnetIds", "two or more private subnet IDs in distinct AZs"),
    ("PluginBucketArn", "ARN of the S3 bucket holding both plugin artifacts"),
    ("DebeziumPluginS3Key", "S3 key of the Debezium MySQL plugin zip"),
    ("DsqlSinkPluginS3Key", "S3 key of the custom DSQL sink connector jar"),
    ("SourceDbHostname", "source MySQL hostname"),
    ("SourceSecretArn", "Secrets Manager ARN for the source DB credentials"),
    ("SourceSecretName", "Secrets Manager secret name (no colons)"),
    ("DsqlClusterArn", "ARN of the target Aurora DSQL cluster"),
    (
        "MskBootstrapServers",
        "MSK Serverless bootstrap brokers (from GetBootstrapBrokers after pass 1)",
    ),
    (
        "SourceDbSecurityGroupId",
        "optional security group ID of the source RDS/Aurora (empty to skip)",
    ),
)

# Machine-checkable marker so an unfilled value is never mistaken for a real one.
CDC_PLACEHOLDER_PREFIX = "<FILL_ME:"


def _placeholder(key: str, description: str) -> str:
    """Build the unmistakable placeholder value for a customer-environment param."""
    return f"{CDC_PLACEHOLDER_PREFIX} {key} — {description}>"


class CdcStackParams(BaseModel):
    """A generated cdc-stack parameter set: tool-filled values + placeholders.

    ``filled`` are ``(ParameterKey, ParameterValue)`` pairs the tool knows from
    the user's CDC settings and target connection. ``placeholders`` are the same
    shape but carry :data:`CDC_PLACEHOLDER_PREFIX`-marked values for
    customer-environment parameters the tool cannot know (VPC, subnets, plugin S3
    keys, secrets, MSK bootstrap); the customer MUST replace them before
    deploying. ``stack_name``/``topic_prefix`` echo the naming convention used so
    the UI can render the deploy command without magic strings.
    """

    model_config = ConfigDict(extra="forbid")

    filled: list[tuple[str, str]]
    placeholders: list[tuple[str, str]]
    stack_name: str
    topic_prefix: str
    # The 0.1.561 ColumnExcludeList for the same selection, when the caller computed one.
    # Start CDC keeps it instead of ``filled``'s value when the DEPLOYED stack carries
    # exactly it, so an existing pipeline's capture list stays byte-identical
    # (see :func:`choose_column_exclude_value`). ``None``: always send ``filled``'s value.
    column_exclude_legacy: Optional[str] = None
    # The ColumnExcludeList the UI's exclusion-mismatch refusal judged against (the last
    # probe's value). Start CDC refuses when the LIVE stack carries another value by the
    # time it runs. ``None``: not judged (no value was known), nothing to compare.
    column_exclude_seen: Optional[str] = None
    # True when a UI judged the exclusion set (then ``column_exclude_seen is None`` means
    # it could NOT read the stack's value, and a started stack is refused fail-closed).
    # Library callers that do not judge leave it False.
    column_exclude_judged: bool = False
    # The re-keyed tables Start CDC may key on the SOURCE primary key ({table: composite key},
    # :func:`sink_keyable_rekeys`). ``filled`` always carries them in MessageKeyColumns -- today's
    # routing -- and :func:`choose_rekey_routing` moves them to SinkKeyColumns only for a stack
    # whose sink plugin reads it. Empty: nothing to move.
    sink_keyable: dict[str, list[str]] = Field(default_factory=dict)


# CloudFormation caps one parameter VALUE at 4,096 bytes, and ColumnExcludeList is one
# parameter (then Debezium column.exclude.list), so the whole capture exclusion must fit.
CDC_PARAMETER_BYTE_LIMIT = 4096
# The remedy a CDC table-list refusal ends with (:func:`list_parameter_size_refusal`).
CDC_TABLE_LIST_REMEDY = "Capture fewer tables in this CDC pipeline, or use Full load only."
# Kafka names a topic with ASCII letters, digits, '.', '_' and '-' only
# (org.apache.kafka.common.internals.Topic). Its 249-character cap is then out of reach: such a
# topic is at most 7+1+64+1+64 = 137 long (MySQL's 64-character names; 135 for PostgreSQL's
# 63-byte ones).
_KAFKA_TOPIC_CHARS = frozenset(string.ascii_letters + string.digits + "._-")
# The remedy a CDC topic-name refusal ends with (:func:`topic_name_refusal`).
CDC_TOPIC_NAME_REMEDY = (
    "Leave such a table out of this CDC pipeline (it stays on Aurora DSQL as it is, and CDC "
    "and Validation skip it) and copy it in a Full load only migration once its writes stop, "
    "or rename it at the source before migrating it."
)
# Said after the facts, once, when a refused name may name a table of a database or schema
# whose name holds a '.', which no step supports (Evaluation's DOTTED_SCHEMA_NAME), so the
# remedy's Full load only copy does not hold for it (:func:`topic_name_refusal`): with
# Evaluation's DOTTED_SCHEMA_NAME tables known, only when a refused name is one of them;
# without them, when a refused name holds two or more '.' after <TopicPrefix>. -- a name with
# one '.' never does, and the names alone cannot tell the two kinds apart.
CDC_TOPIC_NAME_DOTTED_SCHEMA = (
    "A '.' inside a database or schema name is not supported at any step, so a table of such "
    "a database or schema cannot be copied in a Full load only migration either (Evaluation "
    "reports it Unsupported, DOTTED_SCHEMA_NAME): rename that database or schema at the "
    "source, or leave its tables out of the migration."
)

# What Debezium would interpret inside a column.exclude.list name part: the regex
# metacharacters, and ',' -- the list separator, which its splitter (RegExSplitter) reads
# as a literal comma when escaped. Verified against the bundled debezium-core 2.7.4.
_CDC_REGEX_META = frozenset("\\^$.|?*+()[]{},")


def _cdc_escape_part(part: str) -> str:
    return "".join("\\" + ch if ch in _CDC_REGEX_META else ch for ch in part)


def _cdc_trimmed(ch: str) -> bool:
    """Would Java's ``String.trim()`` (applied to each list entry) remove ``ch``?"""
    return ord(ch) <= 0x20


def _cdc_escape_edges(entry: str) -> str:
    """Escape the characters Debezium would TRIM off the ends of an entry.

    A name part with leading/trailing whitespace was otherwise not excluded (the trimmed
    pattern names a different column), and a same-name column without it was.
    """
    start, end = 0, len(entry)
    while start < end and _cdc_trimmed(entry[start]):
        start += 1
    while end > start and _cdc_trimmed(entry[end - 1]):
        end -= 1
    if start == 0 and end == len(entry):
        return entry

    def _u(text: str) -> str:
        return "".join(f"\\u{ord(ch):04x}" for ch in text)

    return _u(entry[:start]) + entry[start:end] + _u(entry[end:])


def _cdc_parts(table: str, column: str) -> list[str]:
    db, _, tbl = table.partition(".")
    return [db] + ([tbl] if tbl else []) + [column]


def _cdc_is_plain(parts: "Sequence[str]") -> bool:
    """True when the unescaped 0.1.561 entry for these parts already matches exactly them."""
    return (
        all(_cdc_escape_part(p) == p for p in parts)
        and bool(parts)
        and not (parts[0][:1] and _cdc_trimmed(parts[0][0]))
        and not (parts[-1][-1:] and _cdc_trimmed(parts[-1][-1]))
    )


def _cdc_entry(parts: "Sequence[str]") -> str:
    """One exact entry. A plain name keeps bare separator dots (byte-identical to 0.1.561);
    any other entry escapes its separators too, or a '.' inside a part would also match
    across a separator (``shop.t.a\\.b`` drops ``shop.t_a.b`` -- verified on 2.7.4)."""
    if _cdc_is_plain(parts):
        return ".".join(parts)
    return _cdc_escape_edges("\\.".join(_cdc_escape_part(p) for p in parts))


def table_include_entry(name: str) -> str:
    """The ``table.include.list`` entry (TableIncludeList) that captures exactly table
    ``name`` (``<db>.<table>`` MySQL, ``<schema>.<table>`` PostgreSQL). Pure.

    Debezium reads each entry as a regex matched against the whole unquoted table id, so a
    '.' inside the table name matched any character: ``shop.orders.v2`` also captured
    ``shop.orders_v2``, ``shopXorders.v2`` and ``shop_orders.v2``. The name is read at its
    first '.' (the one every step reads as the one between the database or schema and the
    table) and written by :func:`_cdc_entry`: a name with one '.' whose parts hold no regex
    character -- every name Kafka allows in a topic with one '.' -- stays as written,
    byte-identical to earlier versions, and any other has its separator and its own
    characters escaped (``shop\\.orders\\.v2``). The cdc-stack template prefixes ``(?-i)``
    on a stack first started by 0.1.581 or later (ExactTableIncludeList).
    """
    db, sep, table = name.partition(".")
    return _cdc_entry([db, table] if sep else [name])


def unescape_include_entry(entry: str) -> str:
    """The table name a deployed TableIncludeList ``entry`` captures, its ``\\.`` read back as
    '.' (:func:`table_include_entry`). A name CDC streams holds only ASCII letters, digits,
    '.', '_' and '-' (:func:`topic_name_refusal`), so its entry holds no other escape; a plain
    entry is returned as it is. Pure."""
    return entry.replace("\\.", ".")


_ASCII_LOWER = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
)


def _cdc_ascii_fold(text: str) -> str:
    """Case-fold the way Debezium's pattern does: ``CASE_INSENSITIVE`` without
    ``UNICODE_CASE`` folds ASCII only (verified on 2.7.4: ``É`` does not match ``é``)."""
    return text.lower() if text.isascii() else text.translate(_ASCII_LOWER)


def _cdc_case_collisions(captured: "Sequence[TableDef]") -> "dict[str, set[str]]":
    """``fold(db.table.column)`` -> the captured names spelled that way ignoring case."""
    seen: dict[str, set[str]] = {}
    for table in captured:
        for column in table.columns:
            qualified = f"{table.name}.{column.name}"
            seen.setdefault(_cdc_ascii_fold(qualified), set()).add(qualified)
    return seen


def _cdc_needs_case(qualified: str, collisions: "Mapping[str, set[str]]") -> bool:
    """Does a DIFFERENT captured column match this name ignoring case?

    Debezium compiles each entry CASE-INSENSITIVELY and matches the whole
    ``db.table.column`` (``Strings.setOfRegex(pattern, CASE_INSENSITIVE)`` +
    ``Matcher.matches()``), so ``shop.T.note`` also drops ``shop.t.note`` -- whatever part
    the twin is in, and also when the EXCLUDED table itself is not captured (a saved
    exclusion on a deselected table). ``(?-i)`` on an exact name can only narrow the match
    to that one column; every other entry stays byte-identical.
    """
    return bool(collisions.get(_cdc_ascii_fold(qualified), set()) - {qualified})


def split_column_exclude_value(value: str) -> list[str]:
    """Split a ColumnExcludeList value into entries, honouring ``\\,`` (an escaped comma).

    Exact inverse of ``",".join``: ``",".join(split_column_exclude_value(v)) == v``.
    """
    entries: list[str] = []
    buf: list[str] = []
    i = 0
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            buf.append(value[i : i + 2])
            i += 2
            continue
        if ch == ",":
            entries.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    entries.append("".join(buf))
    # Empty entries are KEPT (a legacy value for a name ending in ',' has one), so
    # ",".join(split(v)) == v for every value -- the preview equals what is sent.
    return entries if value else []


def format_column_exclude_value(
    columns: "Mapping[str, Sequence[str]]",
    captured: "Sequence[TableDef]" = (),
) -> str:
    """The ColumnExcludeList value (0.1.562+): each entry matches exactly one column.

    ``columns`` maps ``db.table`` (``schema.table`` on PostgreSQL) to its excluded column
    names. Debezium reads every entry as an anchored, case-insensitive REGEX, trims it, and
    splits the list on unescaped commas, which the 0.1.561 form
    (:func:`~dsql_migrator.ui.data_migration._models.format_column_exclude_list`, kept
    verbatim as the legacy form) ignored: a ``$`` made the entry match nothing, a ``.``
    matched any character, a comma split the name, edge whitespace was trimmed away, and a
    case twin was dropped along with it. So:

    * a plain name's entry is byte-identical to the legacy form;
    * any other entry escapes each part (``\\,`` for a comma), its separators, and the
      characters trimming would remove (``\\u0020``);
    * ``(?-i)`` is prefixed when another ``captured`` column has the same qualified name
      ignoring case;
    * only when that plain form exceeds :data:`CDC_PARAMETER_BYTE_LIMIT`, the equivalent
      COMPACT form is returned: tables of one db with the SAME column set collapse into
      ``db\\.(?:t1|t2)\\.(?:c1|c2)`` -- exact, because every member has exactly that set.

    Sorted and deterministic. Empty input -> ``""``. Every escape above was verified
    against the bundled debezium-core 2.7.4 ``ColumnNameFilterFactory``.
    """
    collisions = _cdc_case_collisions(list(captured))

    def _needs_case(table: str, cols) -> bool:
        return any(_cdc_needs_case(f"{table}.{c}", collisions) for c in cols)

    plain: list[str] = []
    for table in sorted(columns):
        for column in sorted(columns[table]):
            entry = _cdc_entry(_cdc_parts(table, column))
            plain.append(("(?-i)" + entry) if _needs_case(table, [column]) else entry)
    value = ",".join(plain)
    if len(value.encode("utf-8")) <= CDC_PARAMETER_BYTE_LIMIT:
        return value

    def _alt(items) -> str:
        escaped = [_cdc_escape_part(i) for i in items]
        return escaped[0] if len(escaped) == 1 else "(?:" + "|".join(escaped) + ")"

    # Group qualified tables by (db, exact column set); an unqualified name stays alone.
    groups: dict[tuple[str, tuple[str, ...]], list[str]] = {}
    singles: list[tuple[str, tuple[str, ...]]] = []
    for table in sorted(columns):
        cols = tuple(sorted(columns[table]))
        if not cols:
            continue
        db, _, tbl = table.partition(".")
        if tbl:
            groups.setdefault((db, cols), []).append(tbl)
        else:
            singles.append((table, cols))
    compact: list[tuple[str, str]] = []
    for (db, cols), tbls in groups.items():
        entry = _cdc_escape_edges(
            "\\.".join([_cdc_escape_part(db), _alt(tbls), _alt(cols)])
        )
        needs = any(_needs_case(f"{db}.{t}", cols) for t in tbls)
        compact.append((f"{db}.{tbls[0]}", ("(?-i)" + entry) if needs else entry))
    for table, cols in singles:
        entry = _cdc_escape_edges("\\.".join([_cdc_escape_part(table), _alt(cols)]))
        compact.append((table, ("(?-i)" + entry) if _needs_case(table, cols) else entry))
    return ",".join(entry for _key, entry in sorted(compact))


def column_exclude_inexact_entries(
    columns: "Mapping[str, Sequence[str]]",
    captured: "Sequence[TableDef]" = (),
) -> list[str]:
    """``db.table.column`` names whose 0.1.561 (unescaped) entry was not an exact match.

    A regex character or comma in a part, edge whitespace, or a case twin makes the legacy
    entry match nothing or more than the one column. Used to warn when a stack deployed
    with the legacy form is KEPT on it (:func:`choose_column_exclude_value`). Sorted.
    """
    collisions = _cdc_case_collisions(list(captured))
    inexact: list[str] = []
    for table in sorted(columns):
        for column in sorted(columns[table]):
            qualified = f"{table}.{column}"
            if not _cdc_is_plain(_cdc_parts(table, column)) or _cdc_needs_case(
                qualified, collisions
            ):
                inexact.append(qualified)
    return inexact


def column_exclude_ambiguous_entries(
    columns: "Mapping[str, Sequence[str]]",
    captured: "Sequence[TableDef]" = (),
) -> "dict[str, list[str]]":
    """Excluded names Debezium cannot tell apart from ANOTHER captured column.

    Debezium matches each entry against ``db.table.column`` joined with '.', so
    ``shop.t`` + ``a.b`` and ``shop.t.a`` + ``b`` are the SAME string and every entry that
    drops one drops the other -- verified on 2.7.4. Names that differ in any letter's case
    are separated by ``(?-i)``, so only an exactly equal joined string is ambiguous. No
    escaping can separate those; the caller warns. ``{excluded: [also dropped, ...]}``.
    """
    if not columns:
        return {}
    # Two different (table, column) pairs can only join to the same string when a part
    # itself contains '.', so skip the map entirely in the (usual) case where none does.
    if not any(
        t.name.count(".") > 1 or any("." in c.name for c in t.columns) for t in captured
    ):
        return {}
    joined: dict[str, set[tuple[str, str]]] = {}
    for table in captured:
        for column in table.columns:
            joined.setdefault(f"{table.name}.{column.name}", set()).add(
                (table.name, column.name)
            )
    # A same-named column that is ALSO excluded is not an unintended drop.
    excluded = {(t, c) for t, cols in columns.items() for c in cols}
    out: dict[str, list[str]] = {}
    for table in sorted(columns):
        for column in sorted(columns[table]):
            others = joined.get(f"{table}.{column}", set()) - excluded
            if others:
                out[f"{table}.{column}"] = sorted(f"{t} / {c}" for t, c in others)
    return out


def _parse_message_key_columns(value: str) -> "dict[str, list[str]]":
    """Inverse of :func:`format_message_key_columns` (``db\\.t:c1,c2;...``)."""
    keys: dict[str, list[str]] = {}
    for item in (value or "").split(";"):
        pattern, sep, cols = item.partition(":")
        if sep and pattern:
            keys[pattern.replace("\\.", ".")] = [c for c in cols.split(",") if c]
    return keys


def legacy_column_exclude_key_conflicts(params: "CdcStackParams") -> list[str]:
    """Composite key columns a KEPT 0.1.561 ColumnExcludeList still excludes at capture.

    The exact form never contains a key column (the effective set drops B1/B2), but the
    chooser can keep a legacy value that does -- and 0.1.561 refused to Start with it,
    because Debezium cannot build the record key. Empty unless the legacy value is sent.
    """
    filled = dict(params.filled)
    value = filled.get("ColumnExcludeList", "")
    if params.column_exclude_legacy is None or value != params.column_exclude_legacy:
        return []
    entries = {e for e in value.split(",") if e}
    # A table keyed on the source primary key (SinkKeyColumns) still needs its leading column
    # captured: the sink builds the composite key from the row image.
    keys = {
        **_parse_message_key_columns(filled.get("MessageKeyColumns", "")),
        **_parse_message_key_columns(filled.get("SinkKeyColumns", "")),
    }
    return sorted(
        f"{table}.{col}" for table, cols in keys.items() for col in cols
        if f"{table}.{col}" in entries
    )


def infer_column_exclusions(
    value: str, captured: "Sequence[TableDef]"
) -> "Optional[dict[str, list[str]]]":
    """The ``{db.table: [columns]}`` of ``captured`` a ColumnExcludeList ``value`` drops,
    matched the way Debezium matches it -- or ``None`` when it cannot be read exactly.

    There is no string inverse of :func:`format_column_exclude_value` (``\\.`` is both a
    separator and an escaped dot, and the compact form groups names), so each entry is
    matched against every captured ``db.table.column`` the way Debezium 2.7.4 does: the
    entry trimmed like Java's ``String.trim``, an anchored match, case-insensitive for
    ASCII only unless the entry starts with ``(?-i)``. ``None`` when an entry is not a
    valid pattern or matches no captured column -- an unreadable value is never guessed.
    The caller proves the result by re-formatting it (round trip). ``""`` -> ``{}``.
    """
    qualified = [
        (table.name, column.name, f"{table.name}.{column.name}")
        for table in captured
        for column in table.columns
    ]
    found: dict[str, set[str]] = {}
    for raw in split_column_exclude_value(value):
        start, end = 0, len(raw)
        while start < end and _cdc_trimmed(raw[start]):
            start += 1
        while end > start and _cdc_trimmed(raw[end - 1]):
            end -= 1
        entry = raw[start:end]
        if not entry:
            return None
        case_sensitive = entry.startswith("(?-i)")
        try:
            pattern = re.compile(
                entry[len("(?-i)"):] if case_sensitive else entry,
                0 if case_sensitive else re.IGNORECASE | re.ASCII,
            )
        except re.error:
            return None
        hits = [(table, column) for table, column, name in qualified if pattern.fullmatch(name)]
        if not hits:
            return None
        for table, column in hits:
            found.setdefault(table, set()).add(column)
    return {table: sorted(columns) for table, columns in sorted(found.items())}


def cdc_stack_params_started(current_parameters: "Optional[Mapping[str, object]]") -> bool:
    """Do the cdc-stack's parameters show a Start CDC: ``DeploySink="true"`` or a non-blank
    ``MskBootstrapServers``? Pure.

    Stop keeps DeploySink; a first Start CloudFormation rolled back leaves neither, so it counts
    as not started here (unlike ``cdc_stack_has_streamed``).
    """
    current = current_parameters or {}
    return str(current.get("DeploySink", "")).lower() == "true" or bool(
        str(current.get("MskBootstrapServers", "") or "").strip()
    )


def column_exclude_seen_refusal(
    params: "CdcStackParams", current_parameters: "Optional[Mapping[str, object]]"
) -> "Optional[str]":
    """Why Start CDC must not proceed against the LIVE stack parameters, or ``None``.

    The UI judged the exclusion set against the stack value its last probe read
    (``column_exclude_seen``). A live value that differs means another session started or
    redeployed the stack since; a judging UI that could not read any value over a stack
    that was started with excluded columns cannot tell either. Checked BEFORE anything is
    changed (the Start job's overlay) and again by the deployer. Pure.
    """
    current = current_parameters or {}
    seen = params.column_exclude_seen
    live = current.get("ColumnExcludeList")
    if seen is not None and live is not None and str(live) != seen:
        return (
            "The CDC stack's excluded columns changed since this screen read them "
            "(another session started or redeployed it). Nothing was changed. Reopen the "
            "CDC step so it re-reads the stack, then Start CDC again."
        )
    started = cdc_stack_params_started(current)
    if params.column_exclude_judged and seen is None and live and started:
        return (
            "This screen could not read the CDC stack's excluded columns, and the stack has "
            "been started with some, so Start CDC cannot tell whether it would change what "
            "CDC captures. Nothing was changed. Re-check the CDC state on the CDC step, then "
            "Start CDC again."
        )
    return None


def choose_column_exclude_value(
    new_value: str, legacy_value: "Optional[str]", deployed_value: "Optional[str]"
) -> str:
    """Which ColumnExcludeList to send: the legacy form ONLY to a stack deployed with it.

    A stack whose deployed value equals the 0.1.561 form keeps it byte-for-byte, so a
    RUNNING pipeline gets no connector update from this release (``config_changed`` stays
    False). Every other case -- no stack yet, a stack deployed by 0.1.562+, a selection
    that changed since -- gets the exact-match form. Pure.
    """
    if (
        legacy_value is not None
        and deployed_value is not None
        and deployed_value == legacy_value
    ):
        return legacy_value
    return new_value


def apply_column_exclude_chooser(
    params: "CdcStackParams", deployed_parameters: "Optional[Mapping[str, object]]"
) -> "CdcStackParams":
    """``params`` with ColumnExcludeList chosen against the DEPLOYED stack's value."""
    if params.column_exclude_legacy is None or deployed_parameters is None:
        return params
    if "ColumnExcludeList" not in deployed_parameters:
        return params
    filled = dict(params.filled)
    if "ColumnExcludeList" not in filled:
        return params
    chosen = choose_column_exclude_value(
        filled["ColumnExcludeList"],
        params.column_exclude_legacy,
        str(deployed_parameters.get("ColumnExcludeList") or ""),
    )
    if chosen == filled["ColumnExcludeList"]:
        return params
    return params.model_copy(
        update={
            "filled": [
                (k, chosen if k == "ColumnExcludeList" else v) for k, v in params.filled
            ]
        }
    )


# The sink plugin version that reads ``target.key.columns`` (SinkKeyColumns): the oldest
# deployed plugin Start CDC keys re-keyed tables on the source primary key for (G15).
SINK_KEYS_MIN_PLUGIN_VERSION = "v51"
# The sink plugin version that reads a table name holding a '.' (``shop.orders.v2``): it
# splits a qualified name at its first '.', dead-letters a change whose database or schema
# name holds one, and skips every Debezium tombstone, the only records whose table an older
# sink read from the topic name. The oldest deployed plugin Start CDC streams such a table
# on (:func:`plugin_reads_dotted_tables`).
DOTTED_TABLE_MIN_PLUGIN_VERSION = "v57"
# The sink plugin version that streams a column Aurora DSQL holds as inet, cidr, macaddr or
# macaddr8 (NETWORK_COLUMN_TYPES; Schema Conversion keeps a PostgreSQL one native from
# v0.1.592): it binds the string Debezium sends for one untyped. An older sink binds it as
# varchar, which Aurora DSQL refuses for such a column (42804; 42883 for a delete's key
# compare). The oldest deployed plugin Start CDC streams such a table on
# (:func:`plugin_streams_network_types`).
NETWORK_TYPE_MIN_PLUGIN_VERSION = "v58"
# The Aurora DSQL column types that version binds untyped, as the target catalog
# (information_schema data_type) and the applied DDL (parse_target_column_types) spell them.
NETWORK_COLUMN_TYPES = frozenset({"inet", "cidr", "macaddr", "macaddr8"})
# The sink plugin version that writes a PostgreSQL inet value into a character column as Full
# Load does, a single host with its netmask (1.2.3.4/32): the stack's PostgreSQL source sends
# it the column's source type (datatype.propagate.source.type; for a domain over inet the
# source sends it from SOURCE_TEXT_MIN_PLUGIN_VERSION on).
# An older sink writes 1.2.3.4, so it does not find a row Full Load wrote by such a key
# (:func:`plugin_writes_inet_netmask`).
INET_NETMASK_MIN_PLUGIN_VERSION = "v60"
# The sink plugin version that writes a value by its Aurora DSQL column's type: text into a
# column that is not text, varchar or char (uuid, jsonb, date, numeric, ...), and a delete by a
# character key as the text stored. An older sink sends text as varchar (42804; 42883 for a
# delete) and such a key in its own type (42883), so it dead-letters the changes of a column
# whose type was edited that way in Schema Conversion (:func:`plugin_writes_by_column_type`,
# :func:`edited_type_warning`).
COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION = "v61"
# The sink plugin version that writes a value the way Full Load does where Debezium's form is
# another one: a PostgreSQL hstore, bit(1) or char(n) as text (the stack's source sends their
# source type too), a bit(n) as an integer, a float or a boolean as numeric; MySQL's own text
# for an ENUM or SET label, and nearly so for a JSON document; the 16 bytes of a MySQL binary
# value as a uuid; and that finds a row by a real or FLOAT key held as text
# (:func:`edited_type_warning`). An older sink stores another value, or
# dead-letters the change (:func:`plugin_writes_full_load_forms`, core.prerequisites_postgres
# ``altered_columns_of``).
FULL_LOAD_FORM_MIN_PLUGIN_VERSION = "v62"
# The plugin version from which the source connectors can send a value in the source database's
# own text (their ZIPs hold the converter that SourceValueConverter turns on) and the sink
# writes it: a MySQL JSON column; a PostgreSQL bit varying, array, money, a numeric without a
# precision, and a domain over bit(1), char(n), inet or hstore, each held as text. Start CDC
# sends the setting to no older stack: its source connector would fail on it
# (:func:`choose_source_text`).
SOURCE_TEXT_MIN_PLUGIN_VERSION = "v63"
# The first plugins whose PostgreSQL source connector leaves the INCLUDE columns of a primary key
# out of the record key. With an older one, each insert and update of such a table is
# dead-lettered, and a delete can match no row.
INCLUDE_KEY_MIN_PLUGIN_VERSION = "v64"
# The sink plugin bumps from the newest one that changed what the sink writes up to the
# bundled one, oldest first, with what a stack deployed with the version before each misses.
# ``None``: the bump changed what the sink writes, so the CDC step's older-plugin notice warns
# such a stack. A text: the bump changed only the text of a dead letter, which is all such a
# stack misses (the notice says so, in these words, and that no action is needed). Add a row
# with every core.s3_provision PLUGIN_VERSION bump: a test fails until the last row is that
# version, and until then the notice warns every older stack, as for a bump that changed what
# the sink writes. A bump that changed what the sink writes from a PostgreSQL source only has a
# text (what a MySQL stack misses, ``""`` for nothing) and is in POSTGRES_WRITE_BUMPS, which
# counts it as ``None`` for a PostgreSQL stack.
SINK_PLUGIN_BUMPS: "tuple[tuple[str, Optional[str]], ...]" = (
    ("v58", None),  # binds an inet, cidr, macaddr or macaddr8 value untyped
    ("v59", "a dead letter for a value its Aurora DSQL column cannot hold names the column"),
    ("v60", "a dead letter for a row with both an out-of-range number and a too-long value "
            "names the columns of both"),
    ("v61", None),  # writes a value by its column's type; keeps unchanged arrays and hstore
    ("v62", None),  # writes labels, JSON, hstore, bits, floats, char(n), uuid bytes as Full Load
    ("v63", None),  # writes JSON, bit varying, arrays, money and domains in the source's text
    ("v64", ""),
)
# v60: an inet value held as text gets its netmask. v64: a primary key can have INCLUDE columns.
POSTGRES_WRITE_BUMPS = frozenset({"v60", "v64"})
# The oldest sink plugin version that writes every change as the bundled one does, whatever
# the source: the newest bump above that changed what the sink writes, so a MySQL stack
# deployed with it or later needs no redeploy (:func:`plugin_writes_as_bundled`, which also
# counts POSTGRES_WRITE_BUMPS for a PostgreSQL stack).
BUNDLED_WRITES_MIN_PLUGIN_VERSION = [v for v, text in SINK_PLUGIN_BUMPS if text is None][-1]


def is_network_column_type(spelled: object) -> bool:
    """Is ``spelled`` (a catalog ``data_type``, an applied-DDL type or a source column type)
    one of :data:`NETWORK_COLUMN_TYPES`? A ``pg_catalog.`` qualifier and case do not count.
    Pure."""
    return str(spelled).strip().lower().removeprefix("pg_catalog.") in NETWORK_COLUMN_TYPES


_PLUGIN_VERSION_RE = re.compile(r"v(\d+)")


def _plugin_at_least(plugin_version: object, minimum: str) -> bool:
    """Is ``plugin_version`` (a stack's ``PluginVersion``) ``v<N>`` with N at least
    ``minimum``'s (also ``v<N>``)? ``None``, ``""`` and any other shape are ``False``: a plugin
    this version cannot identify is judged as the oldest. Pure."""
    if plugin_version is None:
        return False
    match = _PLUGIN_VERSION_RE.fullmatch(str(plugin_version).strip())
    return bool(match) and int(match.group(1)) >= int(minimum[1:])


def plugin_supports_sink_keys(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` read SinkKeyColumns?

    ``v<N>`` with N at least :data:`SINK_KEYS_MIN_PLUGIN_VERSION`'s. ``None``, ``""`` and any
    other shape are ``False``: an unknown plugin keeps today's composite-key routing, which
    every plugin applies correctly. Pure.
    """
    return _plugin_at_least(plugin_version, SINK_KEYS_MIN_PLUGIN_VERSION)


def plugin_reads_dotted_tables(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` stream a table
    whose name holds a '.'?

    ``v<N>`` with N at least :data:`DOTTED_TABLE_MIN_PLUGIN_VERSION`'s. ``None``, ``""`` and
    any other shape are ``False``: an older sink split a qualified name at every '.', so each
    change to such a table failed, and read a tombstone's table from the topic's last two
    segments, so a delete on ``public."public.orders"`` removed the same-keyed row of
    ``public.orders``. A plugin this version cannot identify is refused such a table
    (:func:`topic_name_refusal`). Pure.
    """
    return _plugin_at_least(plugin_version, DOTTED_TABLE_MIN_PLUGIN_VERSION)


def plugin_streams_network_types(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` stream a column
    Aurora DSQL holds as one of :data:`NETWORK_COLUMN_TYPES`?

    ``v<N>`` with N at least :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION`'s. ``None``, ``""`` and
    any other shape are ``False``: an older sink binds the string Debezium sends for such a
    column as varchar, which Aurora DSQL refuses, so each change it writes to such a table
    was dead-lettered. A plugin this version cannot identify is refused such a table
    (:func:`network_type_plugin_refusal`). Pure.
    """
    return _plugin_at_least(plugin_version, NETWORK_TYPE_MIN_PLUGIN_VERSION)


def plugin_writes_inet_netmask(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` write a PostgreSQL
    inet value held as text the way Full Load does (``1.2.3.4/32``)?

    ``v<N>`` with N at least :data:`INET_NETMASK_MIN_PLUGIN_VERSION`'s. ``None``, ``""`` and
    any other shape are ``False``: an older sink writes ``1.2.3.4``. Pure.
    """
    return _plugin_at_least(plugin_version, INET_NETMASK_MIN_PLUGIN_VERSION)


def plugin_writes_include_keys(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` write a PostgreSQL
    table whose primary key has ``INCLUDE`` columns?

    ``v<N>`` with N at least :data:`INCLUDE_KEY_MIN_PLUGIN_VERSION`'s. ``None``, ``""`` and any
    other shape are ``False``. Pure.
    """
    return _plugin_at_least(plugin_version, INCLUDE_KEY_MIN_PLUGIN_VERSION)


def plugin_writes_by_column_type(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` write text into a
    column that is not a character type, and delete by a character key whose source type is not?

    ``v<N>`` with N at least :data:`COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION`'s. ``None``, ``""``
    and any other shape are ``False``: an older sink dead-letters those changes
    (:func:`edited_type_warning`). Pure.
    """
    return _plugin_at_least(plugin_version, COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION)


def plugin_writes_full_load_forms(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` write the values
    :data:`FULL_LOAD_FORM_MIN_PLUGIN_VERSION` names as Full Load does?

    ``v<N>`` with N at least that version's. ``None``, ``""`` and any other shape are
    ``False``. Pure.
    """
    return _plugin_at_least(plugin_version, FULL_LOAD_FORM_MIN_PLUGIN_VERSION)


def plugin_writes_source_text(plugin_version: object) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` have the source
    value converter, and a sink that writes what it sends
    (:data:`SOURCE_TEXT_MIN_PLUGIN_VERSION`)?

    ``v<N>`` with N at least that version's. ``None``, ``""`` and any other shape are
    ``False``. Pure.
    """
    return _plugin_at_least(plugin_version, SOURCE_TEXT_MIN_PLUGIN_VERSION)


def plugin_value_tier(plugin_version: object) -> str:
    """The newest of the two versions above that ``plugin_version`` reaches, or ``""``: what the
    prerequisite checks' results depend on, and all they depend on. Pure."""
    if plugin_writes_source_text(plugin_version):
        return SOURCE_TEXT_MIN_PLUGIN_VERSION
    if plugin_writes_full_load_forms(plugin_version):
        return FULL_LOAD_FORM_MIN_PLUGIN_VERSION
    return ""


# The last item of an ``edited_type_warning`` entry for a MySQL binary column held as a uuid, and
# for a FLOAT (MySQL) or real (PostgreSQL) key held as text.
BINARY_AS_UUID = "binary as uuid"
SINGLE_FLOAT_KEY = "single-precision key"


def edited_types_refused(
    entries: "Iterable[tuple[str, str, str, object]]", sink_plugin: object
) -> "list[tuple[str, str, str, object]]":
    """Those of ``entries`` (:func:`edited_type_warning`) whose changes ``sink_plugin``
    dead-letters: bytes held as a uuid and a single-precision key held as text before
    :data:`FULL_LOAD_FORM_MIN_PLUGIN_VERSION`, the others before
    :data:`COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION`. Pure."""
    if plugin_writes_full_load_forms(sink_plugin):
        return []
    text = not plugin_writes_by_column_type(sink_plugin)
    return [
        e for e in dict.fromkeys(entries) if text or e[3] in (BINARY_AS_UUID, SINGLE_FLOAT_KEY)
    ]


def plugin_writes_as_bundled(plugin_version: object, *, postgres: bool = False) -> bool:
    """Does a stack whose ``PluginVersion`` parameter is ``plugin_version`` write every change
    the way this version's bundled sink does?

    ``v<N>`` with N at least :data:`BUNDLED_WRITES_MIN_PLUGIN_VERSION`'s and, for a
    ``postgres`` source, at least every :data:`POSTGRES_WRITE_BUMPS` version: what changed
    since only adds detail to dead-letter reasons, so redeploying such a stack is optional.
    ``None``, ``""`` and any other shape are ``False``. Pure.
    """
    needed = [BUNDLED_WRITES_MIN_PLUGIN_VERSION, *(POSTGRES_WRITE_BUMPS if postgres else ())]
    return all(_plugin_at_least(plugin_version, version) for version in needed)


def dead_letter_changes_since(
    plugin_version: object, bundled: object
) -> "Optional[tuple[str, ...]]":
    """What a stack on sink plugin ``plugin_version`` misses against ``bundled`` (both
    ``v<N>``) when every bump after it up to ``bundled`` changed only the text of a dead
    letter: each bump's words in :data:`SINK_PLUGIN_BUMPS`, oldest first, ``()`` when it misses
    nothing. ``None`` when a bump in between changed what the sink writes or has no row (the
    older-plugin notice then warns), when ``plugin_version`` is not older, and for any other
    shape. Pure."""
    found = _PLUGIN_VERSION_RE.fullmatch(str(plugin_version or "").strip())
    ours = _PLUGIN_VERSION_RE.fullmatch(str(bundled or "").strip())
    if not (found and ours):
        return None
    texts = dict(SINK_PLUGIN_BUMPS)
    changes = [
        texts.get(f"v{n}") for n in range(int(found.group(1)) + 1, int(ours.group(1)) + 1)
    ]
    return tuple(filter(None, changes)) if changes and None not in changes else None


def plugin_version_is_older(deployed: object, bundled: object) -> bool:
    """Is a stack's ``PluginVersion`` ``deployed`` older than ``bundled`` (both ``v<N>``)?

    ``None``, ``""`` and any other shape are ``False``: an unknown plugin is not called
    older. Pure.
    """
    found = _PLUGIN_VERSION_RE.fullmatch(str(deployed or "").strip())
    ours = _PLUGIN_VERSION_RE.fullmatch(str(bundled or "").strip())
    return bool(found and ours) and int(found.group(1)) < int(ours.group(1))


def _replace_filled(
    filled: "Sequence[tuple[str, str]]", values: "Mapping[str, str]", after: str
) -> list[tuple[str, str]]:
    """``filled`` with ``values`` set in place; a key ``filled`` lacks goes right after
    ``after`` (which ``filled`` must hold). Order is otherwise kept."""
    present = {key for key, _ in filled}
    out: list[tuple[str, str]] = []
    for key, value in filled:
        out.append((key, values.get(key, value)))
        if key == after:
            out.extend((k, v) for k, v in values.items() if k not in present)
    return out


def choose_rekey_routing(
    params: "CdcStackParams", plugin_version: object
) -> "CdcStackParams":
    """``params`` with each eligible re-keyed table moved from MessageKeyColumns to
    SinkKeyColumns -- ONLY when the deployed stack's sink plugin reads SinkKeyColumns.

    Debezium then keys those tables' change records on the SOURCE primary key (they are no
    longer in ``message.key.columns``), so every change to one row stays on one partition in
    source order, and the sink writes them by the composite key (G15). A table moves only when
    its MessageKeyColumns entry equals its ``params.sink_keyable`` key. ``plugin_version`` is
    the DEPLOYED stack's ``PluginVersion`` (it changes only on Deploy infra; a Start carries it
    forward), so an older plugin -- which would ignore the sink key -- is never sent a routing
    it cannot apply. Idempotent; returns ``params`` itself when nothing moves. Pure.
    """
    if not params.sink_keyable or not plugin_supports_sink_keys(plugin_version):
        return params
    filled = dict(params.filled)
    if "MessageKeyColumns" not in filled:
        return params
    message_keys = _parse_message_key_columns(filled.get("MessageKeyColumns", ""))
    moved = {
        table: cols
        for table, cols in message_keys.items()
        if params.sink_keyable.get(table) == cols
    }
    if not moved:
        return params
    sink_keys = _parse_message_key_columns(filled.get("SinkKeyColumns", ""))
    for table, cols in moved.items():
        del message_keys[table]
        sink_keys[table] = cols
    return params.model_copy(
        update={
            "filled": _replace_filled(
                params.filled,
                {
                    "MessageKeyColumns": format_message_key_columns(message_keys),
                    "SinkKeyColumns": format_message_key_columns(sink_keys),
                },
                after="MessageKeyColumns",
            )
        }
    )


# The cdc-stack parameters of the source value converter: which one the source connector runs
# (mysql57, mysql80 or postgres), and the PostgreSQL columns it sends as text.
CDC_SOURCE_VALUE_CONVERTER_PARAM = "SourceValueConverter"
CDC_SOURCE_TEXT_COLUMNS_PARAM = "SourceTextColumns"
SOURCE_VALUE_CONVERTER_POSTGRES = "postgres"


def mysql_value_converter(server_version: object) -> "Optional[str]":
    """The ``SourceValueConverter`` of a MySQL server whose ``VERSION()`` is
    ``server_version``: ``mysql57`` up to 5.7, else ``mysql80``. ``None`` when it does not
    start with a version number. Pure."""
    found = re.match(r"\s*(\d+)\.\d+", str(server_version or ""))
    if not found:
        return None
    return "mysql57" if int(found.group(1)) < 8 else "mysql80"


def with_source_text(
    params: "CdcStackParams", converter: str, text_columns: str = ""
) -> "CdcStackParams":
    """``params`` with the source value converter's two parameters set. Pure."""
    values = {
        CDC_SOURCE_VALUE_CONVERTER_PARAM: converter,
        CDC_SOURCE_TEXT_COLUMNS_PARAM: text_columns,
    }
    kept = [(key, value) for key, value in params.filled if key not in values]
    return params.model_copy(update={"filled": [*kept, *values.items()]})


def choose_source_text(params: "CdcStackParams", plugin_version: object) -> "CdcStackParams":
    """``params`` without the source value converter's parameters unless the deployed stack's
    ``PluginVersion`` is ``plugin_version`` with the converter in its source plugin.

    The version is all it takes: the plugin ZIP and PluginVersion are deployed together, and a
    Start changes neither. Pure.
    """
    if plugin_writes_source_text(plugin_version):
        return params
    ours = (CDC_SOURCE_VALUE_CONVERTER_PARAM, CDC_SOURCE_TEXT_COLUMNS_PARAM)
    kept = [(key, value) for key, value in params.filled if key not in ours]
    return params.model_copy(update={"filled": kept}) if len(kept) < len(params.filled) else params


def source_text_size_refusal(params: "CdcStackParams") -> "Optional[str]":
    """Why Start CDC must not send ``SourceTextColumns``, or ``None``: it is over
    CloudFormation's limit with the key columns alone, which cannot be left out (their changes
    would not find the rows Full Load wrote). Pure."""
    size = len(str(dict(params.filled).get(CDC_SOURCE_TEXT_COLUMNS_PARAM, "")).encode("utf-8"))
    if size <= CDC_PARAMETER_BYTE_LIMIT:
        return None
    return (
        "The primary key columns of type bit varying, money, an array, or numeric without a "
        f"precision that Aurora DSQL holds as text need {size:,} bytes in the CDC configuration "
        f"({CDC_SOURCE_TEXT_COLUMNS_PARAM}), over CloudFormation's "
        f"{CDC_PARAMETER_BYTE_LIMIT:,}-byte limit for one parameter. No connectors were "
        "changed. Change the type of some of these columns in Schema Conversion (their Aurora "
        "DSQL tables must then be recreated), then Start CDC. Or use Start over with fewer of "
        "these tables."
    )


def one_partition_refusal(
    tables: "Iterable[str]", stack_parameters: "Mapping[str, object]"
) -> "Optional[str]":
    """Why CDC must not start on the stack whose live parameters are ``stack_parameters``, or
    ``None``: it gives one of ``tables`` (core.key_rounding ``one_partition_tables``) a topic
    with more than one partition. Pure."""
    from dsql_migrator.core.cdc_kafka_prep import parse_partitions_map

    lead = stack_parameters.get("TopicPrefix") or CDC_DEFAULT_TOPIC_PREFIX
    planned = parse_partitions_map(str(stack_parameters.get("SinkTopicPartitions") or ""))
    default = int(str(stack_parameters.get("TopicDefaultPartitions") or 1))
    split = [table for table in tables if planned.get(f"{lead}.{table}", default) > 1]
    if not split:
        return None
    one = len(split) == 1
    return (
        f"{_bounded_names(split)} {'has' if one else 'have'} a key column whose type on Aurora "
        "DSQL keeps less of the source's value (a timestamp changed to date, for example). Only "
        "a Kafka topic with one partition keeps the changes of such a table in order. The "
        f"deployed CDC infrastructure gives {'it' if one else 'them'} more than one, so CDC "
        f"could lose rows. No connectors were changed. {_PLUGIN_REDEPLOY} Or set the key column "
        "back to the converted type in Schema Conversion, apply it and load the table with Drop "
        "& reload. Then Start CDC."
    )


def _bounded_names(names: "Sequence[str]") -> str:
    shown = sorted(names)[:5]
    more = len(names) - len(shown)
    return ", ".join(shown) + (f" and {more} more" if more > 0 else "")


def rekey_routing_log_lines(
    before: "CdcStackParams", after: "CdcStackParams", plugin_version: object
) -> list[str]:
    """The Start CDC deploy-log line(s) for how re-keyed tables are routed. Pure.

    One line naming the tables keyed on the source primary key (``after``'s SinkKeyColumns),
    or -- when the deployed sink plugin cannot read it -- one line naming the eligible tables
    kept on the composite key, the redeploy that changes it, and what that redeploy costs on
    this engine (the delete also deletes the stream position; ``EngineType`` is only set on a
    PostgreSQL stack). No line when no table is eligible (every MySQL or PostgreSQL stack
    without a re-keyed table).
    """
    lines: list[str] = []
    routed = sorted(_parse_message_key_columns(dict(after.filled).get("SinkKeyColumns", "")))
    if routed:
        lines.append(
            "Re-keyed tables are keyed on their source primary key in the change stream, so "
            "every change to a row stays in order, and are written to Aurora DSQL by their "
            f"composite primary key: {_bounded_names(routed)}."
        )
    if plugin_supports_sink_keys(plugin_version):
        return lines
    message_keys = _parse_message_key_columns(dict(after.filled).get("MessageKeyColumns", ""))
    kept = sorted(
        table
        for table, cols in before.sink_keyable.items()
        if message_keys.get(table) == cols
    )
    if not kept:
        return lines
    version = str(plugin_version).strip() if plugin_version is not None else ""
    if _PLUGIN_VERSION_RE.fullmatch(version):
        because = f"because this CDC infrastructure runs sink plugin {version} and"
    else:
        because = "because the sink plugin version of this CDC infrastructure is unknown, and"
    if dict(after.filled).get("EngineType") == "postgres":
        cost = (
            "On PostgreSQL the delete also drops the replication slot, so the next Start CDC "
            "reads every table again (Full load + CDC: choose 'Re-snapshot every table "
            "instead'), and a row the source deleted meanwhile stays on Aurora DSQL."
        )
    else:
        cost = (
            "On MySQL the delete also deletes the stream position: the next Start CDC re-reads "
            "the binlog from the Full Load watermark, or, with CDC only, begins at the source's "
            "current position, so changes made after the last one Aurora DSQL applied are not "
            "replicated."
        )
    lines.append(
        f"Re-keyed tables ({_bounded_names(kept)}) stay keyed on their composite primary key "
        f"in the change stream, {because} keying them on the source primary key needs "
        f"{SINK_KEYS_MIN_PLUGIN_VERSION} or later. To get it, Delete CDC infrastructure and "
        f"deploy it again. {cost}"
    )
    return lines


def rekey_parameter_size_refusal(params: "CdcStackParams") -> "Optional[str]":
    """Why Start CDC must not send these re-key parameters, or ``None``. Pure.

    CloudFormation caps one parameter value at :data:`CDC_PARAMETER_BYTE_LIMIT` bytes, and
    MessageKeyColumns / SinkKeyColumns each carry a ``table:columns`` entry per re-keyed
    table. An oversized value would fail the stack update mid-Start; this refuses it before
    anything is changed, with the remedy.
    """
    filled = dict(params.filled)
    for key in ("MessageKeyColumns", "SinkKeyColumns"):
        size = len(str(filled.get(key, "") or "").encode("utf-8"))
        if size > CDC_PARAMETER_BYTE_LIMIT:
            return (
                f"The composite primary keys of the re-keyed tables need {size:,} bytes in "
                f"the CDC configuration ({key}), over CloudFormation's "
                f"{CDC_PARAMETER_BYTE_LIMIT:,}-byte limit for one parameter. No connectors "
                "were changed. Set some of these tables back to "
                "\"Keep source PK\" in Schema Conversion (their Aurora DSQL tables must then "
                "be recreated with that key), then Start CDC."
            )
    return None


# The cdc-stack parameters that carry an entry per captured table: its name, its topic, its
# topic's partition count, or (TopicGroupInclude2 / 4) its topic when the size plan elevates
# it. Each is ONE parameter, so these lists are what bounds the tables one pipeline captures.
CDC_TABLE_LIST_PARAMS: tuple[str, ...] = (
    "TableIncludeList",
    "SinkTopics",
    "SinkTopicPartitions",
    "TopicGroupInclude2",
    "TopicGroupInclude4",
)


def oversized_table_list(
    filled: "Iterable[tuple[str, object]]",
) -> "Optional[tuple[str, int]]":
    """The largest of :data:`CDC_TABLE_LIST_PARAMS` in ``filled`` over
    :data:`CDC_PARAMETER_BYTE_LIMIT` bytes, with its size in bytes, or ``None``. Pure."""
    sizes = {
        key: len(str(value or "").encode("utf-8"))
        for key, value in filled
        if key in CDC_TABLE_LIST_PARAMS
    }
    over = [key for key, size in sizes.items() if size > CDC_PARAMETER_BYTE_LIMIT]
    if not over:
        return None
    key = max(over, key=sizes.__getitem__)
    return key, sizes[key]


def list_parameter_size_refusal(
    filled: "Iterable[tuple[str, object]]",
) -> "Optional[str]":
    """Why these cdc-stack parameters must not be sent, or ``None``. Pure.

    CloudFormation caps one parameter value at :data:`CDC_PARAMETER_BYTE_LIMIT` bytes, and
    each of :data:`CDC_TABLE_LIST_PARAMS` grows with the captured tables. An oversized one
    fails CreateStack / UpdateStack with a bare ValidationError -- after the plugins were
    uploaded, and on Full load + CDC possibly after the whole load -- so this refuses it
    first, naming the largest one (:func:`oversized_table_list`), its size and the remedy.
    """
    found = oversized_table_list(filled)
    if found is None:
        return None
    key, size = found
    return (
        f"The captured tables need {size:,} bytes in the CDC configuration ({key}), "
        f"over CloudFormation's {CDC_PARAMETER_BYTE_LIMIT:,}-byte limit for one parameter. "
        + CDC_TABLE_LIST_REMEDY
    )


def _shown_name(name: str) -> str:
    """``name`` with each character that does not show written as its code point, ``<U+0020>``:
    whitespace, a control or format character (a zero-width space), and an unassigned or
    private-use code point (Unicode categories Z* and C*). Pure."""
    return "".join(
        f"<U+{ord(ch):04X}>" if unicodedata.category(ch)[0] in "ZC" else ch for ch in name
    )


def _sink_topics(filled: "Iterable[tuple[str, object]]") -> "tuple[str, list[str]]":
    """``(<TopicPrefix>., the SinkTopics topics)``, each topic as sent, never stripped. Pure.

    Every topic starts with ``<TopicPrefix>.``, so a part that does not comes from a comma
    inside the previous table's name and is joined back onto it. Known, accepted gap: a name
    holding the literal text ``,<TopicPrefix>.`` still reads as two legal names.
    """
    values = dict(filled)
    raw = str(values.get("SinkTopics") or "")
    lead = f"{values.get('TopicPrefix') or CDC_DEFAULT_TOPIC_PREFIX}."
    topics: list[str] = []
    if raw:
        for part in raw.split(","):
            if topics and not part.startswith(lead):
                topics[-1] += "," + part
            else:
                topics.append(part)
    return lead, topics


def _has_empty_part(name: str) -> bool:
    """Is the part of ``name`` before or after its first '.' empty (``.shop.t``)? Pure."""
    db, _, table = name.partition(".")
    return not db or not table


def _classify_topics(
    lead: str,
    topics: "Iterable[str]",
    *,
    dotted_ok: bool,
    dotted_schema: "frozenset[str]",
) -> "tuple[list[str], list[str], list[str], list[list[str]]]":
    """``(illegal, refused_dotted, dotted_schema_hits, groups)``: the tables of ``topics``
    CDC cannot stream, by why, each named once without ``lead`` (``<TopicPrefix>.``) and in
    the order of ``topics``. Pure.

    - illegal: the topic holds a character Kafka refuses (:data:`_KAFKA_TOPIC_CHARS`; a set
      test, not a regex -- ``$`` would let a trailing newline through; a trailing space is
      refused, never stripped).
    - A legal topic with two or more '.' after ``lead`` holds a '.' inside the database,
      schema or table name (one inside TopicPrefix does not count; a topic under another
      prefix is judged on its characters only). Such a name goes to
      - dotted_schema_hits when it is one of ``dotted_schema`` (the tables Evaluation reported
        DOTTED_SCHEMA_NAME on), on any sink plugin;
      - refused_dotted when the part before or after its first '.' is empty (``.shop.t``,
        which the catalog read never produces), on any sink plugin, and every other one
        without ``dotted_ok`` (a sink plugin older than
        :data:`DOTTED_TABLE_MIN_PLUGIN_VERSION`, or one this version cannot identify);
      - otherwise (``dotted_ok``, a '.' inside the table name) it is judged with the others.
    - groups: among the names not refused above, those whose topics are equal once '.' and
      '_' are the same character (Kafka's Topic.hasCollision: case counts, '-' does not).
      Only groups of two or more; a name refused above is never in one.
    """
    illegal: list[str] = []
    refused_dotted: list[str] = []
    dotted_schema_hits: list[str] = []
    unified: dict[str, list[str]] = {}
    for topic in dict.fromkeys(topics):
        name = topic.removeprefix(lead)
        if not set(topic) <= _KAFKA_TOPIC_CHARS:
            illegal.append(name)
            continue
        if topic.startswith(lead) and name.count(".") > 1:
            if name in dotted_schema:
                dotted_schema_hits.append(name)
                continue
            if _has_empty_part(name) or not dotted_ok:
                refused_dotted.append(name)
                continue
        unified.setdefault(topic.replace(".", "_"), []).append(name)
    groups = [group for group in unified.values() if len(group) > 1]
    return illegal, refused_dotted, dotted_schema_hits, groups


def _classify_filled(
    filled: "Iterable[tuple[str, object]]",
    sink_plugin: object,
    dotted_schema_tables: "Optional[Iterable[str]]",
) -> "tuple[str, list[str], tuple[list[str], list[str], list[str], list[list[str]]]]":
    """``(lead, SinkTopics topics, _classify_topics(...))`` for these cdc-stack parameters on
    a stack whose sink plugin is ``sink_plugin``. Pure."""
    lead, topics = _sink_topics(filled)
    return lead, topics, _classify_topics(
        lead,
        topics,
        dotted_ok=plugin_reads_dotted_tables(sink_plugin),
        dotted_schema=frozenset(dotted_schema_tables or ()),
    )


def topic_name_problems(
    names: "Iterable[str]", prefix: str = CDC_DEFAULT_TOPIC_PREFIX
) -> "tuple[list[str], list[list[str]]]":
    """``(illegal, groups)`` for Evaluation: the tables of ``names`` (``<db>.<table>`` or
    ``<schema>.<table>``) whose Kafka topic ``<prefix>.<name>`` holds a character Kafka
    refuses, and the groups of two or more whose topics differ only in a '.' against a '_',
    each name once, in the order of ``names``. Judged as :func:`topic_name_refusal` judges
    them on CDC infrastructure whose sink plugin streams a table whose name holds a '.'
    (:data:`DOTTED_TABLE_MIN_PLUGIN_VERSION`): such a name is no problem on its own, and one
    inside a database or schema name is Evaluation's own DOTTED_SCHEMA_NAME. Pure."""
    lead = f"{prefix}."
    illegal, _dotted, _hits, groups = _classify_topics(
        lead, [f"{lead}{name}" for name in names], dotted_ok=True, dotted_schema=frozenset()
    )
    return illegal, groups


def topic_name_refused_tables(
    filled: "Iterable[tuple[str, object]]",
    *,
    sink_plugin: object = None,
    dotted_schema_tables: "Optional[Iterable[str]]" = None,
) -> list[str]:
    """The captured tables CDC cannot stream (:func:`topic_name_refusal`, with the same
    ``sink_plugin`` and ``dotted_schema_tables``), each once, in SinkTopics order, named as
    written (without the topic prefix). Pure."""
    lead, topics, (illegal, dotted, hits, groups) = _classify_filled(
        filled, sink_plugin, dotted_schema_tables
    )
    refused = {*illegal, *dotted, *hits, *(name for group in groups for name in group)}
    names = dict.fromkeys(topic.removeprefix(lead) for topic in topics)
    return [name for name in names if name in refused]


def _together(group: "Sequence[str]") -> str:
    first, *rest = sorted(group)
    others = rest[0] if len(rest) == 1 else f"{', '.join(rest[:-1])} and {rest[-1]}"
    return f"{first} together with {others}"


# The redeploy a refusal on an older sink plugin names, with what it costs on each engine
# (:func:`topic_name_refusal`, :func:`network_type_plugin_refusal`).
_PLUGIN_REDEPLOY = (
    "Delete CDC infrastructure and deploy it again (on MySQL, CDC then starts again from the "
    "Full Load's start point or your Manual start point; on PostgreSQL the teardown also drops "
    "the replication slot, and the Delete confirmation says what Start CDC then needs)."
)


def _identified_plugin(sink_plugin: object) -> "Optional[str]":
    """``sink_plugin`` as written (``v<N>``, stripped), or ``None`` when it is not one."""
    version = str(sink_plugin).strip() if sink_plugin is not None else ""
    return version if _PLUGIN_VERSION_RE.fullmatch(version) else None


def _old_plugin_fact(names: "Sequence[str]", sink_plugin: object) -> str:
    """The fact :func:`topic_name_refusal` states for a table whose name holds a '.' on a
    stack whose sink plugin (``sink_plugin``) predates :data:`DOTTED_TABLE_MIN_PLUGIN_VERSION`
    or cannot be identified. Pure."""
    version = _identified_plugin(sink_plugin)
    if version is not None:
        deployed = f"it was deployed with CDC sink plugin {version}, which reads"
    else:
        deployed = (
            "it was deployed with a CDC sink plugin this version cannot identify, which may read"
        )
    return (
        f"CDC cannot stream {_bounded_names(names)} on this CDC infrastructure: {deployed} "
        "every '.' in a table's qualified name as the one between its database or schema and "
        "its table, so each change to such a table would fail or land in another table. CDC "
        "infrastructure deployed with this version (sink plugin "
        f"{DOTTED_TABLE_MIN_PLUGIN_VERSION} or later) streams it: {_PLUGIN_REDEPLOY}"
    )


def topic_name_refusal(
    filled: "Iterable[tuple[str, object]]",
    *,
    sink_plugin: object = None,
    dotted_schema_tables: "Optional[Iterable[str]]" = None,
) -> "Optional[str]":
    """Why CDC cannot stream these captured tables, or ``None``. Pure.

    Each captured table's Kafka topic is ``<TopicPrefix>.<db>.<table>`` (MySQL) or
    ``<TopicPrefix>.<schema>.<table>`` (PostgreSQL), as written in SinkTopics. ``sink_plugin``
    is the PluginVersion of the stack the capture is judged for (Deploy CDC infrastructure:
    the bundled one; Start CDC and Retry CDC: the deployed one); ``None``, or any value this
    version cannot identify, is judged as the oldest. ``dotted_schema_tables`` are the tables
    Evaluation reported DOTTED_SCHEMA_NAME on; ``None`` when no Evaluation report is known.
    These names fail (:func:`_classify_topics`), and this refuses them first, the facts in
    this order:

    - a character Kafka refuses in a topic name (it allows only ASCII letters, digits, '.',
      '_' and '-'). Both topic pre-create paths catch only an existing topic, so such a name
      failed Start CDC after the infrastructure was deployed: an opaque rollback on the Lambda
      path, about 2 minutes of retries blaming the network on the External one -- and a
      comma, or whitespace ending a table name, was trimmed into a legal name, so Start
      succeeded and the table was never captured (read from the code, not seen live). A
      character that does not show is written as its code point (:func:`_shown_name`).
    - a table of a database or schema whose name holds a '.' (one of
      ``dotted_schema_tables``), on any sink plugin. No step supports such a name, and its
      changes cannot be told from those of the table its name reads as at its first '.': on
      MySQL, table ``t`` of database ``my.db`` and table ``db.t`` of database ``my`` have the
      same table id, which the include entry captures both of (the capture is not limited to
      the selected databases), and the sink dead-letters a change whose database or schema
      name holds a '.'.
    - a name whose part before or after its first '.' is empty (``.shop.t``, which the catalog
      read never produces), on any sink plugin: the sink cannot read a database or schema and
      a table from it.
    - a '.' inside a table name on a sink plugin older than
      :data:`DOTTED_TABLE_MIN_PLUGIN_VERSION` (:func:`plugin_reads_dotted_tables`). Kafka takes
      the topic, but that sink splits a qualified name on every '.'
      (DsqlDialect.quoteQualified), so every change to the table failed, and takes a
      tombstone's table from the topic's last two segments (DebeziumEvents.tableFromTopic), so
      a delete on public."public.orders" removed the same-keyed row of public.orders (read
      from the sink's code, not tested live). From that version on, the sink reads a qualified
      name at its first '.', dead-letters a change that names no source table, and skips every
      tombstone (the op=d before it is the delete), and TableIncludeList carries the exact
      escaped entry (:func:`table_include_entry`), so such a table streams. The text names the
      deployed plugin and Delete CDC infrastructure and deploy it again, with what that costs
      on each engine.
    - two names whose topics differ only in a '.' against a '_': Kafka refuses the second
      topic (INVALID_TOPIC_EXCEPTION), and both seeders pre-create every SinkTopics entry, so
      Start CDC failed after the infrastructure was deployed. Where a '.' inside a table name
      streams, such a name is one of them (``shop.orders.v2`` with ``shop.orders_v2``).

    No check against the stack's own topics is needed: dsql-sink-dlq and
    ``<stack>-debezium-source-offsets`` hold neither '.' nor '_' (a stack name is letters,
    digits and hyphens), ``<TopicPrefix>.schema-history`` unifies to a name with one '_' after
    the prefix, the heartbeat and MSK Connect internal topics start with "__", and a table
    topic unifies to ``<TopicPrefix>_<db>_<table>``, with at least two.

    :data:`CDC_TOPIC_NAME_DOTTED_SCHEMA` follows the facts once when a refused name may belong
    to a database or schema whose name holds a '.', which no step supports (Full load only
    included): with ``dotted_schema_tables`` known, when a refused name is one of them;
    without them, when a refused name holds two or more '.' (the names alone cannot tell
    ``my.db.t``, database ``my.db``, from ``shop.a.b``). The remedy
    (:data:`CDC_TOPIC_NAME_REMEDY`) ends the text, last: the Data Migration step strips it
    with ``removesuffix`` before its own routes.
    """
    dotted_schema = frozenset(dotted_schema_tables or ())
    _lead, _topics, (illegal, dotted, hits, groups) = _classify_filled(
        filled, sink_plugin, dotted_schema
    )
    empty = [name for name in dotted if _has_empty_part(name)]
    older = [name for name in dotted if not _has_empty_part(name)]
    facts: list[str] = []
    if illegal:
        facts.append(
            f"CDC cannot stream {_bounded_names([_shown_name(n) for n in illegal])}: each "
            "table's Kafka topic is named after its database or schema and its table, and Kafka "
            "allows only ASCII letters, digits, '.', '_' and '-' in a topic name."
        )
    if hits:
        facts.append(
            f"CDC cannot stream {_bounded_names(hits)}: Evaluation found a database or schema "
            "whose name holds a '.' that each of these names begins with (DOTTED_SCHEMA_NAME), "
            "so CDC cannot tell its changes apart from those of another table read under the "
            "same name."
        )
    if empty:
        facts.append(
            f"CDC cannot stream {_bounded_names(empty)}: the part of its name before or after "
            "its first '.' is empty, so CDC cannot tell its database or schema from its table."
        )
    if older:
        facts.append(_old_plugin_fact(older, sink_plugin))
    if groups:
        texts = sorted(_together(group) for group in groups)
        more = len(texts) - 5
        shown = ", or ".join(texts[:5]) + (f", and {more} more like them" if more > 0 else "")
        facts.append(
            f"CDC cannot stream {shown}: Kafka does not allow two topics whose names differ "
            "only in a '.' against a '_', so CDC can stream only one of "
            f"{'them' if len(groups) == 1 else 'each'}."
        )
    if not facts:
        return None
    refused = [*illegal, *dotted, *hits, *(name for group in groups for name in group)]
    if dotted_schema_tables is None:
        may_be_dotted_schema = any(name.count(".") > 1 for name in refused)
    else:
        may_be_dotted_schema = any(name in dotted_schema for name in refused)
    if may_be_dotted_schema:
        facts.append(CDC_TOPIC_NAME_DOTTED_SCHEMA)
    return " ".join(facts) + " " + CDC_TOPIC_NAME_REMEDY


# The redeploy a network-type refusal names: alone where the table set is already fixed (a
# submitted Start CDC's own re-check), else followed by the route that needs none.
CDC_NETWORK_TYPE_REDEPLOY = (
    "CDC infrastructure deployed with this version (sink plugin "
    f"{NETWORK_TYPE_MIN_PLUGIN_VERSION} or later) streams such a table: {_PLUGIN_REDEPLOY}"
)
# The remedy a network-type refusal ends with (:func:`network_type_plugin_refusal`): the
# redeploy, then the route that needs none. The Data Migration step strips it with
# ``removesuffix`` before its own routes, as for CDC_TOPIC_NAME_REMEDY.
CDC_NETWORK_TYPE_REMEDY = (
    f"{CDC_NETWORK_TYPE_REDEPLOY} Or leave such a table out of this CDC pipeline (it stays on "
    "Aurora DSQL as it is, and CDC and Validation skip it) and copy it in a Full load only "
    "migration once its writes stop."
)


def network_type_plugin_refusal(
    tables: "Iterable[str]", *, sink_plugin: object = None
) -> "Optional[str]":
    """Why CDC cannot stream these captured tables on a stack whose sink plugin is
    ``sink_plugin``, or ``None``. Pure.

    ``tables`` are the captured tables whose Aurora DSQL table has a column of one of
    :data:`NETWORK_COLUMN_TYPES` (the Data Migration step judges that from the target catalog
    or the applied DDL; this module holds no target types, so the deployer has no such
    backstop). Debezium sends such a value as a plain string, and a sink plugin older than
    :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION` (:func:`plugin_streams_network_types`) binds it as
    varchar, which Aurora DSQL refuses for such a column: 42804 on an insert or update, 42883
    on a delete's key compare -- both read as a type change, so each such change was
    dead-lettered under a drift banner. ``sink_plugin`` is the PluginVersion of the stack the
    capture is judged for (Start CDC and Retry CDC: the deployed one -- Deploy CDC
    infrastructure registers the bundled one, which streams them); ``None``, or any value this
    version cannot identify, is judged as the oldest. The text names the tables (at most five,
    :func:`_bounded_names`) and the deployed plugin, and ends with
    :data:`CDC_NETWORK_TYPE_REMEDY`.
    """
    names = list(dict.fromkeys(tables))
    if not names or plugin_streams_network_types(sink_plugin):
        return None
    one = len(names) == 1
    return (
        f"CDC cannot stream {_bounded_names(names)} on this CDC infrastructure: "
        f"{'it has' if one else 'each has'} an inet, cidr, macaddr or macaddr8 column on Aurora "
        f"DSQL, and {_network_type_varchar_reason(one)}. "
        f"{deployed_sink_plugin_sentence(sink_plugin)} {CDC_NETWORK_TYPE_REMEDY}"
    )


def _network_type_varchar_reason(one: bool) -> str:
    """Why a sink plugin older than :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION` cannot stream a
    network-address column, for one table (``one``) or several: what
    :func:`network_type_plugin_refusal` and :func:`network_type_reload_sentence` say. Pure."""
    return (
        f"a CDC sink plugin older than {NETWORK_TYPE_MIN_PLUGIN_VERSION} sends such a value as "
        "varchar, which Aurora DSQL refuses for these types, so the sink would dead-letter "
        f"{'its' if one else 'their'} changes (42804, or 42883 for a delete by such a key)"
    )


def network_type_reload_sentence(
    tables: "Iterable[str]",
    *,
    sink_plugin: object = None,
    opening: bool = False,
    inet_keyed: "Iterable[str]" = (),
) -> "Optional[str]":
    """What the Full Load card's network-type warning (the Data Migration step's
    ``cdc_pre_load_network_type_warning``) says about ``tables``, or ``None`` when there is
    none: captured tables that Aurora DSQL holds with no column of one of
    :data:`NETWORK_COLUMN_TYPES` that CDC captures, while the applied Schema Conversion DDL
    gives them such a column -- which the catalog may have as text (as 0.1.591 and earlier
    created it), as another type (edited), or not at all (the source gained it after the table
    was created). A Drop & reload, or an Apply with Replace existing objects, re-creates them
    with it, which a sink plugin older than :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION` cannot
    stream; a load that keeps them as they are can. The text claims nothing about what type,
    if any, the catalog gives that column, so it is true in every one of those states.

    With ``opening`` the text opens the warning's body, when no table is refused by the
    catalog (:func:`network_type_plugin_refusal`'s facts are not there to say why such a
    column cannot stream, so it says so itself, on ``sink_plugin`` -- the deployed one);
    without, it follows those facts. The text names the tables (at most five,
    :func:`_bounded_names`). Pure.

    ``inet_keyed`` are the tables whose PostgreSQL inet primary key is a character column
    (:data:`CDC_INET_TEXT_KEY_HEADER`'s warning, on the same Full Load card): kept as they
    are, CDC would not find the rows Full Load writes, so they are not told to load without
    re-creating them, but to redeploy CDC infrastructure for the Drop & reload that warning
    asks for."""
    names = list(dict.fromkeys(tables))
    if not names:
        return None
    keyed_set = set(inet_keyed)
    keyed = [name for name in names if name in keyed_set]
    if keyed:
        return _network_type_reload_with_inet_keys(
            names, keyed, sink_plugin=sink_plugin, opening=opening
        )
    one = len(names) == 1
    it = "it" if one else "them"
    as_is = "it is" if one else "they are"
    keep = f"so CDC can stream {it} as {as_is}"
    load = f"load {it} without re-creating {it}."
    if not opening:
        return (
            f"{_bounded_names(names)} {'has' if one else 'have'} no such column that CDC "
            f"captures on Aurora DSQL now, {keep}, but a Drop & reload, or an Apply with Replace "
            f"existing objects, re-creates {it} from Schema Conversion's DDL with such a column: "
            f"{load}"
        )
    return (
        f"A Drop & reload, or an Apply with Replace existing objects, re-creates "
        f"{_bounded_names(names)} from Schema Conversion's DDL with an inet, cidr, macaddr or "
        "macaddr8 column, which CDC cannot stream on this CDC infrastructure: "
        f"{_network_type_varchar_reason(one)}. {deployed_sink_plugin_sentence(sink_plugin)} "
        f"On Aurora DSQL now, {'the table has' if one else 'the tables have'} no such column "
        f"that CDC captures, {keep}: {load}"
    )


def _network_type_reload_with_inet_keys(
    names: "Sequence[str]", keyed: "Sequence[str]", *, sink_plugin: object, opening: bool
) -> str:
    """:func:`network_type_reload_sentence` when some of ``names`` (``keyed``) have an inet
    primary key held as a character column: those need the Drop & reload the inet-key
    warning asks for, which this CDC infrastructure cannot stream, so their sentence says to
    redeploy it before the load; the others (if any) can still stream as they are. Pure."""
    plain = [name for name in names if name not in set(keyed)]
    one = len(names) == 1
    if opening:
        text = (
            f"A Drop & reload, or an Apply with Replace existing objects, re-creates "
            f"{_bounded_names(names)} from Schema Conversion's DDL with an inet, cidr, macaddr "
            "or macaddr8 column, which CDC cannot stream on this CDC infrastructure: "
            f"{_network_type_varchar_reason(one)}. {deployed_sink_plugin_sentence(sink_plugin)}"
        )
        if plain:
            one_plain = len(plain) == 1
            it = "it" if one_plain else "them"
            text += (
                f" On Aurora DSQL now, {_bounded_names(plain)} {'has' if one_plain else 'have'} "
                f"no such column that CDC captures, so CDC can stream {it} as "
                f"{'it is' if one_plain else 'they are'}: load {it} without re-creating {it}."
            )
    else:
        text = (
            f"{_bounded_names(names)} {'has' if one else 'have'} no such column that CDC "
            "captures on Aurora DSQL now, but a Drop & reload, or an Apply with Replace "
            f"existing objects, re-creates {'it' if one else 'them'} from Schema Conversion's "
            "DDL with such a column."
        )
        if plain:
            one_plain = len(plain) == 1
            it = "it" if one_plain else "them"
            text += (
                f" CDC can stream {_bounded_names(plain)} as "
                f"{'it is' if one_plain else 'they are'}: load {it} without re-creating {it}."
            )
    one_keyed = len(keyed) == 1
    return (
        f"{text} {_bounded_names(keyed)} cannot stay as "
        f"{'it is' if one_keyed else 'they are'}: {'its' if one_keyed else 'their'} inet "
        f"primary key needs the Drop & reload that the warning '{CDC_INET_TEXT_KEY_HEADER}' "
        "describes, which CDC streams only on CDC infrastructure deployed again, so Delete "
        "CDC infrastructure and deploy it again before the load."
    )


def _network_type_unjudged_facts(names: "Sequence[str]", sink_plugin: object) -> str:
    """What :func:`network_type_unconfirmed_notice` and :func:`network_type_unread_refusal`
    open with: the applied DDL gives ``names`` such a column, the catalog read does not hold
    them, and which plugins stream such a column against a text one. Pure."""
    one = len(names) == 1
    return (
        f"The applied Schema Conversion DDL gives {_bounded_names(names)} an inet, cidr, "
        f"macaddr or macaddr8 column, but the Aurora DSQL catalog this step last read does not "
        f"hold {'it' if one else 'them'}. A CDC sink plugin older than "
        f"{NETWORK_TYPE_MIN_PLUGIN_VERSION} cannot stream such a column, while a text column "
        "(as 0.1.591 and earlier created these types) streams on any plugin. "
        f"{deployed_sink_plugin_sentence(sink_plugin)}"
    )


def network_type_unconfirmed_notice(
    tables: "Iterable[str]", *, sink_plugin: object = None
) -> "Optional[str]":
    """What the Start CDC section says, without refusing, about captured tables whose applied
    DDL gives them a column of one of :data:`NETWORK_COLUMN_TYPES` while the target catalog
    it last read does not hold them, on a stack whose sink plugin is ``sink_plugin`` (older
    than :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION`, or not identified), or ``None``. Pure.

    Such a table may be one 0.1.591 or earlier created with that column as text, which any
    plugin streams, so only the target as it is decides: Start CDC reads its network-address
    columns before it starts and refuses the table then (:func:`network_type_plugin_refusal`),
    or, when that read fails, stops until it succeeds (:func:`network_type_unread_refusal`).
    The text names the tables (at most five, :func:`_bounded_names`) and the deployed plugin."""
    names = list(dict.fromkeys(tables))
    if not names or plugin_streams_network_types(sink_plugin):
        return None
    one = len(names) == 1
    return (
        f"{_network_type_unjudged_facts(names, sink_plugin)} Start CDC reads the column types "
        f"on Aurora DSQL before it starts, and refuses {'the table' if one else 'such a table'} "
        "only if it has such a column there or that read fails."
    )


def network_type_unread_refusal(
    tables: "Iterable[str]", *, sink_plugin: object = None, error: "Optional[str]" = None
) -> "Optional[str]":
    """Why Start CDC stops for these captured tables when it cannot read their column types
    on Aurora DSQL, or ``None``. Pure.

    ``tables`` are the ones :func:`network_type_unconfirmed_notice` names: their applied DDL
    gives them a column of one of :data:`NETWORK_COLUMN_TYPES`, the target catalog the step
    last read does not hold them, and the stack's sink plugin ``sink_plugin`` cannot stream
    such a column. Each may be one 0.1.591 or earlier created as text, so the text does not
    say it has such a column: it says the read failed (``error``, the exception's class
    name), that nothing was changed, and to run Start CDC again once Aurora DSQL can be read
    -- and only then the redeploy (:data:`CDC_NETWORK_TYPE_REDEPLOY`), for a table that
    does have such a column there."""
    names = list(dict.fromkeys(tables))
    if not names or plugin_streams_network_types(sink_plugin):
        return None
    one = len(names) == 1
    failed = f" ({error})" if error else ""
    return (
        f"{_network_type_unjudged_facts(names, sink_plugin)} Start CDC could not read the column "
        f"types on Aurora DSQL{failed}, so CDC did not start and nothing was changed: run Start "
        "CDC (or Retry CDC) again once Aurora DSQL can be read. Start CDC then refuses "
        f"{'the table' if one else 'such a table'} only if it has such a column there. "
        f"{CDC_NETWORK_TYPE_REDEPLOY}"
    )


# The header of the warning that a PostgreSQL source's inet primary key is a character column
# on Aurora DSQL (inet_text_key_warning): after a Full load + CDC load, the Start CDC section
# and its dialog; before it, the Full Load card.
CDC_INET_TEXT_KEY_HEADER = "An inet primary key is stored as text on Aurora DSQL"

# Where the pre-load warning found the key as text (inet_text_key_warning's ``text_in``).
_INET_TEXT_KEY_WHERE = {
    "target": "on Aurora DSQL it is text now",
    "ddl": "Schema Conversion's DDL has it as text",
    "mixed": "on Aurora DSQL it is text now or Schema Conversion's DDL has it as text",
}


def _double_quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# With CDC only: when CDC copies the rows itself, so that a key it writes in another form than
# the stored one doubles every row and not only the updated ones (cdc_postgres.pg_snapshot_mode).
_INET_TEXT_KEY_CDC_ONLY_COPY = (
    "When CDC only first starts it copies every row again, unless it continues from the "
    "replication slot of an earlier Full load + CDC run"
)


def _inet_text_key_entry(table: str, column: str, target_type: str) -> str:
    """``"app"."hosts" (key column "ip", text)``: the table split at its first '.', as the
    sink splits it."""
    schema, dot, obj = table.partition(".")
    quoted = f"{_double_quoted(schema)}.{_double_quoted(obj)}" if dot else _double_quoted(table)
    return f"{quoted} (key column {_double_quoted(column)}, {target_type})"


def inet_text_key_warning(
    entries: "Iterable[tuple[str, str, str]]",
    *,
    before_load: bool = False,
    text_in: str = "target",
    redeploy: bool = False,
    cdc_only: bool = False,
) -> "Optional[tuple[str, str]]":
    """``(header, body)`` of the warning that a PostgreSQL source's ``inet`` primary key
    column is a character column on Aurora DSQL, or ``None`` when ``entries`` is empty. Pure.

    ``entries`` are ``(table, key column, target type)``. Full Load writes such a key's host
    address with its netmask (``1.2.3.4/32``, the text form of the source's inet) and CDC
    without it (``1.2.3.4``), so CDC does not find the row Full Load wrote: an update inserts
    a second copy and a delete leaves the row. Not a refusal: CDC streams the table, and only
    Validation would show the extra rows. The body names the keys (at most five,
    :func:`_bounded_names`) and the way out: keep the key as inet and re-create the table
    from Schema Conversion's DDL (Drop & reload), on CDC infrastructure that streams an inet
    column (version 0.1.592 or later, sink plugin :data:`NETWORK_TYPE_MIN_PLUGIN_VERSION`).

    ``before_load`` words it for the Full Load card before a Full load + CDC load, with
    ``text_in`` saying where the key is text: ``"target"`` (the table on Aurora DSQL),
    ``"ddl"`` (the applied DDL the load creates it from) or ``"mixed"`` (some keys each).
    Without it, for Start CDC (its section and its dialog), after the load.

    ``redeploy``: the deployed plugins are too old for a key of ``entries``, so the body also
    names the other way out, which keeps the key as text: CDC infrastructure deployed again
    with this version.

    ``cdc_only`` (after the load): this tool's Full Load wrote the rows and CDC only starts
    CDC, which copies every row again, so each gets its second copy at once; its reload needs
    a switch to Full load + CDC, since CDC only has no Full Load step.
    """
    listed = list(dict.fromkeys(_inet_text_key_entry(*entry) for entry in entries))
    if not listed:
        return None
    names = _bounded_names(listed)
    if before_load:
        where = _INET_TEXT_KEY_WHERE.get(text_in, _INET_TEXT_KEY_WHERE["mixed"])
        body = (
            f"{names}: the source column is inet, but {where}. Full Load writes a host address "
            "with its netmask (1.2.3.4/32) and CDC without it (1.2.3.4), so CDC would not find "
            "the rows this load writes: an update would insert a second copy of the row and a "
            "delete would leave it in place. Keep the key as inet: make sure Schema "
            "Conversion's DDL has the column as inet, and load with Drop & reload so the table "
            "is re-created from it, on CDC infrastructure deployed by version 0.1.592 or later."
        )
    else:
        copied = (
            f" {_INET_TEXT_KEY_CDC_ONLY_COPY}: each host address then gets a second copy at once."
            if cdc_only else ""
        )
        switch = (
            "switch the migration type to Full load + CDC (CDC only has no Full Load step) and "
            if cdc_only else ""
        )
        body = (
            f"{names}: the source column is inet, but on Aurora DSQL it is text. Full Load "
            "wrote a host address with its netmask (1.2.3.4/32) and CDC writes it without "
            "(1.2.3.4), so CDC does not find the row Full Load wrote: an update inserts a "
            "second copy of the row, a delete leaves it in place, and only Validation shows "
            f"it.{copied} Keep the key as inet: make sure Schema Conversion's DDL has the column "
            f"as inet, then {switch}reload the table on the Full Load step ('Reload specific "
            "tables…') choosing Drop & reload, so it is re-created from it, on CDC infrastructure "
            "deployed by version 0.1.592 or later."
        )
    if redeploy:
        body += (
            " Or keep it as text and, before you start CDC, Delete CDC infrastructure and "
            "deploy it again with this version of the tool: CDC then writes the netmask too."
        )
    return CDC_INET_TEXT_KEY_HEADER, body


def inet_text_key_info(
    entries: "Iterable[tuple[str, str, str]]",
    *,
    cdc_only: bool = False,
) -> "Optional[tuple[str, str]]":
    """``(header, body)`` of what Start CDC says about the same keys (``entries`` as in
    :func:`inet_text_key_warning`) on a sink plugin that writes the netmask
    (:func:`plugin_writes_inet_netmask`), or ``None`` when there is none: CDC finds the rows
    Full Load wrote, but not one written without the netmask before. ``cdc_only``: another
    tool may have loaded the table, no Full Load step is there to reload it, and CDC copies
    every row again when it first starts, which doubles each such row at once. Pure."""
    listed = list(dict.fromkeys(_inet_text_key_entry(*entry) for entry in entries))
    if not listed:
        return None
    if cdc_only:
        return CDC_INET_TEXT_KEY_HEADER, (
            f"{_bounded_names(listed)}: the source column is inet. CDC writes a host address "
            "with its netmask (1.2.3.4/32, or /128 for IPv6), so it finds only the rows stored "
            "that way. pg_dump and COPY write it without (1.2.3.4). "
            f"{_INET_TEXT_KEY_CDC_ONLY_COPY}: each such row then gets a second copy at once. "
            "Otherwise an update to such a row inserts a second copy and a delete leaves it in "
            "place. If the table holds such rows, load it again with the netmask, or rewrite "
            "those keys with it, before you start CDC. If CDC will copy every row, emptying the "
            "table before you start CDC is enough."
        )
    return CDC_INET_TEXT_KEY_HEADER, (
        f"{_bounded_names(listed)}: the source column is inet. Full Load and CDC both write a "
        "host address with its netmask (1.2.3.4/32), so CDC finds the rows Full Load wrote. "
        "If the table also holds rows written without it (1.2.3.4), by CDC on infrastructure "
        "an earlier version deployed or by another tool, reload it with Drop & reload before "
        "you start CDC: otherwise an update to such a row inserts a second copy and a delete "
        "leaves it in place."
    )


# The header of the warning that this CDC infrastructure's sink plugin cannot write a column
# whose type was edited in Schema Conversion (edited_type_warning): the Full Load card before a
# Full load + CDC load, the Start CDC section and its dialog.
CDC_EDITED_TYPE_HEADER = "This CDC infrastructure cannot write a column whose type was changed"


def _edited_type_entry(table: str, column: str, target_type: str, is_key: bool) -> str:
    """``"app"."users" (column "uid", uuid)``; ``key column`` for a delete's key."""
    schema, dot, obj = table.partition(".")
    quoted = f"{_double_quoted(schema)}.{_double_quoted(obj)}" if dot else _double_quoted(table)
    kind = "key column" if is_key else "column"
    return f"{quoted} ({kind} {_double_quoted(column)}, {target_type})"


def edited_type_warning(
    entries: "Iterable[tuple[str, str, str, object]]",
    *,
    sink_plugin: object = None,
    before_load: bool = False,
    cdc_only: bool = False,
) -> "Optional[tuple[str, str]]":
    """``(header, body)`` of the warning that the sink plugin ``sink_plugin`` dead-letters the
    changes of ``entries`` (:func:`edited_types_refused`), or ``None`` when it writes them or
    there are none. Pure.

    ``entries`` are ``(table, column, target type, kind)``, by kind: ``False`` a source text
    column whose Aurora DSQL type is not text, varchar or char (every insert and update refused,
    42804), ``True`` a primary-key column of another type held as text (every delete refused,
    42883), :data:`BINARY_AS_UUID` a MySQL binary column held as a uuid (42804),
    :data:`SINGLE_FLOAT_KEY` a FLOAT or real key held as text (as ``True``). Not a refusal:
    every other table streams, and one whose rows do not change never meets it. At most five
    columns of each kind are named (:func:`_bounded_names`).
    ``before_load``: nothing is loaded yet, so neither way out costs a stream position or a
    reload. ``cdc_only``: no Full Load step is there to reload the table."""
    listed = edited_types_refused(entries, sink_plugin)
    written = [_edited_type_entry(t, c, kind, False) for t, c, kind, how in listed if how is False]
    keyed = [_edited_type_entry(t, c, kind, True) for t, c, kind, how in listed if how is True]
    binary = [
        _edited_type_entry(t, c, kind, False) for t, c, kind, how in listed if how == BINARY_AS_UUID
    ]
    single = [
        _edited_type_entry(t, c, kind, True) for t, c, kind, how in listed if how == SINGLE_FLOAT_KEY
    ]
    if not listed:
        return None
    facts = []
    if written:
        facts.append(
            f"{_bounded_names(written)}: the source column holds text and its Aurora DSQL type "
            "is not text, varchar or char. A CDC sink plugin older than "
            f"{COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION} cannot write text into such a column, so "
            "every insert and update of the table would go to the dead-letter queue."
        )
    for keys, source, writer in (
        (keyed, "another one", COLUMN_TYPE_WRITE_MIN_PLUGIN_VERSION),
        (single, "FLOAT or real", FULL_LOAD_FORM_MIN_PLUGIN_VERSION),
    ):
        if keys:
            facts.append(
                f"{_bounded_names(keys)}: the key is stored as text and its source type is "
                f"{source}. A sink plugin older than {writer} "
                "cannot find a row by such a key, so every delete would go to the dead-letter "
                "queue and the row would stay on Aurora DSQL."
            )
    if binary:
        facts.append(
            f"{_bounded_names(binary)}: the source column holds bytes. A sink plugin older than "
            f"{FULL_LOAD_FORM_MIN_PLUGIN_VERSION} cannot write bytes into a uuid, so every change "
            "that carries one would go to the dead-letter queue."
        )
    if before_load:
        redeploy = (
            "Before you load, Delete CDC infrastructure and deploy it again with this version "
            "of the tool: no stream position is lost yet."
        )
        reload = ""
    else:
        redeploy = f"Before you start CDC: {_PLUGIN_REDEPLOY}"
        reload = (
            " and load the table again" if cdc_only
            else ", then reload the table on the Full Load step with Drop & reload"
        )
    return CDC_EDITED_TYPE_HEADER, (
        f"{' '.join(facts)} {deployed_sink_plugin_sentence(sink_plugin)} {redeploy} Or set the "
        f"column back to its converted type in Schema Conversion{reload}."
        + (" Aurora DSQL refuses bytea in a key, so a key stays uuid." if binary else "")
    )


def deployed_sink_plugin_sentence(sink_plugin: object) -> str:
    """"This CDC infrastructure was deployed with sink plugin v<N>." -- or, for ``None`` or a
    value this version cannot identify, "... with a sink plugin this version cannot identify."
    (:func:`network_type_plugin_refusal`; Fix target schema's hold of a network-type column).
    Pure."""
    version = _identified_plugin(sink_plugin)
    if version is not None:
        return f"This CDC infrastructure was deployed with sink plugin {version}."
    return (
        "This CDC infrastructure was deployed with a sink plugin this version cannot identify."
    )


def deployed_rekey_map(
    current_parameters: "Optional[Mapping[str, object]]",
) -> "Optional[dict[str, list[str]]]":
    """The DEPLOYED stack's re-keyed tables, ``{table: composite key}``, from BOTH parameters.

    MessageKeyColumns (keyed on the composite key) united with SinkKeyColumns (keyed on the
    source primary key, written by the composite key); SinkKeyColumns wins on overlap. Every
    re-keyed table is in one of them, so the runtime REPLICA IDENTITY re-check, the source
    schema re-check and the cut-over gates keep seeing it however it is routed. ``None`` when
    the stack has neither parameter (no stack, or one deployed before MessageKeyColumns);
    ``""`` is a real value: no re-key. Pure.
    """
    params = current_parameters or {}
    if "MessageKeyColumns" not in params and "SinkKeyColumns" not in params:
        return None
    return {
        **_parse_message_key_columns(str(params.get("MessageKeyColumns") or "")),
        **_parse_message_key_columns(str(params.get("SinkKeyColumns") or "")),
    }


# The cdc-stack watermark parameter keys, in template order. Exposed so the UI /
# E2E / deployer build them consistently; values are always strings (CFN params).
CDC_WATERMARK_PARAM_KEYS: tuple[str, ...] = (
    "WatermarkBinlogFile",
    "WatermarkBinlogPos",
    "WatermarkGtids",
    "WatermarkTsSec",
)

# The cdc-stack parameter recording the MySQL source's gtid_mode when Start CDC last created
# the source connector (G20): Debezium advances the GTID set in its offset only while
# gtid_mode is exactly ON, so the next Start's GTID check reads it. Deliberately NOT one of
# CDC_WATERMARK_PARAM_KEYS: a Start without a start point blanks every Watermark* key
# (build_watermark_params), and this record must survive that Start. Start CDC sends it only
# when its GTID check read the mode; every other update keeps it (UsePreviousValue).
CDC_START_GTID_MODE_PARAM = "StartGtidMode"


CDC_START_GTID_MODE_MAX_LEN = 32


def normalize_start_gtid_mode(value: "Optional[str]") -> "Optional[str]":
    """The StartGtidMode form of a source ``gtid_mode`` reading: ONE rule. Pure.

    Stripped, upper-cased and capped at ``CDC_START_GTID_MODE_MAX_LEN`` characters;
    ``None`` when there is nothing left (no reading, or a blank one). Used wherever the
    record is written or read -- Start CDC's stack parameter, the session state's copy of
    it, and the read back off a stack's parameters -- so the three cannot drift (the
    GTID start check compares the value against exactly ``ON``).
    """
    return str(value or "").strip().upper()[:CDC_START_GTID_MODE_MAX_LEN] or None

# The cdc-stack parameter that makes the source connector capture exactly the selected tables,
# letter case included: otherwise Debezium matches each table.include.list entry ignoring case,
# so capturing shop.users also captured an unselected shop.Users. Start CDC sends it "true" only
# to a stack whose parameters show no Start before (cdc_stack_params_started); every later update
# keeps it (UsePreviousValue), and a stack started before the parameter existed resolves to its
# "false" default -- the earlier connector configuration, byte-identical. Like StartGtidMode, not
# part of params.filled.
CDC_EXACT_TABLE_INCLUDE_PARAM = "ExactTableIncludeList"

# The cdc-stack parameter that makes the source connector require TLS (Connect's Require TLS).
# The builders send it only when on; Start CDC turns it back off on a stack that carries it.
CDC_SOURCE_REQUIRE_TLS_PARAM = "SourceRequireTls"


def source_tls_params(source_config: DebeziumSourceConfig) -> list[tuple[str, str]]:
    """``SourceRequireTls`` when the source connection requires TLS, else nothing. Pure."""
    return [(CDC_SOURCE_REQUIRE_TLS_PARAM, "true")] if source_config.require_tls else []


def build_watermark_params(
    watermark: Optional[Watermark],
) -> list[tuple[str, str]]:
    """Map a Full Load :class:`Watermark` to the cdc-stack Watermark* parameters.

    Returns ``(ParameterKey, ParameterValue)`` pairs for WatermarkBinlogFile/
    BinlogPos/Gtids/TsSec, driving the in-VPC offset seeder for a gapless handoff
    (Property 11). Every value is a string (CFN parameter type). When the watermark
    is absent or has no binlog file:position, ALL four come back empty — the
    template's ``SeedOffset`` condition then goes false and no seeder is deployed
    (the source connector starts from the current binlog, the legacy behavior).
    Pure: no AWS, no I/O.
    """
    if watermark is None or not watermark.binlog_file or watermark.binlog_position is None:
        return [(k, "") for k in CDC_WATERMARK_PARAM_KEYS]
    ts_sec = int(watermark.snapshot_timestamp.timestamp())
    return [
        ("WatermarkBinlogFile", watermark.binlog_file),
        ("WatermarkBinlogPos", str(int(watermark.binlog_position))),
        # Normalized (MySQL prints ",\n" between server UUIDs; the binlog client does not
        # trim): on a gtid_mode=ON source Debezium starts after exactly this set.
        ("WatermarkGtids", normalize_gtid_set(watermark.gtid_executed)),
        ("WatermarkTsSec", str(ts_sec)),
    ]


def cdc_seed_watermark(
    job_watermark: Optional[Watermark],
    override: Optional[CdcResumePoint],
    *,
    now: datetime,
    override_fingerprints: Optional[Mapping[str, str]] = None,
) -> tuple[Optional[Watermark], str]:
    """The ``(watermark, origin)`` a MySQL Start CDC offers the offset seeder. Pure.

    - No Manual start point (``override is None``) -> the Full Load job watermark,
      origin ``"full_load"`` (unchanged; it may itself be ``None``). It carries its own
      start-point fingerprints (``table_fingerprints``).
    - A Manual point with a binlog ``file:position`` -> that position, origin
      ``"manual"``. It beats the job watermark: it is what the start-point card and
      the connector-config preview already show. Both seeders key the offset on
      file+pos and add the point's GTID set (normalized; ``None`` when it has none):
      on a ``gtid_mode=ON`` source Debezium positions by that set, not by file:pos, so
      a point without one would make it read the whole retained binary log (Start CDC
      refuses that start). ``now`` stamps the offset's ``ts_sec``;
      ``override_fingerprints`` (recorded by Fetch current position for exactly this
      point) become its ``table_fingerprints``.
    - A Manual point without a ``file:position`` (a GTID set alone) -> ``None``,
      origin ``"manual_unseedable"``. Never falls back to the job watermark or to
      "now": the operator chose Manual, so neither is what they asked for.

    The Full Load route keeps the job watermark object itself when its GTID set needs no
    normalization, else a copy with the normalized set (fingerprints, added tables and
    the recorded ``gtid_mode`` kept), so the Lambda and the in-process seeders offer the
    identical set. The stored job watermark is never changed: Validation compares its
    set with the live ``@@GLOBAL.gtid_executed`` as a string.
    """
    if override is None:
        if job_watermark is not None and job_watermark.gtid_executed:
            normalized = normalize_gtid_set(job_watermark.gtid_executed)
            if normalized != job_watermark.gtid_executed:
                return (
                    job_watermark.model_copy(update={"gtid_executed": normalized or None}),
                    "full_load",
                )
        return job_watermark, "full_load"
    if override.can_seed_offset():
        return (
            Watermark(
                binlog_file=override.binlog_file,
                binlog_position=override.binlog_position,
                gtid_executed=normalize_gtid_set(override.gtid_executed) or None,
                snapshot_timestamp=now,
                table_fingerprints=dict(override_fingerprints or {}),
            ),
            "manual",
        )
    return None, "manual_unseedable"


def cdc_table_list_params(
    source_config: DebeziumSourceConfig,
    sink_config: SinkConnectorConfig,
    topic_prefix: str = CDC_DEFAULT_TOPIC_PREFIX,
) -> list[tuple[str, str]]:
    """The cdc-stack's table/topic parameters, in the order both builders send them. Pure.

    ``TableIncludeList`` (the captured tables, each as its exact entry,
    :func:`table_include_entry`: a name with a '.' inside its table name is escaped, and
    every other name Kafka allows stays byte-identical), ``TopicPrefix``, ``SinkTopics`` (one
    ``<topic_prefix>.<db>.<table>`` topic per sink table -- the one transformation the
    cdc-stack template leaves to the caller), ``DlqTopicName``, ``ColumnExcludeList`` and
    ``MessageKeyColumns``. :func:`build_cdc_stack_params` and :func:`build_cdc_infra_params`
    each splice this block in where they list it; the Data Migration step's pre-deploy
    refusals read TableIncludeList and SinkTopics back out of it, so they judge exactly
    what is sent.
    """
    return [
        ("TableIncludeList",
         ",".join(table_include_entry(t) for t in source_config.table_include_list)),
        ("TopicPrefix", topic_prefix),
        ("SinkTopics", ",".join(f"{topic_prefix}.{t}" for t in sink_config.topics)),
        ("DlqTopicName", sink_config.dlq_topic),
        ("ColumnExcludeList", ",".join(source_config.column_exclude_list)),
        # Composite-PK re-key: Debezium keys the change record on the target's
        # composite key so the sink's record-key ON CONFLICT/DELETE match it.
        # Empty (the common case) leaves the record keyed on the source PK. Empty on the
        # create path too (no connectors yet); Start CDC supplies the real value.
        ("MessageKeyColumns",
         format_message_key_columns(source_config.message_key_columns)),
    ]


def build_cdc_stack_params(
    source_config: DebeziumSourceConfig,
    sink_config: SinkConnectorConfig,
    *,
    target_endpoint: str,
    target_database: str = "postgres",
    target_username: str = "admin",
    stack_name: str = CDC_DEFAULT_STACK_NAME,
    topic_prefix: str = CDC_DEFAULT_TOPIC_PREFIX,
    deploy_sink: bool = True,
    sink_mcu_count: int = CDC_DEFAULT_SINK_MCU_COUNT,
) -> CdcStackParams:
    """Map tool-built source/sink configs + known values to a deployable param set.

    Fills every cdc-stack parameter the tool can know at config time and emits a
    labeled placeholder for each customer-environment parameter it cannot. Pure:
    no AWS, no I/O. The one transformation the cdc-stack template delegates to the
    caller -- building ``SinkTopics`` as ``<topic_prefix>.<db>.<table>`` for each
    captured table -- is done by :func:`cdc_table_list_params`, spliced in here.

    The CDC start position (GTID / binlog file:position) is deliberately NOT a
    parameter: the cdc-stack seeds it via the ``connect-offsets`` topic, not a
    connector config key, so the UI surfaces it as a separate "offset seeding"
    note rather than a CFN parameter.

    ``sink_mcu_count`` is the sink connector's MSK Connect compute. It belongs on
    THIS (Start CDC) path, not only the infra create, because the sink connector is
    created here -- the stack's ``DsqlSinkConnector`` is gated on
    ``DeploySink=true`` -- and ``AWS::KafkaConnect::Connector.Capacity`` updates
    with "No interruption", so an operator can also RESIZE a deployed sink by
    changing this and running Start CDC again. Must be one of 1 / 2 / 4 / 8 (the
    template's ``AllowedValues``); the caller validates (see
    ``config.set_tuning_value``).
    """
    filled: list[tuple[str, str]] = [
        # TableIncludeList / TopicPrefix / SinkTopics / DlqTopicName / ColumnExcludeList /
        # MessageKeyColumns (the composite-PK re-key).
        *cdc_table_list_params(source_config, sink_config, topic_prefix),
        # The re-keyed tables the SINK writes by their composite key from records keyed on
        # the source PK (G15). Always empty here, so these params route exactly as before;
        # Start CDC fills it from MessageKeyColumns for a stack whose sink plugin reads it
        # (choose_rekey_routing, against the deployed PluginVersion).
        ("SinkKeyColumns", ""),
        ("DsqlClusterEndpoint", target_endpoint),
        ("DsqlDatabaseName", target_database),
        ("DsqlConnectUser", target_username),
        # Snapshot mode (mysql_snapshot_mode): recovery when Start seeds a NEW start
        # offset (the history is rebuilt from the current tables there, after the
        # start-point check); schema_only to resume a stopped stack's committed offset
        # (its recorded history is replayed) or when nothing is seeded.
        ("SnapshotMode", source_config.snapshot_mode),
        # Sink connector compute. Set on this path (not just infra create) because
        # the sink connector itself is created by Start CDC, and Capacity is an
        # in-place ("No interruption") connector update -- so re-running Start CDC
        # with a new value resizes a deployed sink instead of forcing a redeploy.
        ("SinkMcuCount", str(sink_mcu_count)),
        # Whether to create the sink connector. The cdc-stack deploys the source
        # first (DeploySink=false) on a fresh stack so the data topic exists before
        # the sink subscribes; an update (the tool's deploy path) sets true since
        # the topic already exists.
        ("DeploySink", "true" if deploy_sink else "false"),
        *source_tls_params(source_config),
    ]
    placeholders = [
        (key, _placeholder(key, desc)) for key, desc in _CDC_PLACEHOLDER_PARAMS
    ]
    return CdcStackParams(
        filled=filled,
        placeholders=placeholders,
        stack_name=stack_name,
        topic_prefix=topic_prefix,
        sink_keyable={
            table: list(cols) for table, cols in source_config.sink_keyable.items()
        },
    )


def _topic_group_include(group: "CdcTopicGroup") -> str:
    """Render a topic.creation group's topics as a comma-separated regex list.

    Each topic name is regex-escaped so it matches literally (Debezium treats the
    include entries as regexes and full-matches topic names). Pure.
    """
    return ",".join(re.escape(topic) for topic in group.topics)


def cdc_scaling_params(
    topics: Sequence[str],
    topic_prefix: str,
    *,
    row_counts_by_table: Optional[Mapping[str, int]] = None,
    one_partition: "Iterable[str]" = (),
    env: Optional[Mapping[str, str]] = None,
) -> list[tuple[str, str]]:
    """Build the (partition/parallelism) CFN parameters for a CDC deploy.

    Returns the ``TopicDefaultPartitions`` / ``SinkTasksMax`` /
    ``TopicCreationGroups`` / ``TopicGroupInclude2`` / ``TopicGroupInclude4``
    pairs. When ``row_counts_by_table`` yields a size-proportional
    :func:`compute_cdc_partition_plan` (a skewed, many-table capture), the hot
    tables go into elevated ``topic.creation`` groups and the default drops to 1;
    otherwise it falls back to the uniform :func:`compute_cdc_scaling_defaults`
    (empty groups). ``topics`` are table names (``db.table``); the group include
    regexes use the real topic names (``<topic_prefix>.<db>.<table>``). The topic of a table of
    ``one_partition`` (core.key_rounding) gets 1 partition in either plan. Pure.
    """
    single = {f"{topic_prefix}.{table}" for table in set(topics).intersection(one_partition)}
    plan = None
    if row_counts_by_table:
        counts_by_topic = {
            f"{topic_prefix}.{table}": count
            for table, count in row_counts_by_table.items()
            if table in set(topics)
        }
        plan = compute_cdc_partition_plan(counts_by_topic, one_partition=single, env=env)

    if plan is not None:
        by_tier = {group.partitions: group for group in plan.groups}
        return [
            ("TopicDefaultPartitions", str(plan.default_partitions)),
            ("SinkTasksMax", str(plan.sink_tasks_max)),
            ("TopicCreationGroups", ",".join(group.name for group in plan.groups)),
            ("TopicGroupInclude2",
             _topic_group_include(by_tier[2]) if 2 in by_tier else ""),
            ("TopicGroupInclude4",
             _topic_group_include(by_tier[4]) if 4 in by_tier else ""),
            # Explicit per-topic partition map for the seeder Lambda, which
            # PRE-CREATES the topics (Debezium topic.creation only applies to topics
            # it creates -- and the seeder now creates them first). Format
            # "topic:count,...". Without this the seeder would create every topic
            # with the flat TopicDefaultPartitions (=1 here), silently defeating the
            # size-proportional plan (topic partition counts are immutable).
            ("SinkTopicPartitions",
             ",".join(f"{t}:{p}" for t, p in sorted(plan.partitions_by_topic.items()))),
        ]

    scaling = compute_cdc_scaling_defaults(len(topics), env=env)
    return [
        ("TopicDefaultPartitions", str(scaling.partitions_per_topic)),
        ("SinkTasksMax", str(scaling.sink_tasks_max)),
        ("TopicCreationGroups", ""),
        ("TopicGroupInclude2", ""),
        ("TopicGroupInclude4", ""),
        # Uniform plan: every topic gets TopicDefaultPartitions (the seeder falls back to the
        # flat count), so the per-topic map names only the topics that must have fewer.
        ("SinkTopicPartitions",
         ",".join(f"{topic}:1" for topic in sorted(single))
         if scaling.partitions_per_topic > 1 else ""),
    ]


class CdcInfraParams(BaseModel):
    """A complete cdc-stack parameter set for the first ``create_stack`` deploy.

    Unlike :class:`CdcStackParams` (which leaves customer-environment values as
    ``<FILL_ME:>`` placeholders for a manual CLI deploy), every value here is
    ``filled`` -- a create has no previous stack state, so each parameter is
    passed explicitly. The two connector-control parameters are always pinned to
    "no connectors yet": ``MskBootstrapServers=""`` and ``DeploySink="false"``,
    so the create brings up MSK / VPC wiring / plugins / IAM but no connectors.
    Start CDC later sets those two to actually create the connectors.
    """

    model_config = ConfigDict(extra="forbid")

    filled: list[tuple[str, str]]
    stack_name: str
    topic_prefix: str


@dataclass(frozen=True)
class MskSeedAdmission:
    """Can THIS deployment do the in-process (SeedMode=External) MSK seed?

    ``cidr`` is what to pass as the cdc-stack ``HostSubnetCidr`` ("" when unknown or
    not applicable). ``blocker`` is one actionable paragraph naming the fix, "" when
    clear. ``warning`` is a non-blocking caution, ``note`` the calm info line, and
    ``header`` the notice header for a warning ("" = the generic one).
    """

    cidr: str = ""
    blocker: str = ""
    warning: str = ""
    note: str = ""
    header: str = ""


_SG_REMEDY = (
    "add a TCP 9098 inbound rule for this app's range to the cdc-stack's "
    "ConnectorSecurityGroup (CloudFormation -> the cdc-stack -> Resources) before you "
    "run Start CDC"
)


def msk_seed_capability_blocker(*, cdc_seed_mode: str, cdc_msk_access: bool) -> str:
    """Why this DEPLOYMENT cannot do the in-process MSK seed at all, or "".

    The seed needs outbound TCP 9098 to MSK Serverless and data-plane
    ``kafka-cluster`` IAM. Both are properties of the deployment TEMPLATE that the app
    cannot observe at runtime (it holds no ``iam:Simulate*``, and
    ``ec2:DescribeSecurityGroups`` belongs to the CdcDeployRole), so each equipped
    template DECLARES the capability: the in-VPC EC2 stack through
    ``DSQL_MIGRATOR_CDC_SEED_MODE=external`` (that template has carried both the 9098
    egress rule and the kafka-cluster policy since it existed), the Fargate stack
    through ``DSQL_MIGRATOR_CDC_MSK_ACCESS=true``. Neither set means a laptop, a
    run-from-source host, or an app stack older than the release that added them --
    exactly the population that would otherwise pay for an MSK Serverless cluster and
    only then discover it cannot be seeded.
    """
    if cdc_seed_mode == "external" or cdc_msk_access:
        return ""
    return (
        "A PostgreSQL cdc-stack is always created SeedMode=External: this app — not a "
        "Lambda in your VPC — creates the Kafka topics and the CDC start offset itself, "
        "over the MSK Serverless IAM endpoint on port 9098. That endpoint is private to "
        "the cdc-stack VPC, and this deployment is not equipped to reach it: it has no "
        "outbound rule on 9098 and no data-plane kafka-cluster permissions. Update the "
        "app stack with the full deploy/cloudformation.yaml template — it adds the "
        "MskEgress rule and the task role's cdc-external-seed policy — or use the in-VPC "
        "EC2 deployment (deploy/cloudformation-ec2.yaml). Running from source on a host "
        "inside the cdc-stack VPC instead? Set DSQL_MIGRATOR_CDC_SEED_MODE=external and "
        "DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR to that host's subnet CIDR — that also "
        "switches MySQL CDC on this host to the in-process seed."
    )


def msk_seed_admission(
    *,
    seed_mode: str,
    cdc_seed_mode: str,
    cdc_msk_access: bool,
    configured_host_cidr: str,
    vpc_id: str,
    lookup: Optional["HostLookup"] = None,
) -> MskSeedAdmission:
    """Decide the External-seed admission from facts only -- no probes, no AWS calls.

    ``seed_mode`` is the RESOLVED mode for this migration (``cdc_start_seed_mode``),
    not the host default: keying on it rather than on the source engine is what keeps
    the in-VPC EC2 host's MySQL migrations working, because that host runs the
    in-process seed for MySQL too.

    ``lookup`` is the result of :func:`ec2_metadata.discover_host_network` (None when
    the caller did not even try). Its ``reason`` is what lets each distinct cause name
    its own remedy -- collapsing all four into one message is what produced advice
    ("deploy into the VPC this app runs in") that was circular for an app already in it.
    ``vpc_id`` is the VPC the operator is deploying the CDC infrastructure into.

    Branch order is deliberate. An explicit ``configured_host_cidr`` wins FIRST and
    engine-blind, so the EC2 host path is byte-identical and no discovery runs. The ONLY
    blocker left is the capability blocker -- a template-declared certainty no
    security-group rule can fix. An unresolved network WARNS, because the cdc-stack's
    9098 ingress is a CIDR rule with an empty default: proceeding leaves the operator one
    hand-added rule from a working stack, whereas blocking left no path at all.
    """
    host = lookup.host if lookup else None
    if seed_mode != "external":
        return MskSeedAdmission()
    if configured_host_cidr:
        return MskSeedAdmission(
            cidr=configured_host_cidr,
            note=(
                f"The cdc-stack will admit {configured_host_cidr} on MSK port 9098, "
                "from DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR."
            ),
        )
    if blocker := msk_seed_capability_blocker(
        cdc_seed_mode=cdc_seed_mode, cdc_msk_access=cdc_msk_access
    ):
        return MskSeedAdmission(blocker=blocker)
    if host is None:
        if cdc_seed_mode == "external":
            # An in-VPC host said so itself; it may already be admitted out of band.
            return MskSeedAdmission(
                warning=(
                    "This host runs the CDC Kafka prep in-process "
                    "(DSQL_MIGRATOR_CDC_SEED_MODE=external), but the tool could not "
                    "resolve the network MSK should admit on port 9098, so the "
                    "cdc-stack is created with no ingress rule for it. Set "
                    "DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR to this host's subnet CIDR and "
                    "deploy again, or add the 9098 ingress to the connector security "
                    "group yourself before Start CDC."
                )
            )
        # WARNS, does not block. v0.1.503 blocked here and that was the wrong call: it
        # made the release's headline capability 0% functional with NO workaround (the
        # deploy was blocked with the env var unset, the Start was refused with it set),
        # and it contradicted the sibling gate's own written policy -- refuse only on a
        # certainty. There is no certainty here, and the cost of proceeding is bounded
        # and RECOVERABLE: ConnectorHostDiagnosticsIngress is a CidrIp rule gated on a
        # non-empty HostSubnetCidr, so an empty value simply omits it, leaving the
        # operator one hand-added security-group rule from a working stack (and the
        # Start-time backstop fails open on an empty admitted value). So the old
        # justification -- "a cluster Start CDC could never use" -- was simply false.
        reason = (lookup.reason if lookup else "") or "no-address"
        ip = (lookup.ip if lookup else "") or ""
        detail = (lookup.detail if lookup else "") or ""
        where = (
            f" (checked in {detail}, the target's region)"
            if detail and reason == "not-found"
            else ""
        )
        lead = (
            "A PostgreSQL cdc-stack is seeded by this app over the MSK Serverless IAM "
            "endpoint on port 9098, so the new cluster has to admit the network this "
            "app runs in. "
        )
        tail = (
            " Without it the cdc-stack is created with NO ingress rule for this app and "
            "Start CDC would time out reaching MSK, so you can still deploy — just "
            + _SG_REMEDY
            + ". The cluster estimated above is billed either way."
        )
        header, middle = {
            "no-address": (
                "The tool could not read this app's own IP address",
                "The tool could not determine its own address.",
            ),
            "lookup-failed": (
                "Could not look up this app's network",
                f"The lookup failed: {detail}. Grant ec2:DescribeNetworkInterfaces and "
                "ec2:DescribeVpcs to this app's task role and reopen this dialog.",
            ),
            "not-found": (
                f"This app's network was not found in {vpc_id}",
                f"This app's address is {ip}, but no single network interface with that "
                f"address exists in {vpc_id}{where}. If {vpc_id} is not the VPC this "
                "app runs in, enter the app's own VPC above.",
            ),
            "outside-vpc-cidr": (
                "This app's address is outside the VPC's CIDR blocks",
                f"This app's interface is in {vpc_id} but its address {ip} is not "
                "inside any CIDR block associated with that VPC, so there is no range "
                "to register. That should not normally happen — please report it with "
                "the version in the footer.",
            ),
        }[reason]
        return MskSeedAdmission(warning=lead + middle + tail, header=header)
    # ONE line, and only what the operator can act on. This note sits in the Deploy dialog
    # beside the cost estimate and the network plan -- the two panels that genuinely inform
    # the decision -- and it used to spend two further sentences on DESIGN RATIONALE: why
    # the whole VPC range rather than the task's subnet (task replacement) and that the
    # grant is still narrowed by kafka-cluster IAM. Neither changes what the operator
    # decides, and padding a billable confirmation with justification makes the panels that
    # do matter harder to find. The range and the VPC id stay: they are the one thing the
    # operator can check against the VPC they entered above.
    return MskSeedAdmission(
        cidr=host.cidr,
        note=(
            f"The cdc-stack will admit this app's VPC range {host.cidr} "
            f"({host.vpc_id}) on MSK port 9098, so the CDC seed can reach the cluster."
        ),
    )


def build_cdc_infra_params(
    source_config: DebeziumSourceConfig,
    sink_config: SinkConnectorConfig,
    *,
    # VPC / networking (bring-your-own subnets OR tool-owned NAT)
    vpc_id: str,
    connector_subnet_ids: str = "",
    # When connector_subnet_ids is empty, the stack creates its own subnets + NAT;
    # these carry the tool-computed inputs (else left empty / unused).
    nat_public_subnet_id: str = "",
    private_subnet_cidr_a: str = "",
    private_subnet_cidr_b: str = "",
    private_subnet_az_a: str = "",
    private_subnet_az_b: str = "",
    source_db_security_group_id: str = "",
    # Plugin artifacts (S3)
    plugin_bucket_arn: str,
    debezium_plugin_s3_key: str,
    dsql_sink_plugin_s3_key: str,
    lambda_seeder_s3_key: str = "",
    # Source MySQL
    source_db_hostname: str,
    source_secret_arn: str,
    source_secret_name: str,
    source_db_port: int = 3306,
    source_db_server_id: int = 54321,
    # Target Aurora DSQL
    dsql_cluster_arn: str,
    target_endpoint: str,
    target_database: str = "postgres",
    target_username: str = "admin",
    # CDC / topic config
    stack_name: str = CDC_DEFAULT_STACK_NAME,
    topic_prefix: str = CDC_DEFAULT_TOPIC_PREFIX,
    plugin_version: str = "v1",
    # Per-table estimated row counts ({table_name: rows}, scan-free estimates).
    # When a skewed, many-table capture is detected, drives size-proportional
    # topic partitions so hot tables are not serialized on one sink task; absent /
    # even load falls back to the uniform partition default. Set at create because
    # partition counts are fixed for the life of the topic.
    row_counts_by_table: Optional[Mapping[str, int]] = None,
    # Tables whose topic gets one partition whatever their size (core.key_rounding).
    one_partition: "Iterable[str]" = (),
    # Sink connector MSK Connect compute (operator-tunable; 1/2/4/8). Carried on the
    # create path too so a fresh stack records the operator's value from the start,
    # rather than only picking it up at the first Start CDC.
    sink_mcu_count: int = CDC_DEFAULT_SINK_MCU_COUNT,
    # CDC seed mode + the host's subnet CIDR, both set at CREATE so a Lambda-free
    # "EC2 + MSK only" host produces a SeedMode=External stack that admits the host
    # on 9098 from the start. seed_mode is the lowercase config value ("lambda" /
    # "external"); it is mapped to the template's capitalized token below.
    # host_subnet_cidr is empty for the default (Lambda) path -> no 9098 ingress.
    seed_mode: str = "lambda",
    host_subnet_cidr: str = "",
) -> CdcInfraParams:
    """Build the full cdc-stack parameter set for a first-time ``create_stack``.

    Sends the same table/topic block as :func:`build_cdc_stack_params`
    (:func:`cdc_table_list_params`: ``TableIncludeList`` from the source config,
    ``SinkTopics`` as ``<topic_prefix>.<db>.<table>``, ``ColumnExcludeList``,
    ``DlqTopicName``, ...) and
    fills every customer-environment parameter from the BYO-VPC inputs. Pure: no
    AWS, no I/O.

    ``connector_subnet_ids`` MUST be a comma-separated string (the template's
    ``List<AWS::EC2::Subnet::Id>`` type is passed as a comma-joined value, never a
    Python list). ``MskBootstrapServers`` and ``DeploySink`` are pinned to
    ``""`` / ``"false"`` so no connectors are created on the first deploy.

    The connector-scaling knobs (``TopicDefaultPartitions`` / ``SinkTasksMax`` /
    ``ConnectorMcuCount``) are INFERRED from the captured-table count via
    :func:`compute_cdc_scaling_defaults` (env-overridable). Partition count is set
    here, at create, because it is irreversible for the life of the topic.
    """
    scaling = compute_cdc_scaling_defaults(len(sink_config.topics))
    scaling_params = cdc_scaling_params(
        sink_config.topics, topic_prefix, row_counts_by_table=row_counts_by_table,
        one_partition=one_partition,
    )
    filled: list[tuple[str, str]] = [
        # VPC / networking
        ("VpcId", vpc_id),
        ("ConnectorSubnetIds", connector_subnet_ids),
        # Tool-owned NAT inputs (empty when connector_subnet_ids is provided).
        ("NatPublicSubnetId", nat_public_subnet_id),
        ("PrivateSubnetCidrA", private_subnet_cidr_a),
        ("PrivateSubnetCidrB", private_subnet_cidr_b),
        ("PrivateSubnetAzA", private_subnet_az_a),
        ("PrivateSubnetAzB", private_subnet_az_b),
        ("SourceDbSecurityGroupId", source_db_security_group_id),
        # Plugin artifacts
        ("PluginBucketArn", plugin_bucket_arn),
        ("DebeziumPluginS3Key", debezium_plugin_s3_key),
        ("DsqlSinkPluginS3Key", dsql_sink_plugin_s3_key),
        # Offset-seeder Lambda zip key. Set at create so it PERSISTS (the seeder
        # itself is only created at Start CDC, when the bootstrap string + a Full
        # Load watermark make the SeedOffset condition true).
        ("LambdaSeederS3Key", lambda_seeder_s3_key),
        # Source MySQL
        ("SourceDbHostname", source_db_hostname),
        ("SourceDbPort", str(source_db_port)),
        ("SourceDbServerId", str(source_db_server_id)),
        ("SourceSecretArn", source_secret_arn),
        ("SourceSecretName", source_secret_name),
        *source_tls_params(source_config),
        # Target DSQL
        ("DsqlClusterArn", dsql_cluster_arn),
        ("DsqlClusterEndpoint", target_endpoint),
        ("DsqlDatabaseName", target_database),
        ("DsqlConnectUser", target_username),
        # CDC / topic config (the same block build_cdc_stack_params sends)
        *cdc_table_list_params(source_config, sink_config, topic_prefix),
        # Snapshot mode: no connector exists yet on the create path; Start CDC sends
        # the real value via build_cdc_stack_params (mysql_snapshot_mode).
        ("SnapshotMode", source_config.snapshot_mode),
        # Plugin resource-name version suffix (gotcha #5: lets a new artifact get a
        # uniquely-named CustomPlugin instead of colliding on a fixed name).
        ("PluginVersion", plugin_version),
        # Connector scaling inferred from the captured tables (env-overridable).
        # TopicDefaultPartitions / the topic.creation groups are set HERE because a
        # topic's partition count is fixed for its life -- it can only be raised (and
        # only by recreating the cluster in practice), never lowered, so it must be
        # right at create time. cdc_scaling_params emits TopicDefaultPartitions,
        # SinkTasksMax, and the size-proportional topic.creation group params
        # (TopicCreationGroups / TopicGroupInclude2 / TopicGroupInclude4).
        *scaling_params,
        ("ConnectorMcuCount", str(scaling.mcu_count)),
        # Sink compute: operator-tunable, unlike the source's inferred value above.
        ("SinkMcuCount", str(sink_mcu_count)),
        # No connectors on the first deploy -- Start CDC sets these two later.
        ("MskBootstrapServers", ""),
        ("DeploySink", "false"),
        # SeedMode set at CREATE (not just Start) so the in-VPC seeder Lambda + role
        # are NEVER created in External mode (they are gated on SeedByLambda at
        # create time); flipping only at Start would create-then-delete them,
        # incurring the slow ENI reclamation. Map the lowercase config value to the
        # template's case-sensitive AllowedValues ["Lambda","External"].
        ("SeedMode", "External" if seed_mode == "external" else "Lambda"),
        # Host subnet CIDR -> the 9098 ingress (ConnectorHostDiagnosticsIngress) that
        # the External in-process seed needs. Created here so the rule exists before
        # the first Start's pre-update seed; rides UsePreviousValue to the Start pass.
        # Empty (default/Lambda) -> no rule, unchanged.
        ("HostSubnetCidr", host_subnet_cidr),
    ]
    return CdcInfraParams(
        filled=filled, stack_name=stack_name, topic_prefix=topic_prefix
    )


def cdc_stack_params_to_json(params: CdcStackParams) -> str:
    """Serialize a :class:`CdcStackParams` to the cdc-stack params JSON format.

    Produces the ``[{"ParameterKey": ..., "ParameterValue": ...}, ...]`` shape the
    ``aws cloudformation deploy --parameter-overrides file://...`` flag accepts
    (matching deploy/cdc-stack/b2-params-*.json). Filled values first, then
    placeholders, so the customer sees what is ready vs. what they must complete.
    """
    import json

    combined = [
        {"ParameterKey": key, "ParameterValue": value}
        for key, value in (*params.filled, *params.placeholders)
    ]
    return json.dumps(combined, indent=2)


__all__ = [
    "CdcResumePoint",
    "ConnectorState",
    "ConnectorStatus",
    "DebeziumSourceConfig",
    "SinkConnectorConfig",
    "CdcConnectorError",
    "SchemaDriftKind",
    "classify_schema_drift",
    "not_null_evidence",
    "StatusSource",
    "ErrorSource",
    "CdcPipelineOrchestrator",
    "build_cdc_status_view",
    "CDC_DEFAULT_STACK_NAME",
    "CDC_DEFAULT_TOPIC_PREFIX",
    "CDC_DEFAULT_DLQ_TOPIC",
    "CDC_SOURCE_SUFFIX",
    "CDC_SINK_SUFFIX",
    "CDC_STACK_NAME_PREFIX",
    "CDC_STACK_NAME_LEGACY_PREFIX",
    "CDC_STACK_NAME_MAX_LEN",
    "cdc_stack_name_is_valid",
    "CdcCostEstimate",
    "estimate_cdc_hourly_cost",
    "cdc_expected_connector_names",
    "MysqlStartFacts",
    "mysql_snapshot_mode",
    "start_point_check_due",
    "CDC_PLACEHOLDER_PREFIX",
    "CdcStackParams",
    "cdc_table_list_params",
    "build_cdc_stack_params",
    "CdcInfraParams",
    "build_cdc_infra_params",
    "cdc_stack_params_to_json",
    "CdcScalingDefaults",
    "compute_cdc_scaling_defaults",
    "CdcTopicGroup",
    "CdcPartitionPlan",
    "compute_cdc_partition_plan",
    "cdc_scaling_params",
    "CDC_PARTITION_TIERS",
    "CDC_MAX_SINK_PARALLELISM",
    "CDC_DEFAULT_MCU_COUNT",
    "CDC_DEFAULT_SINK_MCU_COUNT",
    "CDC_ENV_SINK_TASKS_MAX",
    "CDC_ENV_MCU_COUNT",
    "CDC_ENV_TOPIC_PARTITIONS",
]
