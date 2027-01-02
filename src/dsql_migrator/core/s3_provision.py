# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Provision the S3 bucket + connector plugin artifacts for a CDC deploy.

The cdc-stack's MSK Connect plugins (a Debezium source zip and our custom DSQL sink
jar) are loaded from S3. Rather than make the operator create a bucket and upload the
artifacts by hand, the tool manages a per-account/region bucket and uploads the
bundled artifacts itself, then feeds the bucket ARN + object keys into the deploy.
This is what lets the deploy form ask for only a VpcId.

Which artifacts are uploaded depends on the SOURCE ENGINE, because the cdc-stack can
only reference one set: the MySQL and PostgreSQL source plugins are mutually exclusive
(``IsMySqlSource`` / ``IsPostgresSource``). The sink is shared.

The bucket is the tool's MANAGED bucket for the account and Region (:func:`managed_bucket_name`):
``mysql-dsql-migrator-plugins-<account>-<region>-an``, in this account's S3 account regional
namespace, which only this account can create a bucket in; or the EARLIER name
``mysql-dsql-migrator-plugins-<account>-<region>`` (the global namespace) while a bucket by that
name exists and is this account's, so an existing deployment keeps its bucket, and in the
Regions with no such namespace. Every tool build that deploys in an account and Region shares
it. The account ID in the earlier name does NOT make the bucket this account's: anyone who knows
the ID can create a bucket with that name first, in their own account. So every request to the
bucket asserts this account as its owner (``ExpectedBucketOwner``, through
:class:`~dsql_migrator.core.s3_ownership.OwnedBucket`), and a bucket another account owns is
never adopted. Each artifact is uploaded to a
CONTENT-ADDRESSED key, ``cdc-plugins/<first 16 hex digits of its SHA-256>/<name>``: the
key a deploy hands to its cdc-stack names the bytes that deploy hashed, and no other build
writes different bytes there. Uploads are idempotent (skipped only when the object's size
and content match the local file: a stored SHA-256, or a single-part ETag's MD5), so
re-deploys are cheap.

Read/writes share the single profile-aware boto3 session (mirroring
:mod:`dsql_migrator.core.dsql_metadata`). Clients are injectable for tests. The
artifact UPLOAD is large (about 65 MiB bundled; about 45 MiB of it for a MySQL deploy,
35 MiB for a PostgreSQL one) and MUST run in the background deploy job, never on
the UI thread.
"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

from dsql_migrator.core.activity_log import ActivityCategory, ActivityStatus, log_activity
from dsql_migrator.core.aws_session import BotoSessionLike, build_session
from dsql_migrator.core.models import SourceType
from dsql_migrator.core.s3_ownership import (
    DELETE_OR_SUPPORT,
    BucketCreateDenied,
    BucketOwnershipError,
    OwnedBucket,
    Remedy,
    caller_account_id,
    error_code,
    http_status,
    is_access_denied,
    is_missing,
    refusal_text,
)
# extract_secret_name reads a Secrets Manager ARN, so it lives with the rest of the secret
# handling (core/secrets.py, cdccore-11). Re-exported here so this module's callers --
# the UI and the tests -- keep importing it from here.
from dsql_migrator.core.secrets import extract_secret_name  # noqa: F401

# The artifacts' BASE keys. An upload goes to the content-addressed key derived from one
# (_content_key: cdc-plugins/<sha256[:16]>/<name>), which is what PluginUploadResult and the
# cdc-stack parameters carry. These fixed keys were the upload keys themselves until G25:
# shared by every build, so a deploy by another build could replace the bytes between this
# deploy's upload and its CustomPlugin's creation (the AZ retry re-creates it minutes later).
# A stack deployed before G25 still names them and keeps them (Start and Stop send the
# plugin keys as UsePreviousValue); this code no longer writes them, though an older build
# sharing the bucket still may. The MSK Connect plugin RESOURCE names carry the cdc-stack
# PluginVersion for immutability.
DEBEZIUM_PLUGIN_KEY = "cdc-plugins/debezium-mysql-plugin.zip"
# The Debezium PostgreSQL source-connector plugin (pgoutput). Same packaging as the
# MySQL one: the stock Debezium 2.7.4.Final PostgreSQL plugin with the
# msk-config-providers jar injected (the Secrets Manager config provider used for
# database.user/password is not on the MSK Connect runtime classpath). Uploaded only
# when the source is PostgreSQL -- the MySQL and PostgreSQL source plugins are mutually
# exclusive in the cdc-stack (IsMySqlSource / IsPostgresSource), so each deploy uploads
# exactly one of them.
DEBEZIUM_PG_PLUGIN_KEY = "cdc-plugins/debezium-postgres-plugin.zip"
# The sink plugin is a ZIP bundle (sink jar + Glue Schema Registry Avro converter
# jar) -- not a bare jar -- because both connectors' worker configs declare the
# AWSKafkaAvroConverter, which must be on each plugin's classpath.
DSQL_SINK_PLUGIN_KEY = "cdc-plugins/dsql-sink-connector.zip"

# Local artifact paths relative to the repo root (this file is at
# src/dsql_migrator/core/s3_provision.py, so parents[3] is the repo root).
_DEBEZIUM_PLUGIN_RELPATH = "connectors/plugins/debezium-mysql-plugin.zip"
_DEBEZIUM_PG_PLUGIN_RELPATH = "connectors/plugins/debezium-postgres-plugin.zip"
_DSQL_SINK_PLUGIN_RELPATH = "connectors/plugins/dsql-sink-plugin.zip"

# The PluginVersion token stamped on the cdc-stack plugin resource names. Bumped
# only when the on-disk artifacts change in an incompatible way (MSK Connect
# CustomPlugins are immutable, so a new token forces fresh plugin resources).
# v40 REVERTS v39: the per-value size guard is a flat 1 MiB again, for every type.
#    v39 split it per type (byte[] 1 MiB, String 8 MiB) on the strength of a live probe
#    in which a `text` value appeared to store intact at 9.5 MiB. That probe was WRONG:
#    its payload was "x" * n, which PostgreSQL TOAST compresses to almost nothing, so the
#    STORED size never approached the limit while length() still reported 9.5 MiB. The
#    Aurora DSQL quotas page is explicit and applies to EVERY type: "Maximum size of a
#    column that's not part of an index -- 1 MiB -- 54000 -- ERROR: maximum column size
#    exceeded" (a row is capped at 2 MiB, a write transaction at 10 MiB, and a protocol
#    message at 10 MiB -- 08P01 FATAL: invalid message length, which is what severed the
#    connection in that probe, not the transaction limit).
#    https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html
#    Consequence of v39 while it shipped (images 0.1.464/0.1.465): a 1-8 MiB text value
#    was handed to DSQL instead of being dead-lettered pre-write, so DSQL rejected it
#    (54000) and the sink dead-lettered it anyway -- same outcome, reached the slow way,
#    with a wasted write attempt per oversized row. No data loss either way. v40 restores
#    the pre-write guard. LESSON: do not let a measurement overrule a documented quota;
#    measure the STORED size (pg_column_size) with an INCOMPRESSIBLE payload, or do not
#    measure at all. Sink-jar change only; a running cdc-stack keeps its current plugin
#    until Delete + Deploy infra.
# v38 rebuilds the DSQL sink jar so chunking respects DSQL's per-write-transaction BYTE
#    limit, not just the 3,000-row limit. put() previously partitioned by row count alone
#    (Batches.partition(batch, batchSize)), so a wide / JSON-heavy 3,000-row chunk could
#    exceed DSQL's 10 MiB "data modified in one transaction" cap and collapse to the slow
#    one-row-per-transaction fallback (or error). v38 adds a per-transaction byte budget
#    (MAX_BATCH_BYTES = 8 MiB, headroom under 10 MiB), mirroring the Full Load loader's
#    MAX_BATCH_BYTES: a chunk flushes when it reaches batchSize rows OR when adding the next
#    event would push its estimated modified bytes past the budget (>= 1 event/chunk always;
#    a lone event is bounded by DSQL's 2 MiB row limit + the 1 MiB per-value guard). The
#    estimate sums the after-image field sizes cheaply (UTF-8 length for strings, array
#    length for bytea, a small fixed estimate for scalars). Sink-jar change only; a running
#    cdc-stack keeps its current plugin until a redeploy.
# v37 rebuilds the DSQL sink jar so a PostgreSQL-source bit/varbit column lands as its
#    bit-STRING text ("11011011"), matching the Full Load path (psycopg returns the bit
#    string). Before, the sink applied the MySQL-BIT rule (io.debezium.data.Bits
#    little-endian bytes -> integer) to PG bit/varbit too, so CDC wrote "219" while Full
#    Load wrote "11011011" -- a silent Full-Load-vs-CDC divergence (found by the live DLQ
#    test). DebeziumEvents now renders PG Bits via DebeziumTypeConverter.pgBitString (padded
#    to the Debezium schema's declared length), gated on source.connector==postgresql so a
#    MySQL BIT stays an integer (byte-identical). A fixed bit(n) reconstructs exactly; an
#    unbounded bit varying may carry extra leading zeros (documented best-effort residual).
#    Sink-jar change only. A running cdc-stack keeps its current plugin until a redeploy.
# v36 rebuilds the DSQL sink jar with PostgreSQL-source typed binds + TOAST handling
#    (PG CDC Phase D). DebeziumTypeConverter now decodes the four PostgreSQL logical types
#    the source connector emits (io.debezium.data.Uuid -> java.util.UUID; ZonedTime ->
#    java.time.OffsetTime for timetz; Interval ISO-8601 -> PGobject(interval);
#    VariableScaleDecimal Struct -> BigDecimal), each mirroring the Full Load PG value path
#    so a row lands identically whether migrated by Full Load or CDC. DebeziumEvents now
#    OMITS an unchanged TOASTed column (Debezium's __debezium_unavailable_value sentinel)
#    from the upsert -> ON CONFLICT DO UPDATE keeps the existing DSQL value instead of
#    overwriting it with the sentinel. Sink-jar change only; MySQL behavior is byte-identical
#    (the new logical-type names and the sentinel are emitted ONLY by a PostgreSQL source).
#    A running cdc-stack keeps its current plugin until a Delete + Deploy infra redeploy.
# v35 rebuilds the DSQL sink jar with PostgreSQL JDBC (pgjdbc) 42.7.11 -> 42.7.12 to
#    clear a newly-published Dependabot advisory: the pgjdbc silent channel-binding
#    auth-downgrade (CVE-2026-54291, affecting 42.7.4-42.7.11). Sink jar only; the
#    Debezium plugin and seeder zip are unchanged. Low real risk (needs a MITM position +
#    channelBinding reliance; the sink uses TLS to the trusted Aurora DSQL target).
# v34 rebuilds the DSQL sink jar with PostgreSQL JDBC (pgjdbc) 42.7.3 -> 42.7.11 to
#    clear the Dependabot SCRAM-auth CPU-exhaustion DoS advisory (CVE-2026-42198). Sink
#    jar only; the Debezium plugin and the seeder zip are unchanged. Low real risk here --
#    the DoS needs a MALICIOUS PostgreSQL server and the sink connects only to the trusted
#    Aurora DSQL target -- bumped for a clean advisory surface. A running cdc-stack keeps
#    its current plugin until a Delete + Deploy infra redeploy picks up the new token.
# v33 rebuilds the DSQL sink jar so a MySQL BIT(64) value keeps its UNSIGNED range.
#    DebeziumTypeConverter.bitsToLong accumulated the little-endian Debezium Bits bytes
#    into a signed long, so BIT(64) >= 2^63 WRAPPED (2^64-1 -> -1) and landed as -1 in the
#    numeric(20,0) column while Full Load stored the unsigned value -- diverging the paths
#    and failing Validation. It now accumulates into a BigInteger and returns a Long for
#    BIT(<=63) (target bigint/integer/smallint) or a BigDecimal for a BIT(64) value above
#    Long.MAX_VALUE (target numeric(20,0)). Sink-jar change only.
# v32 rebuilds the DSQL sink jar so a MySQL BIT(1) value binds to its integer target.
#    Debezium serializes BIT(1) as a plain Kafka BOOLEAN (no logical schema name),
#    but the schema converter maps BIT(n) to a DSQL integer (smallint), so the sink
#    bound a Boolean into a smallint column and DLQ'd every row of a table with a
#    BIT(1) column ("column b1 is of type smallint but expression is of type boolean").
#    DsqlSinkTask.bind now coerces a Boolean to 0/1 when the target parameter is an
#    integer type (via ParameterMetaData) -- the mirror of the existing INT16->boolean
#    coercion for TINYINT(1). Sink-jar change only; the debezium plugin and seeder zip
#    are unchanged.
# v31 rebuilds the DSQL sink jar so a MySQL TIME(1-6) value keeps its sub-second
#    microseconds. DebeziumTypeConverter.microsToTime built the value with
#    java.sql.Time.valueOf(LocalTime), and java.sql.Time holds only h/m/s -- the JDK
#    contract DISCARDS the sub-second field -- so a CDC-applied fractional TIME landed
#    truncated (12:34:56 for 12:34:56.789012) while the Full Load path kept the micros,
#    diverging the two write paths and failing Validation. It now returns a
#    java.time.LocalTime, which pgjdbc binds to a time/time(n) column with full
#    microsecond precision (and is timezone-independent). Sink-jar change only; the
#    debezium plugin and the seeder zip are unchanged.
# v30 rebuilds the offset-seeder Lambda zip so the read-modify-write seed RESETS the
#    position-relative row/event skip counters when it overrides file/pos to the
#    watermark. A watermark position is always an event boundary (row=0/event=0), but
#    the live base_offset it reads for the no-clobber guard can carry a NON-zero
#    row/event (the connector stopped mid multi-row event) meaningful only at its OLD
#    pos. Copying those forward onto the watermark pos made Debezium skip that many
#    rows/events in the first event after the resume point -- rows in neither Full Load
#    nor CDC (silent loss). Both copies (cdc_offset_seed.build_source_offset + the
#    vendored seeder._build_source_offset) now zero the counters. Seeder-zip change
#    only; neither connector plugin jar changed.
# v29 rebuilds the sink plugin so a quarantine reason carries the server's PRIMARY
#    error message only. pgjdbc builds SQLException.getMessage() from
#    ServerErrorMessage.toString(), which appends the server's DETAIL -- and DETAIL is
#    the FAILING ROW for a not-null violation and the conflicting KEY VALUE for a unique
#    violation. That reason is log.warn'd, so a row could reach CloudWatch Logs, where it
#    is not otherwise present (the Kafka DLQ record, whose value already IS the row, still
#    gets the unmodified exception). DsqlSinkTask.safeCauseMessage now takes the primary
#    message plus the constraint name; a unit test asserts the raw driver message leaks
#    and the sanitized one does not. Sink-jar change only.
# v28 rebuilds the DSQL sink jar so a DSQL-apply quarantine log line is PREFIXED with
#    "sqlstate=<state> ". pgjdbc's getMessage() does not carry the SQLSTATE, so the
#    control plane previously could not tell an ordinary poison row from a
#    source-schema-drift rejection (42703 = source ADD COLUMN the target lacks,
#    23502 = source DROP COLUMN of a target NOT NULL column, 42804 = source TYPE
#    CHANGE; the current map is core.cdc._DRIFT_BY_SQLSTATE). With the code in the
#    reason, the CloudWatch DLQ parser classifies
#    the drift kind and the UI surfaces a "source schema change detected" banner --
#    no extra probe, no row values (Property 7). Sink-jar change only.
# v27 rebuilds the offset-seeder Lambda zip so CdcStartPrepResource ALSO pre-creates
#    the sink DLQ topic (DlqTopicName) at MaxMessageBytes. A record the sink
#    dead-letters on DSQL's 1 MiB per-value limit is itself >1 MiB, but Kafka Connect
#    lazily auto-creates the DLQ topic at the broker's ~1 MiB default -- so the DLQ
#    produce RecordTooLarge'd and the sink TASK DIED ("Stopped -- a task is not
#    running"), unable to either apply OR quarantine the poison row. Pre-creating the
#    DLQ topic at the same max.message.bytes as the data topics forestalls that. Also
#    widens the seeder's CreateTopic IAM scope to cover DlqTopicName (it is not under
#    TopicPrefix). Seeder-zip + template (CdcStartPrepResource prop + seeder IAM)
#    change; neither connector plugin jar changed.
# v26 rebuilds the DSQL sink jar so a quarantine log line records the failed row's
#    PRIMARY KEY (`... | pk: id=14`) alongside the reason. A quarantined event is
#    never retried automatically -- the sink does not re-consume the offset and
#    Debezium does not re-emit the binlog event -- so the operator must fix the
#    source row by hand, and the PK is what maps a DLQ entry back to that row (the
#    Kafka offset cannot). PK column names are always logged; PK values only for
#    surrogate keys (integer / UUID), while a natural-key value that may be
#    sensitive is withheld (`email=<withheld>`), preserving Property 7. The PK rides
#    inside the existing reason string, so the Python parser / UI need no change.
#    Sink-jar change only; the debezium plugin and the seeder zip are unchanged.
# v25 rebuilds the DSQL sink jar: the per-table CloudWatch monitor no longer emits on
#    the OFFSET-COMMIT path. Connect calls flush() inside the commit and bounds it by
#    offset.flush.timeout.ms, so the synchronous PutMetricData there (whose first call
#    also resolves credentials/endpoints, egressing via NAT with no monitoring VPC
#    endpoint) could consume the commit budget and surface as a repeating "Commit of
#    offsets timed out" -- a best-effort monitor degrading replication. flush() now
#    queues the emission on a single daemon thread and returns immediately; at most one
#    emission is in flight (a slow CloudWatch cannot build a backlog, and skipped counts
#    roll into the next window because each counter is read-and-cleared atomically), and
#    stop() emits the final window inline. Sink-jar change only; the debezium plugin and
#    the seeder zip are unchanged.
# v24 does NOT change any artifact: it forces a fresh SinkWorkerConfiguration. That
#    resource is custom-named ${AWS::StackName}-sink-worker-config-${PluginVersion}
#    and immutable, so the new consumer poll/session timeouts
#    (consumer.max.poll.interval.ms / session.timeout.ms / heartbeat.interval.ms and
#    offset.flush.timeout.ms) can only reach a deployed stack behind a new token.
#    Without them the sink ran on Kafka's 5-min max.poll.interval and 5-s offset-flush
#    timeout: one slow put() (the row-by-row fallback re-applies up to 3,000 rows as
#    individual DSQL transactions) got the consumer EJECTED from its group, after
#    which offsets could never commit and the task logged "Commit of offsets timed
#    out" forever while still reporting RUNNING -- replication permanently dead with
#    no failure signal. Config-only change; both connector plugins and the seeder zip
#    are byte-identical to v23.
# v23 rebuilds the offset-seeder Lambda zip: the no-clobber offset guard
#    (_offset_already_at_or_past) compared binlog file names LEXICOGRAPHICALLY, which
#    inverts at the .999999 -> .1000000 rollover ('1000000' < '999999'), so a
#    genuinely-advanced connector was mis-classified as behind and REWOUND on a
#    re-deploy. It now compares the parsed numeric binlog sequence (falling back to
#    lexicographic only for an unparseable suffix). Seeder-zip change only; neither
#    connector plugin changed.
# v22 rebuilds the DSQL sink jar: the per-table CloudWatch monitor now emits a
#    change BREAKDOWN -- InsertsApplied / UpdatesApplied / DeletesApplied (COUNT per
#    Stack+Table) -- instead of the single NetRowsApplied. Critically it counts
#    UPDATES too: the old net counter added netRowDelta and skipped delta==0, so an
#    update-heavy table looked idle. Net rows stays derivable (inserts - deletes). The
#    reader (MskConnectController.applied_ops_by_table) and the per-table "Net rows"
#    column become the "Changes since Full Load" (I/U/D) cell. Sink-jar change only;
#    the debezium plugin is unchanged.
# v21 rebuilds the offset-seeder Lambda zip: cfnresponse.send now RETRIES the
#    CloudFormation response PUT (bounded, ~4 attempts with backoff) instead of
#    giving up after one failed attempt. A single failed PUT during teardown left
#    CloudFormation with NO response -> it waited its own ~1h custom-resource timeout
#    -> the whole cdc-stack landed in DELETE_FAILED (leaving billable MSK/NAT).
#    Retrying rides out a transient S3-gateway egress hiccup while ENIs/routes settle.
#    Seeder-zip change only; neither connector plugin changed.
# v20 rebuilds the offset-seeder Lambda zip: the seeder now ALSO pre-creates the
#    per-table sink topics on every start (not just seeds the offset on a gapless
#    handoff), so the source and sink connectors can be created in one parallel pass
#    (both DependsOn the pre-created topics, not each other). Seeder-zip change only;
#    neither connector plugin changed. The versioned S3 key forces the new zip to be
#    re-uploaded so the cdc-stack picks it up.
# v19 adds a per-table ReplicationLagMs CloudWatch metric (same namespace/dims as
#    v18): the sink reads each event's source commit time (source.ts_ms) and, at
#    apply time, records the worst end-to-end lag (now - source.ts_ms) per table,
#    flushing it as a gauge per offset-commit (Milliseconds). This is a time-based,
#    PK-agnostic replication-lag signal that replaces the UI's imprecise MAX(pk)
#    leading-edge check. Reuses the v18 metric plumbing/IAM (cloudwatch:PutMetricData,
#    metrics.stack); no new dependency. Sink-jar change only.
# v18 emits a per-table NetRowsApplied CloudWatch metric (namespace
#    MysqlDsqlMigrator/CDC, dimensions Stack + Table) so the UI shows CDC net-rows
#    per table WITHOUT COUNT(*)-scanning the source. The sink keeps a running
#    per-table net counter (insert +1 / delete -1 / update 0, classified from the
#    Debezium op) and flushes it once per offset-commit via PutMetricData. Strictly
#    best-effort: a CloudWatch error is logged and NEVER fails replication; disabled
#    unless the cdc-stack passes metrics.stack. Adds the aws-sdk cloudwatch dep to the
#    shaded jar (~11.5->13 MiB) and requires cloudwatch:PutMetricData on the connector
#    execution role. Sink-jar + connector config + connector-role IAM change.
#    (NetRowsApplied no longer exists: v22 replaced it with InsertsApplied /
#    UpdatesApplied / DeletesApplied under the same namespace, dimensions and grant.)
# v17 makes the sink survive a transient DSQL connectivity blip instead of dying.
#    On a transient failure (OCC budget exhausted, or a connection torn down by
#    DSQL's 1h idle close / IAM-token expiry / MSK Connect worker recycle),
#    isTransient() was correct but applyBatch/applyRecordByRecord re-raised a plain
#    org.apache.kafka.connect.errors.ConnectException -- which WorkerSinkTask treats
#    as FATAL (kills the task; offset never advances; CDC stalls until a manual
#    restart). v17 throws RetriableException instead (via a new transientRetryException
#    helper), which WorkerSinkTask catches and pauses+redelivers the same batch on the
#    next poll, so the sink self-heals across a reconnect. Retried indefinitely until
#    DSQL recovers (NOT bounded by errors.retry.timeout, which only wraps the
#    conversion stage). isTransient()'s classification and the permanent/quarantine
#    (DLQ) path are unchanged. Sink-jar change only.
# v16 removes a hidden per-row round-trip in the sink: bind() called
#    getParameterMetaData() for EVERY change event, and on pgjdbc that issues a
#    server-side Parse/Describe (a read-only transaction) per row. DSQL's
#    TotalTransactions ~= ReadOnlyTransactions ~= applied-rows/sec confirmed it --
#    the sink was spending ~1 round-trip/row just to look up param types, negating
#    much of the v13/v15 round-trip batching. Metadata is identical for all rows of
#    a given SQL, so it is now fetched ONCE per prepared statement and passed into
#    bind(). Sink-jar change only. (OccConflicts stayed 0 throughout: the ceiling
#    was never server-side write contention -- it was this client round-trip.)
# v15 rebuilds the sink plugin to further cut DSQL round-trips (still the final,
#    latency-bound bottleneck after v13/v14). Two coupled changes: (1) the JDBC
#    URL enables reWriteBatchedInserts=true, so pgjdbc collapses a batch of
#    single-row INSERTs into ONE multi-row "INSERT ... VALUES (..),(..) ON CONFLICT"
#    statement (N execute round-trips -> 1); (2) applyChunkBatched first dedupes
#    each same-SQL run to one row per PK (last image wins -- idempotent,
#    order-preserving), which is what makes the rewrite SAFE (a rewritten multi-row
#    ON CONFLICT rejects a duplicate conflict key: "cannot affect row a second
#    time"). Sink-jar change only.
# v14 tunes the SOURCE for throughput (the bottleneck moved to the source after
#    v13: ~2,000 rec/s at ~12% CPU = produce/queue-bound, not binlog-parse-bound).
#    The source WorkerConfiguration now sets producer.batch.size / producer.linger.ms
#    / producer.compression.type (SourceProducerBatchSize / SourceProducerLingerMs /
#    SourceProducerCompression) so the connector's producer sends larger, compressed
#    batches; the connector config gains max.batch.size / max.queue.size
#    (SourceMaxBatchSize / SourceMaxQueueSize) to drain more binlog events per
#    streaming iteration. The producer knobs MUST live in the worker config, not the
#    connector config, because MSK Connect rejects per-connector ".override." keys.
#    The source WorkerConfiguration is a custom-named immutable resource whose
#    PropertiesFileContent changed, so its name (and thus PluginVersion) must bump --
#    no plugin JAR changed. Template + PluginVersion only.
# v13 rebuilds the sink plugin for a throughput win: the apply path coalesces each
#    maximal run of CONSECUTIVE same-SQL change events into one JDBC executeBatch()
#    instead of a per-row executeUpdate(). DSQL is latency-bound (each statement is
#    a distributed round-trip; the sink task ran at ~5% CPU / ~550 rec/s), so
#    collapsing per-row round-trips into batched sends is the primary lever. Order
#    is preserved -- only contiguous identical-SQL events group, so an upsert
#    followed by a delete on the same PK still applies in arrival order; a run
#    breaks on any table/column-set/kind change. Poison-row isolation, OCC retry,
#    and idempotent replay are unchanged (a permanent failure still falls back to
#    record-by-record apply). Sink-jar change only.
# v12 rebuilds the sink plugin for a corrected start() advisory log only: when no
#    ErrantRecordReporter is wired, the message now states a permanently-rejected
#    record FAILS THE TASK (the actual quarantine() behavior) rather than the stale
#    "logged and skipped". No behavior change; sink-jar log string only.
# v10 fixes the ACTUAL cause of the typetest contiguous-gap data loss: the offset
#    seeder silently failed, so the source connector started with NO seeded offset
#    and skipped every change between the Full Load watermark and CDC start. Two
#    coupled bugs in deploy/cdc-stack/lambda/seeder.py + its IAM role:
#    (1) kafka-python enables the idempotent producer under acks=all, which sends
#        InitProducerId -- MSK rejected it with ClusterAuthorizationFailedError
#        (Error 31) because OffsetSeederRole lacked kafka-cluster:WriteDataIdempotently;
#    (2) _produce() only called flush() and never checked the send Future, so the
#        failed produce was SWALLOWED and the custom resource reported SUCCESS.
#    v10: seeder disables idempotence (enable_idempotence=False) AND blocks on
#    future.get() so a failed produce RAISES -> the custom resource reports FAILED
#    (loud) instead of deploying a connector that skips the handoff. The IAM role
#    also grants WriteDataIdempotently (cluster-scoped) defensively. Seeder-zip +
#    stack IAM change. (This, not the v9 sink change, was the gapless-handoff bug.)
# v9 hardens the sink against connection drops (defense-in-depth, NOT the gap cause).
#    isTransient() only treated SQLSTATE 40001/08* as retryable; a connection torn
#    down mid-batch (DSQL idle close / IAM-token expiry / worker recycle) can surface
#    from pgjdbc with a NULL SQLSTATE or class 57 -> was mis-classified PERMANENT and
#    quarantined. v9 also treats null-SQLSTATE/class-57/JDBC connection-exception
#    subclasses as transient (rethrow -> Connect replays the same offsets; apply is
#    idempotent), discards a failed connection so the retry truly reconnects, and
#    THROWS on quarantine-with-no-DLQ instead of silently skipping. Real robustness
#    win, but the typetest gap was the seeder (v10), not this. Sink-jar change only.
# v8 rebuilds the sink plugin so the sink converts two more CDC-path types to their
#    DSQL column types: MySQL BIT(n) (Debezium io.debezium.data.Bits little-endian
#    byte[]) -> integer, and MySQL TIME (io.debezium.time.MicroTime/Time long) ->
#    java.sql.Time. Without these the CDC rows DLQ'd ("column c_bit is of type
#    smallint but expression is of type bytea"). Sink-jar change only.
# v7 rebuilds the sink plugin so the sink binds MySQL TINYINT(1) (Debezium delivers
#    it as a plain INT16) to a DSQL boolean column via ParameterMetaData, matching
#    the Full Load TINYINT(1)->boolean mapping. Without it every CDC row for a table
#    with a boolean column was DLQ'd ("column is of type boolean but expression is
#    of type smallint"). Sink-jar change only; the debezium plugin is unchanged.
# v6 adds the automatic gapless offset seed: the SOURCE WorkerConfiguration now
#    pins offset.storage.topic=<stack>-debezium-source-offsets and an in-VPC Lambda
#    custom resource creates+seeds that compacted topic BEFORE the source connector
#    is created. The custom-named source WorkerConfiguration is immutable, so its
#    PropertiesFileContent change forces a rename -> version bump.
# v5 rebuilds the sink plugin so a DSQL-apply quarantine logs the rendered SQL
#    TEMPLATE (column names + `?` placeholders, no values -- Property 7) alongside
#    the failure reason, surfacing it in the DLQ panel / activity log. Sink-jar
#    change only; the debezium plugin is unchanged.
# v4 reverts to the spike's proven configuration: the built-in JSON converter
#    (schemas.enable=true) instead of the Glue Avro converter, so NEITHER plugin
#    bundles the ~59 MiB Glue converter jar (debezium zip 102->31 MiB, sink 64->10
#    MiB) and aws-msk-iam-auth is NOT bundled (its older shaded SDK conflicted with
#    msk-config-providers -> NoSuchFieldError AUTH_SCHEME_PROVIDER). The MSK Connect
#    3.7.x runtime provides the JSON converter and IAMLoginModule.
# v3 (defunct) bundled aws-msk-iam-auth -> SDK conflict, never reached RUNNING.
# v2 bundled the Glue Avro converter into both plugins.
# v1 was the DebeziumTypeConverter-fix generation.
#
# NOTE (PostgreSQL source, no bump): the Debezium PostgreSQL plugin
# (debezium-postgres-plugin.zip) is a NEW artifact under a NEW CustomPlugin
# resource name (${AWS::StackName}-debezium-postgres-${PluginVersion}), instantiated
# only on a PostgreSQL cdc-stack. The MySQL/sink/seeder ZIPs are unchanged, so no
# existing plugin resource collides -- adding it needs no version bump and does NOT
# force a Delete+Deploy on a live MySQL stack. Bump only when a plugin's CONTENT
# changes.
# v41: the sink no longer counts a Debezium TOMBSTONE as a second delete. Debezium emits
# both an op=d envelope AND a tombstone for one source DELETE, so DeletesApplied reported 2
# for a single deleted row (measured live: Inserts 3 / Updates 1 / Deletes 2 for 3/1/1
# source DML) while Inserts and Updates stayed 1:1. ChangeEvent carries a tombstone flag and
# recordOps skips it; the APPLY is unchanged (still an idempotent DELETE by key), so this is
# a metric-only correction with no data-path effect. Bumped because the sink ZIP's CONTENT
# changed, which means a live cdc-stack needs Delete + Deploy infra to pick it up (Start CDC
# alone does not re-register the plugin).
# v42: the sink REFUSES a delete whose record key has a NULL component instead of applying
# it to zero rows. The delete SQL renders `"col" = ?` per key component, so a NULL makes the
# predicate UNKNOWN and the statement removes nothing -- and the affected-row count was never
# inspected, so the record was acknowledged, its offset committed, and the delete lost with no
# error, no log and no dead-letter. Live-observed on Aurora PostgreSQL 17.7: a deleted row
# stayed on the target while rows from the SAME transaction that were keyed on the source
# primary key deleted correctly. The cause is upstream (a table re-keyed onto the target
# primary key whose source REPLICA IDENTITY is DEFAULT, so the added key column is absent from
# the DELETE before-image) and is now blocked by the REPLICA_IDENTITY_COVERS_KEY prerequisite;
# this is the backstop, so a key the sink cannot use is LOUD (dead-lettered like any other
# unusable record) rather than silently dropped. Tombstones are guarded identically. Bumped
# because the sink ZIP's CONTENT changed: a live cdc-stack needs Delete + Deploy infra to pick
# it up (Start CDC alone does not re-register the plugin), and until it does, the PREREQUISITE
# is what protects that deployment.
# v43: the quarantine log line now carries the DML OP ("| op: d" / "c/r" / "u" /
# "d (tombstone)"), and the pre-write size guard reports the parsed event so the op is
# available on the path that has no SQL to infer it from. Without it a dead-letter record
# could not be recovered from: CDC replicates STATE, so a quarantined INSERT or UPDATE
# converges by re-reading the source's CURRENT row, while a quarantined DELETE never can --
# the row is gone from the source, so no source query reveals that the target still holds it,
# and it must be deleted on the target instead. Those are opposite remedies and the op is the
# only thing that tells them apart; a real operator grepped 2,705 sink log lines for it and
# found zero. The oversized-value reason also now states that the row cannot be stored as-is
# and is never retried. Bumped because the sink ZIP's CONTENT changed: a live cdc-stack needs
# Delete + Deploy infra to pick it up. Ships together with v42's null-key delete guard, so one
# redeploy covers both.
# v44: a PostgreSQL ARRAY column now binds as jsonb, matching what the Full Load stored.
# Before this, EVERY insert and update for a table with an array column was lost. Schema
# Conversion substitutes a source `<t>[]` to jsonb (DSQL has no array type), Debezium delivers
# the value as a java.util.List under a SchemaBuilder.array(...) schema with NO logical name,
# so the name-keyed converter passed it straight through and `setObject` handed pgjdbc a type
# it cannot map -- SQLSTATE 07006, classified permanent, dead-lettered with the offset
# committed past it. Because an after-image carries every column, an UPDATE that touched only
# an unrelated column died with it: five `products.price` updates were lost on a live Aurora
# PostgreSQL 17.7 run while the table still read src=15 tgt=15 missing=0 extra=0 -- an update
# that never lands changes no row count, so only a checksum could see it.
#
# The rendering matches PostgreSQL's own `to_jsonb` text byte-for-byte (a JSON array, elements
# in order, `null` for NULL, strings escaped, numbers/booleans bare) because the Full Load
# converts on the SOURCE in SQL (`CAST(to_jsonb(col) AS text)`) -- so the bytes already in DSQL
# ARE to_jsonb output, and anything else would make Validation's checksum mismatch every
# CDC-written row. An element type whose to_jsonb text cannot be reproduced exactly (bytea, a
# nested array, a composite) THROWS instead of guessing: a dead-letter naming the type is
# recoverable, a wrong value that passes the checksum is not.
#
# MySQL is unaffected and provably so: its value converters emit no array schema at all (SET
# becomes a String, JSON becomes io.debezium.data.Json), and the branch is gated on the source
# connector regardless. Bumped because the sink ZIP's CONTENT changed: a live cdc-stack needs
# Delete + Deploy infra to pick it up (Start CDC alone does not re-register the plugin). Until
# it does, v0.1.550's classified 07006 banner is what makes the loss visible, and the repaired
# checksum is what measures it.
# v45: v44 bound a PostgreSQL array as jsonb but rendered each ELEMENT from its JAVA CLASS,
# and `pgArrayAsJsonb` runs on the RAW Debezium value -- before the name-keyed `convert()`. The
# deployed source connector uses `time.precision.mode=adaptive_time_microseconds`, so a
# `timestamp[]` element arrives as a Long of epoch micros, a `date[]` element as epoch days and
# a `time[]` element as micros-since-midnight: each hit the `instanceof Number` branch and was
# written as a BARE JSON NUMBER where `to_jsonb` writes a quoted ISO string. Measured on a live
# PostgreSQL 17.11: `["2026-01-02T03:04:05.678"]` vs `[1767322445678000]`, `["2026-01-02"]` vs
# `[20455]`, `["03:04:05.678"]` vs `[11045678000]`. `timestamptz[]` wrote Debezium's `Z` where
# `to_jsonb` writes `+00:00`; `json[]`/`jsonb[]` QUOTED the document instead of embedding it;
# and `float8[]`/`float4[]` wrote Java's `toString` digits (`[1.0]` and `[1.0E30]` where PG
# writes `[1]` and plain digits). Every one of those is VALID jsonb that DSQL accepts, so the
# write succeeded and only Validation's CHECKSUM could see it -- after the target already held
# the wrong bytes. v45 dispatches on the element's Debezium LOGICAL TYPE first, so the six
# temporal/json cases render exactly and the float renderer reproduces PostgreSQL's
# shortest-round-trip, non-scientific spelling (fuzz-verified: 46,340/46,340 float8/float4
# values byte-identical through the compiled sink, with PostgreSQL computing the expected side).
#
# Types whose `to_jsonb` text is NOT recoverable from the change event now dead-letter with the
# PostgreSQL type named, rather than being approximated: `timetz[]` (Debezium's ZonedTime has
# already normalized to UTC and discarded the offset `to_jsonb` preserves), `numeric[]` with no
# declared precision/scale (Debezium strips trailing zeros before the sink sees it, so the
# display scale `to_jsonb` prints is already gone -- declare `numeric(p,s)`), `bytea[]` (the
# spelling depends on the SOURCE's `bytea_output` GUC, which the event does not carry), a
# date/timestamp outside years 0001..9999 (Debezium encodes `infinity` as an ordinary epoch
# value, indistinguishable from a real far-future date), and `time '24:00:00'`.
#
# MySQL is untouched and provably so: the branch is gated on the PostgreSQL source connector,
# and MySQL's value converters emit no array schema at all. Bumped because the sink ZIP's
# CONTENT changed: a live cdc-stack needs Delete + Deploy infra to pick it up (Start CDC alone
# does not re-register the plugin).
# v46: an UNBOUNDED PostgreSQL `bit varying` column could KILL the sink task outright, and the
# dead-letter queue structurally could not catch it. Such a column has `atttypmod = -1`, so the
# Debezium Bits schema carries a `length` that is not a real column width; `pgBitString` pads the
# value with leading zeros UP TO that length, so it asked `String.repeat` for a multi-gigabyte
# array and the JVM raised `OutOfMemoryError: Requested array size exceeds VM limit`. An
# OutOfMemoryError is an **Error**, not an Exception, so `errors.tolerance=all` and the DLQ never
# see it: the task died with "will not recover until manually restarted", every partition it owned
# stopped, and replication halted -- while the MSK Connect API still reported the connector
# RUNNING (the tool itself does surface it, folding CloudWatch ErroredTaskCount into RUNNING ->
# FAILED). Live-observed on Aurora PostgreSQL 17.7 on 2026-09-27, and reproduced locally: with the
# new bound removed the test JVM dies with the identical message instead of failing a test.
# v46 refuses a declared length above Aurora DSQL's documented `character varying` limit (65535
# bytes, verified against the service quotas page) with a DataException naming the column type and
# the fix, because a bit string longer than that cannot be stored in the remodeled target column
# under any circumstances -- so nothing the target would have accepted is rejected, and an
# unrecoverable, un-skippable Error becomes an ordinary dead-letter. A negative declared length is
# refused the same way. NOT introduced by v45: `pgBitString` predates it; v45's array work is what
# put a `varbit` column in front of it during testing.
#
# Bumped because the sink ZIP's CONTENT changed: a live cdc-stack needs Delete + Deploy infra to
# pick it up (Start CDC alone does not re-register the plugin).
# v47: a source TRUNCATE on a captured table was replicated NOWHERE and surfaced NOWHERE.
# Debezium's `skipped.operations` DEFAULTS to `t` -- read from the shipped jar itself
# (`debezium-core-2.7.4.Final.jar`, the field's own description: "By default, only truncate
# operations will be skipped") -- and the cdc-stack never set the key, so the source connector
# produced no record at all. Live-measured on Aurora PostgreSQL 17.7 with a control INSERT on
# either side: both controls produced a poll/write blip and reached the target, the TRUNCATE
# minute produced 0.0 and zero log lines, and the table ended at source 1 row vs target 10 --
# the truncated rows stay on the target permanently. (Validation DOES catch the result as
# `extra=9`, so this was never a hole in the cut-over gate; what was missing was any signal at
# CDC time.)
#
# The template now sets `skipped.operations: none` on the PostgreSQL source block so the event
# is emitted, and the sink has an `op='t'` branch. The branch is why this is a PLUGIN bump and
# not template-only: without it a truncate envelope (no after-image, no message key) fell into
# the `after == null` path, reached buildDelete, found no key, and dead-lettered as "Cannot
# build DELETE ... no primary key" -- loud about the wrong thing, so the operator could not
# tell what happened. It now dead-letters with the TRUNCATE named, states that Aurora DSQL has
# no TRUNCATE so there is no correct apply, that the target still holds the truncated rows, and
# that the recovery is a DROP & RELOAD (an upsert-only reload cannot remove rows the source no
# longer has). Verified the throw cannot kill the task: DsqlSinkTask.put catches DataException
# and routes to the dead-letter reporter, which both sink variants always wire.
#
# MySQL is deliberately UNCHANGED, and that is a known gap rather than an absence: the MySQL
# plugin ships `debezium-connector-binlog-2.7.4.Final.jar`, whose bytecode gates truncate
# emission on the same `getSkippedOperations().contains(TRUNCATE)` default -- so a MySQL source
# is blind the same way. The MySQL path is not verified against a live MySQL source, so its
# block stays byte-identical and a test fences it; enabling it is a follow-up.
# (Follow-up, template-only: the MySQL source block now sets `skipped.operations: none` too.
# Verified offline against the shipped debezium-connector-binlog/core 2.7.4 jars and this v50
# sink jar: the same keyless op='t' shape, dead-lettered by name by the v47 branch above
# (resolveTable falls back to source.db). PLUGIN_VERSION stays v50. No Delete + Deploy is
# needed: Stop deletes the connectors and the next Start CDC recreates the source connector
# from the bundled template. The live MySQL check is pending.)
#
# Bumped because the sink ZIP's CONTENT changed. A live cdc-stack needs Delete + Deploy infra:
# Start CDC does not re-register the plugin, and the `skipped.operations` change replaces the
# source connector anyway, so both requirements are the same single redeploy.
# v48: the sink wrote a column's DEFAULT where the source held NULL -- silent CDC data
# corruption, on BOTH source engines, with no error, no dead letter and no log line.
# ``Struct.get(Field)`` SUBSTITUTES the schema's default value for a null slot (verified in
# connect-api 3.7.0's bytecode), and Debezium's ``TableSchemaBuilder.addField`` sets that
# default from the SOURCE COLUMN's own ``DEFAULT`` clause. So every CDC-written NULL in a
# nullable defaulted column landed as the default instead. Live-reproduced on Aurora
# PostgreSQL 17.7: a row whose column IS NULL arrived on Aurora DSQL holding the default,
# while the controls behaved (an explicit value carried; an omitted column took the source's
# own default). Only Validation's CHECKSUM could ever have caught it.
#
# The SAME substitution fabricated a non-NULL KEY component on a re-keyed table, because a
# re-keyed table's KEY schema carries the source default too. Reading the slot verbatim makes
# the key faithful -- for a NULLABLE key column only. A follow-up live run on plugin v50
# concluded that on a re-keyed table switched to REPLICA IDENTITY DEFAULT the DELETE was never
# delivered to the sink -- REFUTED 2026-10-03: it did reach the sink, with the column's DEFAULT
# as a placeholder in its key ({lead: 7, id: 2} for a row whose lead was 5), matched 0 rows,
# and nothing was dead-lettered. Debezium's key generator fills an absent NOT NULL key column
# with a placeholder (0, '' or its DEFAULT) before any converter runs, so for a composite key's
# NOT NULL leading column ``requireNoNullKeyComponent`` cannot fire. The protection then was
# the Start prerequisite that BLOCKS the configuration plus the app's runtime REPLICA IDENTITY
# re-check that holds Cut over; v51 (G15, below) adds the sink-side fix.
#
# Both are fixed by reading the slot VERBATIM (``getWithoutDefault``) at the two
# value-reading call sites, via ``DebeziumEvents.rawFieldValue``. That is the correct
# reading for a Debezium sink because a record and its schema always come from the same
# schema version, so a null slot means the source value genuinely IS NULL -- and Debezium
# puts the real value even when it EQUALS the default, so nothing that worked starts
# failing. The three remaining ``struct.get`` sites read envelope METADATA (op / ts_ms) and
# are deliberately left alone. The key fix needs no new guard: restoring the NULL makes the
# EXISTING one fire, with its already-actionable "run ALTER TABLE <t> REPLICA IDENTITY FULL".
#
# NOT a PostgreSQL-only fix, and the usual "MySQL byte-identical" note does NOT apply here:
# MySQL was equally wrong, and its behaviour changes too.
#
# Bumped because the sink ZIP's CONTENT changed. A live cdc-stack needs Delete + Deploy
# infra: Start CDC alone does not re-register the plugin.
# v49: v48 was NECESSARY BUT INERT on its own, and the live check proved it -- with the v48
# plugin registered and RUNNING, a CDC insert/update writing NULL into `n int DEFAULT 7`
# STILL landed on Aurora DSQL as 7. The defect is a layer ABOVE the sink: the worker's
# ``JsonConverter`` destroys the NULL while DESERIALIZING, so the Struct handed to
# ``DebeziumEvents`` already held the default and no sink-side read could recover it.
#   convertToConnect: if (jsonValue.isNull())
#                       if (schema.defaultValue() != null && config.replaceNullWithDefault())
#                         return schema.defaultValue();
# ``replace.null.with.default`` DEFAULTS TO TRUE, and JsonConverter substitutes in BOTH
# directions -- which is the part that took two live rounds to pin down:
#   SERIALIZE   convertToJson:    if (value == null)
#                                   if (schema.defaultValue() != null && replaceNullWithDefault())
#                                     return convertToJson(schema, schema.defaultValue());
#   DESERIALIZE convertToConnect: if (jsonValue.isNull())
#                                   if (schema.defaultValue() != null && replaceNullWithDefault())
#                                     return schema.defaultValue();
# Both verified in connect-json 3.7.0's bytecode; the live MSK Connect worker logged
# "Kafka version: 3.7.0" and dumped the flag as true.
#
# So the fix needs the flag on BOTH worker configs, and pinning only the SINK was
# live-verified NOT to be enough (the default still landed). The SOURCE worker only
# serializes -- but the SERIALIZE path substitutes too, so the default was baked into the
# JSON on the wire and the NULL never left the source connector at all. Reading the Struct
# slot with ``getWithoutDefault`` there returns the real null, and then ``convertToJson``
# puts the default back on the way OUT; that is why "serialize uses getWithoutDefault, so
# the wire is clean" is wrong.
#
# THREE layers, none redundant:
#   1. source worker converters -- do not substitute on serialize (the null reaches Kafka)
#   2. sink worker converters   -- do not substitute on deserialize (the null reaches the Struct)
#   3. this plugin's v48 read   -- ``getWithoutDefault``, so ``Struct.get(Field)`` does not
#      substitute the default a third time at the read itself
# Proven with the real jars offline: with the flag true, ``getWithoutDefault`` already returns
# the default (v48 alone is INERT); with it false, ``getWithoutDefault`` returns null while
# ``get(Field)`` still returns the default (so v48 is required once the flags are fixed).
#
# Bumped even though the sink ZIP is byte-identical to v48: ``PluginVersion`` is what names
# the custom-named, immutable ``AWS::KafkaConnect::WorkerConfiguration``, so the bump is the
# only vehicle that can replace it without a name clash. A live cdc-stack therefore needs
# Delete + Deploy infra, as for any other plugin-version bump.
# v51 (CDC source-DDL gap series, 0.1.564): the sink ZIP's CONTENT changed twice.
#   * G8 -- a pre-write VALUE-FIT guard (ValueFit): a number other than 0/1 into a
#     boolean column, non-zero digits beyond a numeric(p,s) scale, or a fractional value
#     into smallint/integer/bigint is dead-lettered with a value-free reason ("Value does
#     not fit target column '...'") BEFORE any SQL, instead of being stored as true or
#     rounded by the assignment cast. Target types come from one information_schema read
#     per table, cached per task. Values that fit take the byte-identical bind path.
#   * G10 -- a per-table drift COOL-DOWN: after a structural rejection (42703, 42P01/3F000,
#     42P10, 42804/42883, 23502) that table's rows go one per transaction for up to 60 s
#     while other tables keep batching. It only chooses the path, never a row's fate.
#   * G15 -- re-keyed tables keyed on the SOURCE primary key in the change stream: a table
#     listed in the new `target.key.columns` sink property (the cdc-stack SinkKeyColumns
#     parameter) is written by its composite Aurora DSQL key from records keyed on the
#     source key; an UPDATE of a composite-key column is a MOVE (delete old + insert new in
#     one transaction, weighing 2 rows in a chunk; consecutive moves of different rows send
#     their deletes, then their inserts, as one batch each); a delete is keyed on the exact
#     composite key of its before-image, or on the source key once SourceKeyIndex reads a
#     valid unique index on it (one pg_index read per table, cached); an UPDATE with no
#     before-image (REPLICA IDENTITY DEFAULT) is then a move by the source key whose delete
#     spares a row already at the new composite key -- unless its image lacks an unchanged
#     TOASTed value -- and until then a plain upsert; its tombstone is skipped. The table is matched exactly (a case-only twin is another table). The app
#     sends the property only to a stack whose PluginVersion is v51 or later
#     (core.cdc.choose_rekey_routing); v51 is rebuilt in place to carry it.
#   * G15 -- re-keyed tables (composite target key = an added leading column + the whole
#     source PK) are keyed on the SOURCE primary key in the change stream; the sink reads
#     their composite key from target.key.columns (the SinkKeyColumns stack parameter),
#     applies a leading-column change as one ordered delete + insert in a single
#     transaction, and deletes by the source key once the unique index on it is valid --
#     so a DELETE under REPLICA IDENTITY DEFAULT no longer misses its row (live-confirmed
#     2026-10-03: the old key carried the column DEFAULT as a placeholder) and the
#     cross-partition delete/create race of a key-changing UPDATE is gone.
#   Comment-only Java changes from G2/G3/G9 ride along. The worker configuration and the
#   connector properties are unchanged apart from the template edits shipped with them
#   (G3 `skipped.operations: none` on the MySQL source, applied by the next Start CDC; G15
#   `target.key.columns` on both sink bodies, omitted while SinkKeyColumns is empty).
#   Bumped because the ZIP changed; a live cdc-stack needs Delete + Deploy infra to pick
#   up v51 (Start CDC alone does not re-register the plugin).
# v52 (G21): the sink ZIP's CONTENT changed -- every OCC retry now starts on a clean
#   transaction. Aurora DSQL reports a write conflict (OC000) at COMMIT, which ends the
#   transaction, but a schema conflict (OC001: the session's cached catalog is behind after a
#   DDL, GRANT or REVOKE elsewhere on the cluster -- an asynchronous index build finishing, a
#   CREATE TABLE for a table added after the Full Load, an ALTER) can come when a statement
#   RUNS, and the failed statement leaves the transaction aborted. OccRetry re-ran the work on
#   that aborted transaction, so every statement of the retry failed with 25P02, which is not
#   retried: a multi-row chunk fell back to one row per transaction (slow, but applied), while
#   a one-row chunk -- most put() calls at low traffic -- or a row of that fallback was
#   DEAD-LETTERED although healthy. Now OccRetry runs the caller's rollback before each re-run
#   (DsqlSinkTask.rollbackBeforeRetry at all four call sites; a rollback that itself fails
#   drops the connection, so the retry opens a new session), and a 40001 from a statement's
#   parameter describe (getParameterMetaData) is rethrown to that retry instead of swallowed
#   -- swallowed, it left an open transaction aborted, or bound a TINYINT(1) 0/1 as a number
#   (42804: dead-lettered, and a false TYPE_CHANGE cool-down). A COMMIT-time 40001 (pgjdbc
#   sends nothing to roll back), any other error, budget exhaustion and the transient
#   reconnect path behave as in v51, except as G22 changes them (below). The occ.max.retries
#   description now says what it counts (OCC attempts per sink transaction). G20's
#   comment-only Java changes ride along (they moved OccRetry.class line numbers only).
#   Worker configuration and connector properties are unchanged; the Debezium ZIPs and the
#   offset-seeder Lambda are byte-identical (the bump renames only the CustomPlugins and the
#   worker configurations; the seeder Lambda keeps its name). Bumped because the ZIP changed;
#   a live cdc-stack needs Delete + Deploy CDC infrastructure to pick up v52 (Start CDC does
#   not re-register the plugin). That deploy replaces the S3 object even at the same size:
#   upload_plugin now proves the content by SHA-256 (G21).
# v52, rebuilt in place (G22; v52 was never deployed, so the version stays): Aurora DSQL's
#   "server unavailable" (SQLSTATE XX000 -- a temporary service condition after which the
#   session stays open) is retried exactly like a 40001: OccRetry.retriesInProcess, the whole
#   transaction re-run after the rollback, within the same occ.max.retries budget; once that
#   budget is spent it is transient (reconnect + RetriableException, so Connect redelivers).
#   Before, it was permanent: a one-row chunk, or each row of the one-row-per-transaction
#   fallback that hit it, was DEAD-LETTERED although healthy; an XX000 from the parameter
#   describe bound a TINYINT(1) 0/1 as a number (42804 dead letter + a false TYPE_CHANGE
#   cool-down) or left the transaction aborted (25P02); and the two catalog reads failed open
#   for 60 s (values written unchecked; source-key deletes off). An XX000 at COMMIT may have
#   committed; every write shape (upsert, delete, move, the spared delete, tombstone skip)
#   re-runs to the same image per primary key, though a secondary UNIQUE index can reject
#   (23505) an image the landed chunk already replaced, which is then dead-lettered as on any
#   redelivery of a committed batch. Also: a rollback that fails on an error path now drops the
#   connection (kept, its aborted transaction dead-lettered the next healthy row with 25P02),
#   and the RetriableException's cause is value-free -- SQLSTATE and exception classes only,
#   because pgjdbc renders a failed batch entry WITH its bound values and Connect logs the
#   cause on every redelivery. XX001/XX002 stay permanent. The rollback WARN now says "failed
#   attempt", and the occ.max.retries / retry.backoff.ms descriptions name XX000. Worker
#   configuration, connector properties, the Debezium ZIPs and the seeder Lambda are
#   unchanged; a live cdc-stack still needs Delete + Deploy CDC infrastructure to pick up v52.
# v53 (G23): the sink ZIP's CONTENT changed -- a unique-index conflict (SQLSTATE 23505) of an
#   insert or update is HELD on its partition, for up to 5 min from its first rejection, until
#   the change that frees the value applies, instead of being dead-lettered at once. Debezium
#   replicates an UPDATE of the primary key as a delete of the old key and an insert of the new
#   key; the two are keyed differently, so they can land on different partitions and apply in
#   either order, and Aurora DSQL checks unique indexes at once (only foreign keys defer). On
#   v52 the new key's insert met the old row on a secondary UNIQUE index, was dead-lettered,
#   and the old row's delete then applied: the row was missing until Drop & reload (live,
#   Seoul GTID E2E of v0.1.567). Now the task rewinds and pauses that partition
#   (SinkTaskContext.offset/pause), writes nothing at or after the held change on it, caps its
#   committed offset there (preCommit), and tries the change alone at the end of each put
#   (500 ms doubling to 10 s, context.timeout bounding an idle poll) while other partitions keep
#   applying; once applied the partition is rewound past it and resumed, and a conflict that
#   outlasts the 5 min is dead-lettered with the unchanged reason. A later image of the same row
#   in the batch (same partition, a plain delete or an upsert of the same column set; tables
#   that are not re-keyed) replaces a conflicting intermediate image -- the G22 re-run of a
#   landed XX000 commit -- which is then skipped, not dead-lettered. Not held: deletes,
#   delete.enabled=false, and a re-keyed table's composite-key cause (an UPDATE of the leading
#   key column with an unknown old key); 23505 still never arms the drift cool-down. No config
#   key, template or Start CDC change. Worker configuration, connector properties, the Debezium
#   ZIPs and the seeder Lambda are unchanged (the bump renames only the CustomPlugins and the
#   worker configurations). Bumped because the ZIP changed; a live cdc-stack needs Delete +
#   Deploy CDC infrastructure to pick up v53 (Start CDC does not re-register the plugin), which
#   also drops the stream position (MySQL re-reads from the watermark; the PostgreSQL slot is
#   recreated).
# v53, rebuilt in place (G25; v53 was never deployed, so the version stays): the sink ZIP's
#   CONTENT changed again, after a review of the G23 hold.
#   * A hold that ends -- its change applied, dead-lettered, or replaced by a later change of its
#     row read one poll further -- is released (rewound past it, resumed) only when the put
#     returns normally. Before, a put that released a hold and then threw RetriableException was
#     redelivered with its stale batch: the partition's later records were written ahead of its
#     never-written tail and the next commit passed it (the change lost, no dead letter). A
#     redelivery also keeps the release caps and skips a released partition's records at or past
#     its cap. A transient failure while trying a held change (a dropped connection; XX000 or
#     40001 past its retries) no longer fails the put: its writes stand, the hold stays, every
#     hold's next try waits 500 ms, doubling to 10 s while the tries keep failing, and the task
#     logs a WARN that starts like Connect's retry line ("DSQL apply failed (transient
#     sqlstate=...)"), at most once a minute while they do.
#   * The 5 min run from the change's first rejection or from the task's last transient failure,
#     whichever is later (lastTransientNanos, per task), so an Aurora DSQL outage the holding task
#     sees does not use up its hold; one only another task sees (say, the one carrying the
#     freeing change) does not restart it. They are per held change: conflicts on one partition
#     are waited out one after another.
#   * A held change counts as ReplicationLagMs on its table, with no op counted (recordLag): when
#     it is held, on each failed try and at each offset commit, until it applies or is
#     dead-lettered -- before, a table with a held change read "caught up".
#   * The skip of a replaced change stays G23's (tables that are not re-keyed, never a move): a
#     conflicting change that a later change of its row in the put replaces is skipped -- not
#     held or dead-lettered, and not remembered: Connect's redelivery of the put runs it again,
#     skipped again while it still conflicts or written and then replaced -- and so is a held
#     change its one-poll look-ahead finds replaced. In Connect's redelivery of the put that made
#     a hold, the replacement can sit in that hold's tail (skipped unparsed): it is looked for
#     there too (heldTailInPut), so the redelivery skips the change again instead of
#     dead-lettering it with 23505 (G23 did, once per redelivery, though the row ended right).
#     Known limit, documented rather than fixed (G25 tried three redesigns and reverted each, as
#     each brought new regressions): the skipped row keeps its target values until the
#     replacement applies, so a change of ANOTHER row that needs a value the skipped change
#     would have freed is held with the replacement in its tail (or, on another partition, waits
#     for a replacement that in turn waits for it) and is dead-lettered with 23505 after its
#     5 min, as v52 dead-lettered both changes at once. Never silent: the DLQ cut-over gate sees
#     it, and a reload of the table repairs it.
#   * A parameter describe that fails inside an open transaction (a re-keyed move's upsert, any
#     statement group after a chunk's first) is reported with its own SQLSTATE (in practice
#     42703) instead of the 25P02 the execute then gets, so the row is classified as drift and
#     arms the table's cool-down. 40001/XX000 from the describe are still retried.
#   * New value-free INFO lines (table, index, partition, offset, counts): a look-ahead
#     replacement ends a hold (was DEBUG); a revoked partition drops its hold; RESOLVED is logged
#     at the release; and at most one per offset commit counts the transactions Aurora DSQL asked
#     the task to retry, by SQLSTATE (40001 / XX000). Plus the WARN above (SQLSTATE, table,
#     partition, offset, the next wait). None carries a phrase the tool parses.
#   No config key, template or Start CDC change; the worker configuration, connector properties,
#   Debezium ZIPs and seeder Lambda are unchanged. G25 also uploads each artifact to a
#   content-addressed key (cdc-plugins/<sha256[:16]>/<name>) as one PutObject, so the next Deploy
#   CDC infrastructure registers exactly these bytes; a stack that registered the earlier v53
#   bytes (none did) would need Delete + Deploy CDC infrastructure.
# v54: a PostgreSQL `infinity` / `-infinity` date or timestamp. A timestamptz `infinity` -- the
#   usual `valid_to` DEFAULT of a temporal (SCD-2) table -- KILLED the sink task: Debezium sends it
#   as the string "infinity", OffsetDateTime.parse threw a DateTimeParseException, which is not a
#   DataException, so it escaped put()'s dead-letter path; every table the task served stopped,
#   and a restart replayed the same record. A timestamp `+infinity` was stored as the year 294247,
#   and `-infinity` and a date infinity were dead-lettered as out of range. The sink now maps the
#   Debezium PostgreSQL connector's own encodings (2.7.4, read from its PostgresValueConverter;
#   Aurora DSQL's CDC uses the same timestamp numbers) to Aurora DSQL `infinity` / `-infinity`:
#   the timestamptz strings, the timestamp epoch micros 9223372036825200000 /
#   -9223372036832400000 (or those / 1000 for a precision 0-3 column) and the date day counts
#   -2147472692 / -2147472691. Full Load already wrote them so (it reads date/time as text). And
#   any RuntimeException a value's conversion throws is now a DataException naming the column, so
#   one value costs its own record (dead-lettered), never the task. MySQL is untouched: nothing it
#   emits comes near those values (its range is years 1000-9999). No config key, template or Start
#   CDC change; a stack that registered v53 needs Delete + Deploy CDC infrastructure to get it.
#   v54, rebuilt in place (still unreleased) with two more value paths:
#   * a PostgreSQL point is written as its own text, (x,y) with float8out's spelling -- its
#     Aurora DSQL column is text and Full Load writes point_out's text there, while the sink
#     bound the Debezium Point's WKB bytes (the MySQL spatial path, kept for MySQL);
#   * a MySQL TIME outside a day (a duration, -838:59:59..838:59:59) is bound as an interval
#     instead of the raw microseconds: a column remapped to interval stores it, and a time
#     column refuses it by name (ValueFit Rule.DURATION, a VALUE_DOES_NOT_FIT dead letter)
#     where the bind error used to read as "the column's type changed at the source".
#     Exactly 24:00:00 is bound as time's own upper bound;
#   * a PostgreSQL date infinity read by a Debezium SNAPSHOT (JDBC) is mapped too: pgjdbc's
#     infinity Date, whose epoch day Debezium wraps to int (-622191234 / -625821272, a day
#     apart by the worker's time zone) -- the streaming sentinels alone left those rows
#     dead-lettered as dates far below PostgreSQL's range;
#   * a duration bound as an interval into a time column is refused at bind time (22008,
#     naming the column) when the value-fit guard could not read the column types: PostgreSQL's
#     assignment cast interval -> time kept only the time of day (30:00:00 landed as 06:00:00);
#   * float8out's shortest digits at a power of two (2^-24 is 5.960464477539063e-08): the
#     half-ulp interval is asymmetric there, and only the nearest candidate was tried, so a
#     CDC-written point (or float8[]) differed from Full Load's text;
#   * a whole decimal bound into an integer parameter is bound as a long: the key of a numeric
#     column made a bigint identity (a PostgreSQL numeric(12,0) serial) arrives as a decimal,
#     and as NUMERIC `"id" = ?` became `"id"::numeric = $1`, which the primary key cannot
#     serve -- every DELETE (and move) scanned the table;
#   * (G126) a JSON value -- MySQL JSON, PostgreSQL json/jsonb, an array rendered as jsonb; any
#     PGobject, and any CharSequence -- counts its UTF-8 text against the 8 MiB chunk budget. It
#     counted as a 16-byte scalar, so one fetch of ~100 KiB documents formed one chunk and one
#     rewritten statement past Aurora DSQL's 10 MiB message limit (08P01, a connection error),
#     and Connect redelivered that batch forever; smaller documents could push a 3000-row chunk
#     past the 10 MiB transaction limit (54000, replayed one row per transaction). The 1 MiB
#     per-value guard (oversizedColumn) is unchanged: for text and JSON that limit is on the
#     compressed size;
#   * (G126) a timestamp is bound as a java.time LocalDateTime / OffsetDateTime at UTC, not a
#     java.sql.Timestamp, which pgjdbc renders in the Julian calendar before 1582-10-15: every
#     MySQL DATETIME or PostgreSQL timestamp / timestamptz before that day landed days off
#     (1000-01-01 as 0999-12-27, 0001-01-01 as 0001-01-03), and on a key column the update
#     inserted a second row and the delete matched nothing. The template's MySQL source now
#     sets enable.time.adjuster=false too (Debezium read a year 0-99 as 2000-2069 / 1970-1999),
#     which the next Start CDC applies (it recreates the source connector);
#   * (G126) a failure to OPEN the connection -- the IAM token refused (28xxx), too many open
#     connections (53300), the connection rate (53400), a token the AWS SDK could not sign
#     (08001) -- is transient, and the next connect signs a new token: classified like a
#     statement's failure, it dead-lettered every row while it lasted, and a token that could
#     not be signed killed the task;
#   * (G133) a date is bound as a java.time LocalDate, not a java.sql.Date, which pgjdbc renders
#     through a GregorianCalendar whose switch from the Julian calendar skips 1582-10-05 ..
#     1582-10-14: a MySQL DATE or PostgreSQL date in those ten days landed ten days later
#     (1582-10-10 as 1582-10-20), and on a key column the update inserted a second row and the
#     delete matched nothing. pgjdbc sends a LocalDate before 4713-01-01 BC as -infinity, so a
#     PostgreSQL date before then (its dates start at 4714-11-24 BC) is bound as its own text.
# v55 (A7): the sink ZIP's CONTENT changed --
#   * a value sent for a column the target GENERATES (SQLSTATE 428C9, the GENERATED_COLUMN drift
#     kind the control plane already reports) starts the table's drift cool-down, like a column
#     the target lacks: Aurora DSQL rejects every insert and update of such a table, and each
#     change batch holding one of its rows paid a failed batch, a rollback and a
#     one-row-per-transaction replay of the whole batch, every other table's rows included. Now
#     only that table's later changes go one per transaction while the other tables keep
#     batching, until one of its inserts or updates applies, or 60 s after its last rejection.
#     Which rows are dead-lettered, and with what reason, is unchanged;
#   * the 1 MiB per-value guard (oversizedColumn) is unchanged and now shares the chunk byte
#     budget's sizer: before any write it refuses a text value whose UTF-8 bytes pass 1 MiB and a
#     bytea over 1 MiB, never a json / jsonb value or a PostgreSQL array rendered as jsonb.
#     Aurora DSQL compresses json and jsonb, and its "Supported data types" page says their
#     1 MiB limit applies to the COMPRESSED size, so a larger document that compresses below it
#     is stored -- as Full Load stores it -- and a real rejection (54000) dead-letters that one
#     row; refusing them in the sink would have dead-lettered, on CDC only, documents Full Load
#     loads. For text the page does not say the limit binds the compressed size, so the guard
#     keeps the raw reading;
#   * the WARN logged when the CDC monitor metrics cannot be emitted names the metrics the sink
#     emits (InsertsApplied / UpdatesApplied / DeletesApplied / ReplicationLagMs) instead of the
#     retired net-rows metric, and a dead letter's SQL template is rendered by the mapping that
#     builds the statement (the same text for every row that can be dead-lettered).
#   No config key, template or Start CDC change; the worker configuration, connector properties,
#   Debezium ZIPs and seeder Lambda are unchanged (the bump renames only the CustomPlugins and the
#   worker configurations). Bumped because the ZIP changed; a live cdc-stack needs Delete +
#   Deploy CDC infrastructure to pick up v55 (Start CDC does not re-register the plugin), which
#   also drops the stream position (MySQL re-reads from the watermark; the PostgreSQL slot is
#   recreated).
# v56 (T1): the sink ZIP's CONTENT changed --
#   * the 1 MiB per-value guard (oversizedColumn) refuses only a bytea value before any write; a
#     text value is sent and Aurora DSQL decides, as for json / jsonb and as in Full Load. Aurora
#     DSQL limits text by its STORED size, after its compression, so a text value over 1 MiB that
#     compresses below it is stored: v55 and every earlier sink dead-lettered it, on CDC only,
#     while Full Load loaded it. Measured live (2026-11-07, a scratch schema on a test cluster,
#     with the incompressible control v40's lesson asks for): random base64 text accepted at
#     0.95 MiB and refused at 1.05 MiB ("54000 datatype limit greater than 1048576 bytes not
#     supported for text"); "x" * 8 MiB stored in 32,915 bytes; JSON-shaped text of 1.5 MiB
#     stored in 807,991 bytes and refused at 3 MiB; random-word prose of 1.5 MiB refused (the
#     compressor is weaker than zlib); json / jsonb 1.5 MiB stored, 3 MiB refused; bytea refused
#     at 1.05 MiB of random bytes and at 1.5 MiB of zero bytes (its RAW size binds). The same on
#     a multi-row INSERT ... ON CONFLICT DO UPDATE (insert and conflict update) and a plain
#     UPDATE. The "Supported data types" page documents the compressed size for json / jsonb and
#     compression for text without saying which size binds text, hence the measurement. A text
#     value Aurora DSQL refuses now costs its chunk a failed batch and a one-row replay, as a
#     refused json value always did; the chunk byte budget still counts raw bytes;
#   * a row Aurora DSQL refuses over that limit (its 54000 names only the TYPE) is dead-lettered
#     with the column named in the guard's format -- "Value for column '<c>' (<type>, <n> bytes
#     sent) exceeds DSQL's 1048576-byte limit as stored. ..." -- when exactly one value of the
#     row has that type and over 1 MiB of bytes, else with none, so the in-app recovery can
#     pre-tick it. The control plane classifies such a 54000 as OVERSIZED_VALUE for every sink
#     version (core/cdc_dlq.py), so with v55 the recovery card, the dead-letter gate and Cut over
#     offer the remedy too, only with no column pre-ticked.
#   No config key, template or Start CDC change; the worker configuration, connector properties,
#   Debezium ZIPs and seeder Lambda are unchanged (the bump renames only the CustomPlugins and the
#   worker configurations). Bumped because the ZIP changed; a live cdc-stack needs Delete +
#   Deploy CDC infrastructure to pick up v56 (Start CDC does not re-register the plugin), which
#   also drops the stream position (MySQL re-reads from the watermark; the PostgreSQL slot is
#   recreated).
# v57 (dotted table names): the sink ZIP's and the seeder Lambda ZIP's CONTENT changed --
#   * the sink reads a qualified table name at its FIRST '.' (DsqlDialect.quoteQualified,
#     ValueFit.catalogKey), the rule every other step already uses: MySQL `shop`.`orders.v2` is
#     written to "shop"."orders.v2". v56 and every earlier sink split it at every '.', so each
#     write went to "shop"."orders"."v2" and was rejected, and the value-fit guard and the
#     re-keyed source-key index failed open for such a name; they now read ("shop",
#     "orders.v2"). A change whose resolved database or schema name holds a '.' (which no step
#     supports: Evaluation's DOTTED_SCHEMA_NAME), or one with no source.table, is dead-lettered
#     instead of written to a table read from a split name: resolveTable no longer takes the
#     topic, so the sink never guesses a table from it. A PostgreSQL change resolves to its
#     schema, so a '.' inside a PostgreSQL DATABASE name applies normally;
#   * every Debezium tombstone is skipped (put, and before parsing in the look-ahead and the
#     held tail, so one never replaces a held change). A tombstone was the only record whose
#     table came from the topic (its last two segments): the tombstone of PostgreSQL
#     app."app.orders" (topic dsqlcdc.app.app.orders) ran DELETE FROM "app"."orders", a row of
#     another table. Nothing is lost: the op=d before it carries the same record key and is the
#     delete (both source connectors set skipped.operations none), the data topics are never
#     compacted (only the offsets topic is), and a re-keyed table already skipped its tombstones
#     (G15). One DELETE per source delete, where a plain table ran a second, idempotent one;
#     DeletesApplied is unchanged (v41 already left the tombstone uncounted), and no dead letter
#     reads "d (tombstone)" any more;
#   * the seeder Lambda names a topic Kafka refused (InvalidTopicError, errno 17: a name Kafka
#     does not allow, or one that differs from a topic already on the cluster only in a '.'
#     against a '_') in its FAILED response's Reason, which Start CDC shows in its activity log.
#     Any other failure keeps the default Reason, the log-stream pointer (Property 7). Only
#     seeder.py changed inside the ZIP (kafka-python 3.0.10 kept).
#   No config key, template property or Start CDC change (the template's comments only); the
#   worker configuration, connector properties, Debezium ZIPs and the sink's version() string
#   are unchanged (the bump renames only the CustomPlugins and the worker configurations). A
#   stack on v57 or later (core.cdc.plugin_reads_dotted_tables, DOTTED_TABLE_MIN_PLUGIN_VERSION)
#   streams a table whose table name holds a '.', and Start CDC writes its TableIncludeList
#   entry escaped (table_include_entry), so it matches only that table id; on a stack deployed
#   with v56 or earlier, Start CDC and Retry CDC refuse such a table, naming that plugin. Still
#   refused on every plugin: a '.'/'_' pair, a Kafka-illegal character, a '.' inside a
#   database or schema name. Streaming both tables of a '.'/'_' pair is deferred: since v57
#   reads no table from a topic, it needs only source-side topic naming on new stacks plus an
#   app-side topic-to-table map. Bumped because the ZIPs changed; a live cdc-stack needs
#   Delete + Deploy CDC infrastructure to pick up v57 (Start CDC does not re-register the
#   plugin, and the seeder Lambda's key is set only at Deploy), which also drops the stream
#   position (MySQL re-reads from the watermark; the PostgreSQL slot is recreated).
# v58 (network-address types): the sink ZIP's CONTENT changed --
#   * a string for an inet, cidr, macaddr or macaddr8 column is bound untyped
#     (setObject(i, s, Types.OTHER)), so Aurora DSQL parses it as the column's type, as it
#     parses the text Full Load sends. Since 0.1.592 Schema Conversion keeps these four
#     PostgreSQL types as themselves (earlier versions made them text). The PostgreSQL source
#     connector does not propagate source column types, so Debezium sends their values as plain
#     strings, which pgjdbc binds as varchar: v57 and every earlier sink had each insert and
#     update of such a column rejected (42804) and each delete keyed on one (42883), every row
#     dead-lettered under a TYPE_CHANGE drift banner (core/cdc.py classifies both so). The sink
#     reads which columns have one of these types from the per-table catalog read it already
#     makes for the value-fit guard (ValueFit.CATALOG_SQL; a new kind, ValueFit.Kind.UNTYPED_TEXT,
#     that the guard never refuses), now for a delete's table too, in the put's pre-write pass,
#     so no catalog read runs inside a chunk transaction; each event keeps the set its put read
#     (DsqlSinkTask.Applicable.untyped), so a one-row replay, a held change's try and a move's
#     delete bind the same way. A text column (the type earlier versions gave these columns), a
#     MySQL table, and a table whose column types cannot be read bind exactly as before (the
#     last keeps Aurora DSQL's 42804 dead letter naming the column, and its one WARN per table,
#     DsqlSinkTask.TARGET_TYPES_WARN, says both uses of the read are off and when it is read
#     again: on the next put after 60 s, or after a rejection that drops the entry). A table
#     seen only through deletes now costs the same bounded information_schema read per table
#     per 10 minutes as any other. A type mismatch (42804 / 42883) now drops the table's cached types, as a
#     missing column, table or schema (42703 / 42P01 / 3F000) already did: the cached types
#     decide the bind, so a column that became inet after a read (a Fix target schema ADD
#     COLUMN applied while a put was in flight, or a table recreated between two puts) is read
#     again on the next put instead of binding as varchar, and dead-lettering its rows, until
#     the 10-minute expiry. A NULL, and an array of these types (jsonb on the target), are
#     unchanged.
#   No config key, template property or Start CDC change; the worker configuration, connector
#   properties, Debezium ZIPs, seeder Lambda and the sink's version() string are unchanged (the
#   bump renames only the CustomPlugins and the worker configurations). Bumped because the ZIP
#   changed; a live cdc-stack needs Delete + Deploy CDC infrastructure to pick up v58 (Start CDC
#   does not re-register the plugin), which also drops the stream position (MySQL re-reads from
#   the watermark; the PostgreSQL slot is recreated). Only a stack that streams a native network
#   column needs it: a MySQL migration, or a PostgreSQL table whose network columns are text on
#   the target, streams the same on any plugin.
# v59 (the column a 22001 / 22003 refused): the sink ZIP's CONTENT changed --
#   * a row Aurora DSQL refuses with 22003 ("numeric field overflow", "integer out of range")
#     or 22001 ("value too long for type character varying(n)"), messages that name no column
#     (and, with two such values in a row, report only the first), is dead-lettered with each
#     column that cannot hold its value (the first six: the banner's own cap, which also keeps
#     " | pk:" inside the 2,000 characters the control plane keeps) named right after the
#     server's message and before " | pk:", in the Full Load's note format (core/value_range.py
#     unfit_column_note: [column: "amount" numeric(18,6)]), which
#     core/cdc_dlq.value_fit_columns_from_reason reads so the schema-drift banner lists the
#     column and its type. The rules are a Java port of core/value_range.py (ValueRange; the
#     shared verdict table is tests/fixtures/value_range_contract.tsv). The column types come
#     from a new information_schema.columns read (ValueRange.CATALOG_SQL, with
#     character_maximum_length) that runs only on that dead-letter path, after the row's
#     rollback: once per table per 30 s (a table recreated wider is not named with its old
#     type), in one attempt that fails open (no note; never retried, never a redelivery). A
#     note-shaped server message is defused first, as the Full Load does. A delete, any other
#     SQLSTATE and a named column whose name holds a '|' get no note.
#   No config key, template property or Start CDC change; the steady-state write path, the
#   value-fit read (ValueFit.CATALOG_SQL), the worker configuration, connector properties,
#   Debezium ZIPs, seeder Lambda and the sink's version() string are unchanged (the bump renames
#   only the CustomPlugins and the worker configurations). Only the text of a 22001 / 22003
#   dead letter changes, so a stack deployed with v58 streams the same, and the CDC step's
#   older-plugin notice is info-tone for it (core.cdc SINK_PLUGIN_BUMPS, v59's row).
#   Bumped because the ZIP changed; picking up v59 is optional and needs Delete + Deploy CDC
#   infrastructure (Start CDC does not re-register the plugin), which also restarts the stream
#   from its start point (MySQL re-reads from the watermark; the PostgreSQL slot is recreated).
# v60 (inet held as text, both kinds of unfit value, names over 63 bytes): the sink ZIP's
#   CONTENT changed --
#   * PostgreSQL: a value and a key of a column whose source type is inet are written with the
#     netmask PostgreSQL's cast to text gives a single host (1.2.3.4/32, ::1/128), as Full Load
#     writes them, so a text key finds the row Full Load wrote (it inserted a second copy and
#     deleted nothing). The sink knows such a column by the source type parameter the stack's
#     PostgreSQL source now sends for inet alone (cdc-stack.yaml
#     datatype.propagate.source.type); without it, and from MySQL, values bind as before. An
#     inet column on the target stores the same value either way.
#   * the note on a 22001 / 22003 dead letter names every column that cannot hold its value,
#     of either kind, still the first six: Aurora DSQL reports only the first it meets.
#   * a database, table or column name over 63 bytes is looked up in the catalog as Aurora DSQL
#     stores it (ValueRange.storedName): pgjdbc sends a bound name whole, so the value-fit
#     check, the untyped bind and the source-key index read found nothing. Start CDC still
#     refuses such a table.
#   No config key or Start CDC change; the worker configuration, Debezium ZIPs, seeder Lambda and
#   the sink's version() string are unchanged. A MySQL stack on v58 or v59 streams the same, so
#   the older-plugin notice stays info-tone for it and warns a PostgreSQL one (core.cdc
#   POSTGRES_WRITE_BUMPS). Bumped because the ZIP changed; picking up v60 needs Delete + Deploy
#   CDC infrastructure (Start CDC does not re-register the plugin), which also restarts the
#   stream from its start point (MySQL re-reads from the watermark; the PostgreSQL slot is
#   recreated). A table with an inet key held as text that an older plugin's CDC wrote to is
#   reloaded (Drop & reload) first: its rows hold 1.2.3.4, which v60 does not look for.
# v61 (a value written by its column's type): the sink ZIP's CONTENT changed --
#   * a string for a column that is not text, varchar or char is bound untyped, as v58 did for a
#     network address, so Aurora DSQL parses it: a source text column whose type Schema
#     Conversion was told to make uuid, json, jsonb, date, time, timestamp, interval, boolean,
#     an integer or numeric streams (v60 bound varchar: 42804 on every insert and update, 42883
#     on a delete by such a key). Text for a numeric column with more decimal places than it
#     keeps is refused (VALUE_DOES_NOT_FIT) instead of rounded, as a number is.
#   * a delete by a text, varchar or char key sends the text Aurora DSQL stores for a time, a
#     number, a date, a uuid, a boolean or bytes (v60 sent its own type: 42883).
#   * MySQL: a TIMESTAMP or a BIT(1) held as text is written, and looked up as a key, as the text
#     Full Load writes, '2024-01-02 03:04:05' and '1' (v60 wrote '...+00' and 'true').
#   * MySQL: a YEAR of 0000 is written as 0, as Full Load writes it (v60 wrote the binlog
#     reader's 1900, a year MySQL's YEAR cannot hold).
#   * PostgreSQL: a geometry or geography held as text is written as the hexadecimal EWKB Full
#     Load writes, in upper case (v60 wrote bytea's text).
#   * PostgreSQL: an unchanged large integer[], bigint[], date[], uuid[], text[] or json[] and an
#     unchanged large hstore keep the stored value: Debezium's placeholder for each is
#     recognised (v60 wrote it).
#   * the JDBC connection verifies Aurora DSQL's certificate and host name against the JVM's own
#     CA certificates (sslmode=verify-full with DefaultJavaSSLFactory; v60 only encrypted).
#   No config key, template property or Start CDC change; the worker configuration, Debezium
#   ZIPs, seeder Lambda and the sink's version() string are unchanged. The Data Migration step
#   names the columns an older plugin cannot write (core.cdc edited_type_warning); a warning,
#   never a hold. Bumped because the ZIP changed; picking up v61 needs Delete + Deploy CDC
#   infrastructure (Start CDC does not re-register the plugin), which also restarts the stream
#   from its start point (MySQL re-reads from the watermark; the PostgreSQL slot is recreated).
# v62 (a value written as Full Load writes it, and a driver failure survived): the sink ZIP's
#   CONTENT changed --
#   * an unchecked exception of the PostgreSQL driver, from a statement, a rollback or the
#     liveness check, drops the connection and dead-letters at most the row that causes it (v61
#     let it end the task: a refused row with text for a bytea column made pgjdbc fail in
#     Connection.isValid, and every table of the task stopped with no dead letter).
#   * text for a bytea column is decoded by the sink and sent as bytes; text that is not valid
#     bytea input is dead-lettered with the column and the reason.
#   * MySQL: an ENUM or SET label with a comma, a backslash or a line break is the label itself
#     (v61 wrote Debezium's escaped spelling: an ENUM row failed its CHECK). Not a label with a
#     backslash from an ALTER TABLE in a NO_BACKSLASH_ESCAPES session while CDC runs: it is
#     stored changed until the source connector reads the table's definition again.
#   * MySQL: a JSON document has MySQL's spaces, and a double with a fraction its shortest digits
#     (v61 wrote its binary digits, and no spaces). A DECIMAL is left alone. Still not MySQL's
#     text: a BINARY or BIT value, a date or time whose fraction ends in a zero, a whole double,
#     a double from 10,000,000 up with fewer than 16 decimals, the case of an escaped control
#     character.
#   * PostgreSQL: a column whose name has a character outside ASCII is written (v61 sent the name
#     as Debezium misreads it: 42703 for every insert and update). Not one of the primary key,
#     which the record key then does not have (core.prerequisites_postgres check_column_names).
#   * a real, double precision, FLOAT or DOUBLE for a numeric column is its shortest decimal (v61
#     let Aurora DSQL cut it to 6 or 15 digits), and a boolean or BIT(1) for a numeric, real or
#     double precision column is 1 or 0 (v61: 42804).
#   * a delete finds the row of a real or FLOAT key held as text (v61 dead-lettered it: 42883).
#   * MySQL: a BINARY or VARBINARY value of 16 bytes for a uuid column is the uuid that holds
#     those bytes in that order, for keys, deletes and the row before an update too (v61:
#     42804). Another length is dead-lettered with the column and the reason.
#   * PostgreSQL: an hstore in a character column is hstore's own text, a bit(1) in one is 0 or 1,
#     and a char(n) in a text or varchar column has no padding, for keys too. The stack's
#     PostgreSQL source sends the source type of these columns as it does for inet
#     (datatype.propagate.source.type); without it they are written as before. A bit(n) in an
#     integer column is the number its bits mean, and an array inside an array of text is
#     dead-lettered (v61 wrote the name of a Java object).
#   No config key or Start CDC change; the worker configuration, Debezium ZIPs, seeder Lambda and
#   the sink's version() string are unchanged. A v61 sink ignores the source types it does not
#   know. The Data Migration step names what a stack on an older plugin writes differently
#   (core.prerequisites_postgres altered_columns_of) and a binary column it cannot write into a
#   uuid (core.cdc edited_type_warning). Bumped because the ZIP changed; picking up v62 needs
#   Delete + Deploy CDC infrastructure (Start CDC does not re-register the plugin), which also
#   restarts the stream from its start point (MySQL re-reads from the watermark; the PostgreSQL
#   slot is recreated).
# v63 (a value in the source database's own text): the sink ZIP's CONTENT changed, and both
#   Debezium ZIPs hold one more jar, the source value converter (connectors/source-converters)
#   --
#   * MySQL: a JSON column is sent as MySQL's own text. v62 made it from the binary form in the
#     binlog: an unsigned 32-bit integer from 2,147,483,648 up was stored as a negative number,
#     and a document over 64 KB with an unsigned integer that SQL had put in was dead-lettered.
#     Dates, times, BINARY and BIT values and some doubles had another form.
#   * PostgreSQL: a bit varying held as text keeps its length (v62 padded it to whole bytes,
#     and dead-lettered every row of a column without a length), and a numeric without a
#     precision held as text keeps its last zeros and NaN. An array held as text is PostgreSQL's
#     own text (v62 wrote JSON or NULL, or dead-lettered the row), also when an UPDATE leaves a
#     large one unchanged, and money is $1,234.50 when the source prints it that way. A domain
#     over bit(1), char(n), inet or hstore held as text is written as the type itself is.
#   * PostgreSQL: an interval from 00:00:00 to 24:00:00 for a time column is that time (v62
#     dead-lettered every one). Any other is dead-lettered, as Full Load quarantines it.
#   * a key column changed in Schema Conversion to a type that keeps less of the value (a
#     timestamp in a date column, a double in a numeric(12,2)) finds its row for a DELETE and a
#     change of the key. Both leave a row that another source row has written since: an UPDATE
#     that moves many rows can give two of them one key for a while. The sink remembers the
#     last writer of 1,000,000 such keys in memory, for all such tables of a task together. After
#     a start it reads them back from Kafka, at the first delete, change of a key or key that
#     loses something. Deploy gives the topic of such a table one partition, and Start CDC
#     refuses a stack that gives it more (core.key_rounding).
#   * a large value that an UPDATE of a PostgreSQL row left unchanged is read again also by a
#     primary key whose name or type name needs quotes ("orderId", "order").
#   * a delete finds the row of a PostgreSQL jsonb key held as text (v62 dead-lettered it: 42883).
#   The converter runs only when Start CDC sets the template parameter SourceValueConverter,
#   which it does for a stack whose PluginVersion is v63 or later (core.cdc choose_source_text):
#   an older stack keeps its source configuration. SourceTextColumns names the PostgreSQL
#   columns it sends as text. With the converter, the PostgreSQL source connector also has
#   ReselectTextColumns, which reads a large unchanged array again as text, and
#   driver.binaryTransfer false, without which the driver makes another text of some arrays.
#   The worker configuration, seeder Lambda and the sink's version() string are unchanged. A
#   stack on an older plugin is told by the Data Migration step (core.prerequisites_postgres
#   altered_columns_of). Bumped because the ZIPs changed; the one
#   PluginVersion names both source plugins and the sink. Picking up v63 needs Delete + Deploy
#   CDC infrastructure (Start CDC does not re-register the plugins), which also restarts the
#   stream from its start point (MySQL re-reads from the watermark; the PostgreSQL slot is
#   recreated). A table with a bit varying, numeric, array or money key held as text that an
#   older plugin's CDC wrote to is reloaded (Drop & reload) first.
# v64 (a newer driver in the PostgreSQL source plugin): debezium-postgres-plugin.zip's CONTENT
#   changed --
#   * PostgreSQL JDBC driver 42.6.1 -> 42.7.15. 42.6.1 lets a source server ask for any amount of
#     work at the login (CVE-2026-42198): the source connector then hangs with a busy CPU.
#   * Debezium 2.7.4, which was made for driver 42.6, is changed for it
#     (connectors/source-converters/patch_postgres_plugin.py): the driver does not confirm a
#     position to the source by itself, which could lose a committed row after a worker failure;
#     the driver's name of the database is left out of a table's name, as before; and the
#     connection still asks for float values in full.
#   * 42.6.1 put the INCLUDE columns of a primary key into the record key, so each insert and
#     update of such a table was dead-lettered, and a delete could match no row. 42.7.15 does not
#     (core.cdc INCLUDE_KEY_MIN_PLUGIN_VERSION).
#   * five faults of Debezium that stopped CDC for every table are repaired in the same script: a
#     source with bytea_output=escape, whose changed bytea values were also stored wrong; two
#     tables whose names match as a LIKE pattern (t_1 and t11); a timetz whose offset has seconds;
#     a domain over an enum in the database; and a NULL in an array of an enum, which arrived as
#     NULL when the column allows it.
#   The MySQL ZIP, the sink ZIP, the seeder Lambda, the worker configuration and the template are
#   unchanged, so a MySQL stack on v63 misses nothing and gets no notice. Picking up v64 needs
#   Delete + Deploy CDC infrastructure (Start CDC does not re-register the plugins), which also
#   restarts the stream from its start point (the PostgreSQL slot is recreated).
# v65 (the connectors prepare Kafka themselves): all three ZIPs' CONTENT changed --
#   * the source and the sink connectors create the CDC topics before their first task starts,
#     each with its partitions and message size (prepare.topics.*), so nothing else in the VPC
#     has to do it: the stack has no Lambda any more, and is deleted in minutes.
#   * the MySQL source connector starts at the position in its configuration
#     (start.position.*) unless Kafka holds one of it that is at or past it. It decides at
#     every start of its task, so a restart before its first stored position loses nothing.
#   * it streams from MySQL 8.4 with gtid_mode=ON (Debezium 2.7.4 reads the position there with a
#     statement that 8.4 no longer has).
#   * both source connectors try again for 30 minutes when the source is away as their task starts,
#     such as during a reboot or failover, instead of stopping for good at the first try.
#   * the PostgreSQL source connector stops when its replication slot is gone. Debezium makes a
#     new slot there and streams on, without the changes in between.
#   The first two need the template of the same version, whose source connectors are the classes
#   dev.dsqlmigrator.source.*. A stack deployed earlier keeps its own template and plugins
#   (core.cdc cdc_stack_is_older). The sink writes every change as v64 does.
# v66 (topic retention): all three ZIPs' CONTENT changed --
#   * a connector creates the CDC topics with the settings of prepare.topics.config.*, with which
#     the template keeps a change for 30 days and without a limit by size. MSK Serverless
#     otherwise deletes it after 7 days, or above 250 GiB in a partition, although the sink has
#     not applied it. Older plugins ignore the property, and topics that exist keep theirs.
#   The connectors read, order and write every change as v65 does.
# Every bump also adds its row to core.cdc SINK_PLUGIN_BUMPS: whether a stack deployed with the
# version before writes every change the same, and what it misses then, which decides the CDC
# step's older-plugin notice. A test fails until it does.
# A stack of v65 or later gets a bump from Stop CDC + Start CDC (core.cdc
# plugins_update_in_place): the new sink then reads what the earlier source connector left in the
# topics, and the new source connector its stored position. A bump that cannot must refuse that.
PLUGIN_VERSION = "v66"


class S3ProvisionError(RuntimeError):
    """A bucket-ensure or plugin-upload step failed."""


@dataclass(frozen=True)
class PluginUploadResult:
    """Where the plugin artifacts ended up, for the cdc-stack parameters.

    Each key is the content-addressed key the artifact was uploaded to (or found at),
    ``cdc-plugins/<sha256[:16]>/<name>``; ``""`` for an artifact this engine does not use.
    """

    bucket_name: str
    bucket_arn: str
    debezium_key: str
    debezium_pg_key: str
    dsql_sink_key: str
    plugin_version: str


def build_s3_client(
    aws_profile: Optional[str], region: Optional[str]
) -> BotoSessionLike:
    """Build an S3 client from the shared session (honoring the global profile)."""
    return build_session(aws_profile).client("s3", region_name=region)


def build_sts_client(
    aws_profile: Optional[str], region: Optional[str]
) -> BotoSessionLike:
    """Build an STS client from the shared session (honoring the global profile)."""
    return build_session(aws_profile).client("sts", region_name=region)


def get_account_id(sts_client: BotoSessionLike) -> str:
    """Return the caller's AWS account id via ``sts:GetCallerIdentity``: the account in the
    managed bucket's name AND the owner every request to the bucket asserts.
    :class:`S3ProvisionError` when it cannot be read (the bucket is then not used at all)."""
    try:
        return caller_account_id(sts_client)
    except BucketOwnershipError as exc:
        raise S3ProvisionError(str(exc)) from exc


#: Regions with no S3 account regional namespace (Amazon S3 documentation): the managed
#: bucket keeps its earlier, global-namespace name there.
NO_ACCOUNT_REGIONAL_NAMESPACE = frozenset({"me-south-1", "me-central-1"})


def earlier_plugin_bucket_name(account_id: str, region: str) -> str:
    """The managed bucket's EARLIER name, in S3's global namespace (every version before the
    account regional namespace used it, and the ECS Fargate app template still sets it for the
    job and session state).

    Predictable from the account ID and Region, so the name says nothing about who owns the
    bucket: every request to it goes through an
    :class:`~dsql_migrator.core.s3_ownership.OwnedBucket` bound to the caller's own account."""
    return f"mysql-dsql-migrator-plugins-{account_id}-{region}"


def regional_plugin_bucket_name(account_id: str, region: str) -> str:
    """The managed bucket's name in this account's S3 account regional namespace (the earlier
    name plus ``-an``): only this account can create a bucket by this name."""
    return f"{earlier_plugin_bucket_name(account_id, region)}-an"


def _allow_regional(regional: str) -> str:
    """What lets this identity use the managed bucket's ``-an`` name ``regional``."""
    return (
        f"Allow this identity s3:CreateBucket on '{regional}' for a request whose "
        "s3:x-amz-bucket-namespace is account-regional (the tool creates it in this account's "
        "S3 account regional namespace), and s3:ListBucket on it; check SCPs and permissions "
        "boundaries too. On ECS Fargate or EC2, the app stack template of this version grants "
        "both: update the app stack with it."
    )


def managed_bucket_remedy(name: str, owner: str, region: str) -> Optional[Remedy]:
    """What a refusal of ``name`` tells the operator when it is the managed bucket's earlier
    name for ``owner`` and ``region``; ``None`` (the default remedy) for any other name.

    In a Region with no S3 account regional namespace the tool has no other name for its
    bucket, so the fix is on the bucket's side. Elsewhere the tool used that name only because
    a bucket by it was this account's: on its next attempt it checks its managed bucket again
    and, while the earlier-named one is refused, uses the ``-an`` name, which no other account
    can hold (:func:`managed_bucket_name`). That move needs this identity to be allowed the
    ``-an`` name: when the choice that kept the earlier name found it was not
    (:data:`_REGIONAL_REFUSED`), the refusal says to allow it first, since a retry alone
    would only refuse both names."""
    if name != earlier_plugin_bucket_name(owner, region):
        return None
    if region in NO_ACCOUNT_REGIONAL_NAMESPACE:
        return Remedy(
            f"{region} has no S3 account regional namespace, so the tool has no other name "
            f"for this bucket there. {DELETE_OR_SUPPORT}"
        )
    regional = regional_plugin_bucket_name(owner, region)
    # Read without the lock (a dict lookup), as _still_usable calls this while holding it.
    refused = _REGIONAL_REFUSED.get((owner, region))
    if refused is not None:
        return Remedy(
            f"This identity may not use '{regional}', the tool's bucket name in this "
            "account's S3 account regional namespace, where only this account can create a "
            f"bucket (S3 answered: {refused}), so retrying alone does not move the tool off "
            f"this bucket. {_allow_regional(regional)} Then retry (the job and session state "
            "retry at their next save): while this bucket is refused, the tool moves to "
            f"'{regional}' (nothing in this bucket is copied there)."
        )
    return Remedy(
        "Retry (the job and session state retry at their next save): the tool then checks "
        "its managed bucket again and, while this bucket is refused, moves to "
        f"'{regional}' in this account's S3 account regional namespace, where only this "
        "account can create a bucket (nothing in this bucket is copied there)."
    )


# The managed bucket's earlier name while its refusal is part of the one that names both of
# the managed bucket's names (_no_managed_bucket_message), which says what to do.
_EMBEDDED_REMEDY = Remedy("")


# The managed bucket chosen for each (account, Region) in this process: chosen once, so every
# part of the tool (Deploy CDC infrastructure, Start and Retry CDC, the ECS Fargate state
# stores) uses the same one, and chosen again only when an earlier-named bucket it chose stops
# answering as this account's (_still_usable).
_MANAGED_BUCKETS: dict[tuple[str, str], str] = {}
_MANAGED_LOCK = threading.Lock()
# For each (account, Region) whose last choice kept the earlier-named bucket although this
# identity may not use the -an name (its HeadBucket answered 403, or its CreateBucket was
# denied: an app stack template older than this version grants only the earlier name, an SCP,
# a permissions boundary), S3's answer about the -an name: a refusal of the earlier-named
# bucket then says to allow the -an name first (managed_bucket_remedy). Set and cleared with
# each choice, under _MANAGED_LOCK.
_REGIONAL_REFUSED: dict[tuple[str, str], str] = {}


def managed_bucket_name(
    s3_client: BotoSessionLike,
    account_id: str,
    region: str,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> str:
    """The tool's managed bucket in ``account_id`` and ``region``: it exists, and an
    owner-checked request has just shown it to be this account's.

    Chosen once per process for each account and Region (every request owner-checked):

    1. A Region in :data:`NO_ACCOUNT_REGIONAL_NAMESPACE`: the earlier name, ensured as before
       (created when absent; another account's is refused).
    2. HeadBucket the regional name (:func:`regional_plugin_bucket_name`): 200 uses it. A 403
       means this identity may not use it (an app stack template older than this version
       grants only the earlier name).
    3. HeadBucket the earlier name (:func:`earlier_plugin_bucket_name`): 200 uses it, so an
       existing deployment keeps its bucket and the state in it (nothing is copied or moved).
       A 403 (another account may hold the name), or any other 4xx about the bucket
       (:func:`_earlier_answer`), is never used.
    4. Otherwise create the regional name in this account's regional namespace and use it.
       Only when that CreateBucket is denied (or step 2 was a 403) and step 3 found no bucket
       is the earlier name created instead, as before. Anything else is refused
       (:class:`~dsql_migrator.core.s3_ownership.BucketOwnershipError`, naming both buckets).

    Later calls check the chosen bucket again: the regional bucket is created again if it is
    gone (only this account can); an earlier-named one that is gone or refused is never
    created again, the choice is made again instead. The first choice is recorded in the
    activity log, with why. Other errors (a network failure, throttling) propagate.
    """
    key = (account_id, region)
    chosen: Optional[tuple[str, str, ActivityStatus]] = None
    with _MANAGED_LOCK:
        name = _MANAGED_BUCKETS.get(key)
        if name is not None:
            name = _still_usable(s3_client, account_id, region, name, sleep)
        if name is None:
            chosen = _choose_managed_bucket(s3_client, account_id, region, sleep)
            name = _MANAGED_BUCKETS[key] = chosen[0]
    if chosen is not None:
        log_activity(
            ActivityCategory.SYSTEM, "S3 bucket in use", status=chosen[2], target=name,
            detail=chosen[1],
        )
    return name


def _still_usable(
    s3_client: Any, account_id: str, region: str, name: str, sleep: Callable[[float], None]
) -> Optional[str]:
    """``name``, the bucket chosen before, checked again owner-checked; ``None`` when an
    earlier-named bucket in a Region with the regional namespace is gone (404) or refused
    (403): it is never created again, the choice is made again. Caller holds the lock."""
    bucket = OwnedBucket(
        s3_client, name, account_id, remedy=managed_bucket_remedy(name, account_id, region)
    )
    if name == regional_plugin_bucket_name(account_id, region) or (
        region in NO_ACCOUNT_REGIONAL_NAMESPACE
    ):
        bucket.ensure(region, sleep=sleep)
        return name
    try:
        bucket.head()
    except Exception as exc:  # noqa: BLE001 - classified below
        if is_missing(exc) or is_access_denied(exc):
            return None
        raise
    return name


def _answer(bucket: OwnedBucket) -> Optional[BaseException]:
    """An owner-checked HeadBucket: ``None`` for a 200, the error for a 404 or a 403; any
    other error (a 400, a network failure) propagates."""
    try:
        bucket.head()
    except Exception as exc:  # noqa: BLE001 - classified below
        if is_missing(exc) or is_access_denied(exc):
            return exc
        raise
    return None


# 4xx answers about the request rather than the bucket: the caller's own credentials, a
# request that timed out (408) and throttling (429). S3 sends no error code on a HEAD, so the
# codes are seen only when a response carries one.
_REQUEST_STATUSES = frozenset({408, 429})
_REQUEST_CODES = frozenset(
    {"ExpiredToken", "InvalidToken", "TokenRefreshRequired", "RequestTimeout"}
)


def _earlier_answer(bucket: OwnedBucket) -> Optional[BaseException]:
    """:func:`_answer` for the earlier name, which another account can hold, so any other 4xx
    S3 answers its owner-checked HeadBucket with is an answer too: the bucket is not used, and
    not created, and the regional bucket can still be. S3 answers HeadBucket on a bucket this
    identity may not access with a bare 400, 403 or 404, so another account's bucket by the
    name can answer 400 (one in a Region this account has not enabled, say). 5xx, the
    request's own 4xx (:data:`_REQUEST_STATUSES`, :data:`_REQUEST_CODES`) and an error with
    no HTTP status (a network failure) propagate."""
    try:
        return _answer(bucket)
    except Exception as exc:  # noqa: BLE001 - classified below
        status = http_status(exc)
        if (
            status is not None
            and 400 <= status < 500
            and status not in _REQUEST_STATUSES
            and error_code(exc) not in _REQUEST_CODES
        ):
            return exc
        raise


def _choose_managed_bucket(
    s3_client: Any, account_id: str, region: str, sleep: Callable[[float], None]
) -> tuple[str, str, ActivityStatus]:
    """(name, why, activity status) by :func:`managed_bucket_name`'s rule. Caller holds the
    lock."""
    earlier_name = earlier_plugin_bucket_name(account_id, region)
    if region in NO_ACCOUNT_REGIONAL_NAMESPACE:
        earlier = OwnedBucket(
            s3_client, earlier_name, account_id,
            remedy=managed_bucket_remedy(earlier_name, account_id, region),
        )
        earlier.ensure(region, sleep=sleep)
        return earlier.name, (
            f"S3 bucket '{earlier.name}': {region} has no S3 account regional namespace, so "
            "the tool uses the name earlier versions used; every request checks that this "
            "account owns it"
        ), ActivityStatus.INFO
    # Here the earlier name's own refusal is only ever part of _no_managed_bucket_message's,
    # which says what to do: it adds none.
    earlier = OwnedBucket(s3_client, earlier_name, account_id, remedy=_EMBEDDED_REMEDY)
    regional = OwnedBucket(s3_client, regional_plugin_bucket_name(account_id, region), account_id)
    key = (account_id, region)
    regional_answer = _answer(regional)
    if regional_answer is None:
        _REGIONAL_REFUSED.pop(key, None)
        return regional.name, (
            f"S3 bucket '{regional.name}' (only this AWS account can create a bucket by this "
            "name)"
        ), ActivityStatus.INFO
    earlier_answer = _earlier_answer(earlier)
    if earlier_answer is None:
        # A 404: this identity may list the -an name, so a refusal of the earlier one says a
        # retry moves there (should its CreateBucket be denied, that retry's refusal says so:
        # _no_managed_bucket_message).
        if is_missing(regional_answer):
            _REGIONAL_REFUSED.pop(key, None)
        else:
            _REGIONAL_REFUSED[key] = _s3_answer(regional_answer)
        return earlier.name, (
            f"S3 bucket '{earlier.name}': the tool keeps using the existing bucket earlier "
            "versions created, which this account owns (every request checks that), and the "
            "saved state in it"
        ), ActivityStatus.INFO
    earlier_missing = is_missing(earlier_answer)
    denied: BaseException = regional_answer
    if is_missing(regional_answer):
        try:
            regional.ensure(region, sleep=sleep)
        except BucketCreateDenied as exc:
            denied = exc
        except BucketOwnershipError as exc:
            raise BucketOwnershipError(
                _no_managed_bucket_message(account_id, region, regional.name, exc,
                                           earlier.name, earlier_answer)
            ) from exc
        else:
            _REGIONAL_REFUSED.pop(key, None)
            return regional.name, (
                f"S3 bucket '{regional.name}', created in this account's S3 account regional "
                "namespace (only this AWS account can create a bucket by this name)"
            ), ActivityStatus.INFO
    if not earlier_missing:
        raise BucketOwnershipError(
            _no_managed_bucket_message(account_id, region, regional.name, denied,
                                       earlier.name, earlier_answer)
        ) from denied
    try:
        earlier.ensure(region, sleep=sleep)
    except BucketOwnershipError as exc:
        raise BucketOwnershipError(
            _no_managed_bucket_message(account_id, region, regional.name, denied,
                                       earlier.name, exc)
        ) from exc
    _REGIONAL_REFUSED[key] = _s3_answer(
        (denied.__cause__ or denied) if isinstance(denied, BucketCreateDenied) else denied
    )
    return earlier.name, (
        f"S3 bucket '{earlier.name}', created under the name earlier versions used, because "
        f"this identity may not use '{regional.name}' in this account's S3 account regional "
        "namespace (on ECS Fargate or EC2, an app stack template older than this version "
        "grants only the earlier name); every request checks that this account owns it"
    ), ActivityStatus.WARNING


def _s3_answer(exc: BaseException) -> str:
    return (str(exc).strip().splitlines() or [type(exc).__name__])[0].rstrip(".")


def _no_managed_bucket_message(
    account_id: str,
    region: str,
    regional: str,
    regional_problem: BaseException,
    earlier: str,
    earlier_problem: BaseException,
) -> str:
    """The refusal when neither of the managed bucket's names can be used: the ``-an`` name
    cannot be created or used (CreateBucket denied by an app stack template older than this
    version, an SCP or a permissions boundary) and the earlier name is another account's or
    cannot be created either. So what to do is to allow the ``-an`` name, which no other
    account can hold: the earlier name's own refusal adds no remedy here (_EMBEDDED_REMEDY;
    a denied CreateBucket of it is named by S3's answer alone, as create_denied_message's
    "allow or create it yourself" would point at the name another account can take)."""
    if isinstance(regional_problem, BucketCreateDenied):
        cause = regional_problem.__cause__ or regional_problem
        regional_part = (
            f"this identity may not create S3 bucket '{regional}', a name only this AWS "
            f"account can create (CreateBucket: {_s3_answer(cause)})"
        )
    elif isinstance(regional_problem, BucketOwnershipError):
        regional_part = (
            f"S3 bucket '{regional}' could not be used: {str(regional_problem).rstrip('.')}"
        )
    else:
        regional_part = (
            f"S3 refused this identity a HeadBucket of '{regional}', a name only this AWS "
            f"account can create (S3 answered: {_s3_answer(regional_problem)})"
        )
    if isinstance(earlier_problem, BucketCreateDenied):
        cause = earlier_problem.__cause__ or earlier_problem
        earlier_part = (
            f"'{earlier}', the name earlier versions used, does not exist in this account, "
            f"and this identity may not create it either (CreateBucket: {_s3_answer(cause)})"
        )
    elif isinstance(earlier_problem, BucketOwnershipError):
        earlier_part = (
            f"'{earlier}', the name earlier versions used, does not exist in this account "
            f"and could not be created instead: {str(earlier_problem).rstrip('.')}"
        )
    elif is_missing(earlier_problem):
        earlier_part = (
            f"'{earlier}', the name earlier versions used, does not exist in this account"
        )
    else:
        earlier_part = (
            f"S3 refused a HeadBucket of '{earlier}', the name earlier versions used, that "
            f"required this account to own it (S3 answered: {_s3_answer(earlier_problem)}): "
            "another AWS account may hold that name, or this identity may not reach it, so "
            "the tool does not use it"
        )
    return (
        f"The tool has no S3 bucket it can use in this account ({account_id}) and Region "
        f"({region}), so it read and wrote nothing: {regional_part}; and {earlier_part}. "
        f"{_allow_regional(regional)} Then retry."
    )


class ManagedBucket(OwnedBucket):
    """The managed bucket (:func:`managed_bucket_name`) bound to the account that owns it, for
    a store that keeps state in it: its name is the bucket chosen for this account and Region
    (chosen now when none is yet), and :meth:`ensure` checks it again by the same rule, so a
    store follows the choice when it is made again (its name can change then)."""

    def __init__(
        self,
        client: Any,
        owner: str,
        region: str,
        *,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(client, regional_plugin_bucket_name(owner, region), owner)
        self.region = region
        self._sleep = sleep
        with _MANAGED_LOCK:
            name = _MANAGED_BUCKETS.get((owner, region))
        if name is None:
            name = managed_bucket_name(client, owner, region, sleep=sleep)
            self.confirmed = True
        self.name = name

    def ensure(
        self, region: Optional[str] = None, *, sleep: Optional[Callable[[float], None]] = None
    ) -> None:
        """:func:`managed_bucket_name` for this bucket's account and Region (``region`` is
        that Region): the chosen bucket checked again, or chosen again, and this object
        renamed to it."""
        try:
            self.name = managed_bucket_name(
                self.client, self.owner, self.region, sleep=sleep or self._sleep
            )
        except Exception:
            self.confirmed = False
            raise
        self.confirmed = True

    @property
    def remedy(self) -> Remedy:
        """What a refusal tells the operator for the bucket chosen now (its name can change):
        :func:`managed_bucket_remedy`."""
        return managed_bucket_remedy(self.name, self.owner, self.region) or super().remedy


def _state_setting_remedy(setting: str, owner: str, region: Optional[str]) -> Remedy:
    """What a refusal of a state bucket the operator named with ``setting`` tells them: the
    tool picks no other name for it, so the setting is the fix. With a Region, the managed
    bucket's earlier name is one way out (:func:`state_bucket` reads it as the managed
    bucket). Unsetting it is not: the store then keeps its state on local disk only (an ECS
    Fargate task replacement loses it), not in the managed bucket."""
    managed = (
        f", or set it to '{earlier_plugin_bucket_name(owner, region)}', which the tool reads "
        "as its managed bucket (the value the ECS Fargate app template sets)"
        if region
        else ""
    )
    return Remedy(
        f"Point {setting}, which names this bucket, at a bucket this account owns{managed}, "
        "then restart the app.",
        derived=False,
    )


def state_bucket(
    s3_client: Any, configured: str, owner: str, region: Optional[str], *, setting: str
) -> OwnedBucket:
    """The bucket a job or session state store (and the overlay ledger beside it) set to
    ``configured`` uses, bound to ``owner``: the managed bucket (:class:`ManagedBucket`) when
    ``configured`` is the managed bucket's earlier name for this account and Region -- what
    the ECS Fargate app template sets -- else ``configured`` itself, owner-checked as given,
    whose refusal tells the operator to change ``setting`` (the setting that names it)."""
    if region and configured == earlier_plugin_bucket_name(owner, region):
        return ManagedBucket(s3_client, owner, region)
    return OwnedBucket(
        s3_client, configured, owner, remedy=_state_setting_remedy(setting, owner, region)
    )


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _artifact_paths() -> tuple[Path, Path, Path]:
    """Return (debezium_zip, debezium_pg_zip, dsql_sink_zip).

    Paths are under the repo root, overridable via env vars (so a container image
    can point elsewhere): ``DSQL_MIGRATOR_DEBEZIUM_PLUGIN_PATH`` /
    ``DSQL_MIGRATOR_DEBEZIUM_PG_PLUGIN_PATH`` / ``DSQL_MIGRATOR_SINK_PLUGIN_PATH``.
    """
    import os

    root = _repo_root()
    deb = os.environ.get("DSQL_MIGRATOR_DEBEZIUM_PLUGIN_PATH") or str(
        root / _DEBEZIUM_PLUGIN_RELPATH
    )
    deb_pg = os.environ.get("DSQL_MIGRATOR_DEBEZIUM_PG_PLUGIN_PATH") or str(
        root / _DEBEZIUM_PG_PLUGIN_RELPATH
    )
    sink = os.environ.get("DSQL_MIGRATOR_SINK_PLUGIN_PATH") or str(
        root / _DSQL_SINK_PLUGIN_RELPATH
    )
    return Path(deb), Path(deb_pg), Path(sink)


def ensure_plugin_bucket(
    s3_client: BotoSessionLike, account_id: str, region: str
) -> str:
    """Return the managed bucket's name (:func:`managed_bucket_name`), creating it when the
    rule says to; ``account_id`` (the caller's own, from :func:`get_account_id`) must own it.

    Every request is owner-checked. A name another account owns (a 403 to the owner-checked
    request, or ``BucketAlreadyExists``) is never adopted, and any failure is an
    :class:`S3ProvisionError`.
    """
    return _ensured_bucket(s3_client, account_id, region).name


def _ensured_bucket(
    s3_client: BotoSessionLike, account_id: str, region: str
) -> OwnedBucket:
    """:func:`ensure_plugin_bucket`'s bucket, bound to ``account_id`` and confirmed to be its
    (:attr:`OwnedBucket.confirmed`), for the uploads that follow it."""
    try:
        name = managed_bucket_name(s3_client, account_id, region)
        owned = OwnedBucket(
            s3_client, name, account_id,
            remedy=managed_bucket_remedy(name, account_id, region),
        )
    except BucketOwnershipError as exc:
        raise S3ProvisionError(str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise S3ProvisionError(
            "Could not check or create the tool's S3 bucket "
            f"('{regional_plugin_bucket_name(account_id, region)}', or "
            f"'{earlier_plugin_bucket_name(account_id, region)}' while it exists): "
            f"{(str(exc).splitlines() or [type(exc).__name__])[0]}"
        ) from exc
    owned.confirmed = True  # managed_bucket_name has just reached it, owner-checked
    return owned


def _local_md5(path: Path) -> str:
    # MD5 is not a security choice here: S3's non-multipart ETag *is* the MD5 of the
    # object, so this is the only digest that can answer "is the local file already
    # up there?". usedforsecurity=False says so to the interpreter (and to the
    # scanners that flag hashlib.md5 on sight) and keeps it usable on FIPS builds.
    h = hashlib.md5(usedforsecurity=False)  # noqa: S324 - S3 ETag match, not security
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# The S3 user-metadata key (x-amz-meta-sha256) every upload stamps with the local file's
# SHA-256 (hex), so a later deploy can PROVE the object holds the same bytes before it skips
# the upload: a content-addressed key names the bytes it should hold, but only the stamp
# shows that an upload of exactly those bytes put them there, and a multipart ETag (an
# object uploaded before G25) is not a digest of the content.
_SHA256_METADATA_KEY = "sha256"

# Every artifact goes up as ONE PutObject, never a multipart upload: a single PUT is atomic,
# so an upload that fails or is killed (task replacement, OOM, restart) leaves nothing in the
# bucket, while an interrupted multipart upload leaves its parts there, billed and invisible
# in the object listing -- and the app's roles hold no s3:AbortMultipartUpload to clean them
# up. boto3's default multipart_threshold is 8 MiB and the bundled artifacts are up to
# ~31 MiB; 1 GiB is far above them and below S3's 5 GiB single-PUT limit, and a test fails
# if a bundled artifact ever reaches it.
_SINGLE_PUT_THRESHOLD = 1024 * 1024 * 1024


def _local_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _artifact_sha256(path: Path) -> str:
    """The SHA-256 (hex) of a local artifact; :class:`S3ProvisionError` if it is unreadable."""
    if not path.is_file():
        raise S3ProvisionError(f"Plugin artifact not found on disk: {path}")
    try:
        return _local_sha256(path)
    except OSError as exc:
        raise S3ProvisionError(
            f"Could not read plugin artifact {path}: {str(exc).splitlines()[0]}"
        ) from exc


def _content_key(base_key: str, sha256: str) -> str:
    """``cdc-plugins/<name>`` -> ``cdc-plugins/<sha256[:16]>/<name>``: the key that names
    these bytes. The name stays in the key, so two artifacts never share one."""
    prefix, _, name = base_key.rpartition("/")
    return f"{prefix}/{sha256[:16]}/{name}"


def upload_plugin(
    s3_client: BotoSessionLike,
    bucket: str,
    key: str,
    local_path: Path,
    *,
    expected_owner: str,
    on_progress: Optional[Callable[[str], None]] = None,
    local_sha256: Optional[str] = None,
) -> None:
    """Upload ``local_path`` to ``s3://bucket/key``, skipping only when the object is
    PROVEN to hold the same bytes.

    Every request asserts ``expected_owner`` (the caller's own account ID) as the bucket's
    owner, through :class:`~dsql_migrator.core.s3_ownership.OwnedBucket`. In a bucket another
    account owns, the ``head_object`` and the upload both fail (403), so that account's
    object can neither make the upload skip nor receive it.

    A cdc-stack CustomPlugin names no object version, so whatever the object holds is
    what a deploy registers; :func:`ensure_and_upload_plugins` passes the artifact's
    content-addressed key. ``head_object`` gives the size, the ETag and the user metadata;
    the upload is skipped when the size matches AND either the object's ``sha256`` metadata
    (stamped by every upload since G21) equals the local file's SHA-256, or its ETag is a
    plain MD5 (a single-part upload) equal to the local file's. A multipart ETag
    (``<hash>-<parts>``) is not a digest of the bytes, so a same-size object without the
    metadata is uploaded once more, with it. A failed ``head_object`` uploads too.
    ``local_sha256`` is the file's SHA-256 when the caller already computed it (the key was
    derived from it, so the stamp must be that same digest); otherwise it is computed here.
    Uploads via ``upload_file`` when available, as one PutObject
    (:data:`_SINGLE_PUT_THRESHOLD`), else ``put_object`` (the injectable-fake path), each
    with the metadata. Raises :class:`S3ProvisionError`.
    """
    if not local_path.is_file():
        raise S3ProvisionError(f"Plugin artifact not found on disk: {local_path}")
    try:
        owned = OwnedBucket(s3_client, bucket, expected_owner)
    except BucketOwnershipError as exc:
        raise S3ProvisionError(str(exc)) from exc
    _upload_to(owned, key, local_path, on_progress=on_progress, local_sha256=local_sha256)


def _upload_to(
    owned: OwnedBucket,
    key: str,
    local_path: Path,
    *,
    on_progress: Optional[Callable[[str], None]] = None,
    local_sha256: Optional[str] = None,
) -> None:
    """:func:`upload_plugin` into ``owned`` (``local_path`` is a file). A 403 is the bucket's
    refusal unless the bucket is confirmed and an owner-checked HeadBucket still reaches it
    (:func:`~dsql_migrator.core.s3_ownership.refusal_text`): in the bucket
    :func:`ensure_and_upload_plugins` has just confirmed, that 403 is then the error it is."""
    s3_client = owned.client

    def _log(msg: str) -> None:
        if on_progress is not None:
            on_progress(msg)

    local_size = local_path.stat().st_size
    if local_sha256 is None:
        local_sha256 = _artifact_sha256(local_path)
    try:
        head = owned.head_key(key)
        remote_size = int(head.get("ContentLength", -1))
        if remote_size == local_size:
            stored = str((head.get("Metadata") or {}).get(_SHA256_METADATA_KEY, ""))
            etag = str(head.get("ETag", "")).strip('"')
            if stored == local_sha256 or (
                "-" not in etag and etag == _local_md5(local_path)
            ):
                _log(f"{key}: already up to date — skipping upload.")
                return
    except Exception:  # noqa: BLE001 - object absent or head not supported; upload
        pass

    metadata = {_SHA256_METADATA_KEY: local_sha256}
    _log(f"Uploading {key} ({local_size // (1024 * 1024)} MiB)…")
    try:
        if callable(getattr(s3_client, "upload_file", None)):
            from boto3.s3.transfer import TransferConfig  # local import, like aws_session

            owned.upload(
                str(local_path),
                key,
                extra_args={"Metadata": metadata},
                config=TransferConfig(multipart_threshold=_SINGLE_PUT_THRESHOLD),
            )
        else:
            with local_path.open("rb") as fh:
                owned.put(key, fh.read(), Metadata=metadata)
    except Exception as exc:  # noqa: BLE001
        refusal = refusal_text(exc, owned)
        if refusal is not None:
            raise S3ProvisionError(refusal) from exc
        raise S3ProvisionError(
            f"Failed to upload {key}: {str(exc).splitlines()[0]}"
        ) from exc
    _log(f"{key}: uploaded.")


def ensure_and_upload_plugins(
    s3_client: BotoSessionLike,
    sts_client: BotoSessionLike,
    region: str,
    *,
    on_progress: Optional[Callable[[str], None]] = None,
    source_engine: Optional["SourceType"] = None,
) -> PluginUploadResult:
    """Ensure the managed bucket exists and upload the artifacts this engine uses.

    Single entry point for the deploy job's bucket/upload stages. Returns the bucket ARN
    + object keys + plugin version for the cdc-stack parameters. Each artifact is hashed
    once and uploaded to the key named by that hash (:func:`_content_key`), so the key a
    cdc-stack is created with holds the bytes this call hashed, whatever another tool build
    sharing the bucket uploads before or after it -- including the minutes before the AZ
    retry re-creates the stack (and its CustomPlugins) from the same parameters.

    ``source_engine`` selects the artifact set, because the cdc-stack can only reference
    one: the two source plugins are mutually exclusive (``IsMySqlSource`` /
    ``IsPostgresSource``). ``None`` means "engine unknown at this call site" and uploads
    everything, which is the old behavior: a miswiring must degrade to harmless redundancy,
    never to a CustomPlugin ``FileKey`` with no object behind it.

    A key is returned ONLY when its object was uploaded (else ``""``), so a cdc-stack
    parameter can never name an artifact that is not in the bucket.

    Every request to the bucket asserts the caller's own account (``sts:GetCallerIdentity``)
    as its owner, so the bucket is used only once that account is shown to own it, and every
    artifact lands there (a bucket cannot change owner without being deleted): the objects
    the cdc-stack's CustomPlugins read by name are the ones uploaded here.

    Raises :class:`S3ProvisionError` on any unrecoverable failure.
    """
    account_id = get_account_id(sts_client)
    owned = _ensured_bucket(s3_client, account_id, region)
    bucket = owned.name
    deb_path, deb_pg_path, sink_path = _artifact_paths()

    is_mysql = source_engine is SourceType.MYSQL
    is_postgres = source_engine is SourceType.POSTGRES
    wanted: list[tuple[str, Path]] = []
    if not is_postgres:
        wanted.append((DEBEZIUM_PLUGIN_KEY, deb_path))
    if not is_mysql:
        wanted.append((DEBEZIUM_PG_PLUGIN_KEY, deb_pg_path))
    # The sink plugin has no Condition in the cdc-stack: both engines create it.
    wanted.append((DSQL_SINK_PLUGIN_KEY, sink_path))
    named = {base_key for base_key, _ in wanted}

    # "Not uploading", never "Skipping": upload_plugin's "skipping upload." means that the
    # object is there and unchanged, and this one may be absent.
    if is_mysql or is_postgres:
        other = DEBEZIUM_PLUGIN_KEY if is_postgres else DEBEZIUM_PG_PLUGIN_KEY
        if on_progress is not None:
            on_progress(
                f"Not uploading {other.rpartition('/')[2]} — a "
                f"{'PostgreSQL' if is_postgres else 'MySQL'} source does not use it."
            )

    keys: dict[str, str] = {}
    for base_key, path in wanted:
        sha256 = _artifact_sha256(path)
        keys[base_key] = _content_key(base_key, sha256)
        _upload_to(
            owned, keys[base_key], path, on_progress=on_progress, local_sha256=sha256
        )

    return PluginUploadResult(
        bucket_name=bucket,
        bucket_arn=f"arn:aws:s3:::{bucket}",
        debezium_key=keys.get(DEBEZIUM_PLUGIN_KEY, ""),
        debezium_pg_key=keys.get(DEBEZIUM_PG_PLUGIN_KEY, ""),
        dsql_sink_key=keys[DSQL_SINK_PLUGIN_KEY],
        plugin_version=PLUGIN_VERSION,
    )


__all__ = [
    "S3ProvisionError",
    "PluginUploadResult",
    "DEBEZIUM_PLUGIN_KEY",
    "DEBEZIUM_PG_PLUGIN_KEY",
    "DSQL_SINK_PLUGIN_KEY",
    "PLUGIN_VERSION",
    "build_s3_client",
    "build_sts_client",
    "get_account_id",
    "NO_ACCOUNT_REGIONAL_NAMESPACE",
    "ManagedBucket",
    "earlier_plugin_bucket_name",
    "regional_plugin_bucket_name",
    "managed_bucket_name",
    "state_bucket",
    "ensure_plugin_bucket",
    "upload_plugin",
    "ensure_and_upload_plugins",
    "extract_secret_name",
]
