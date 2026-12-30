// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 * Implemented; the deterministic apply logic (event parse, dialect, batching,
 * OCC retry) is offline unit-tested. Validate the JDBC reconnect/commit behavior
 * against a live MSK Connect + DSQL run before a production deploy: see README.md.
 */
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.MetricDatum;
import software.amazon.awssdk.services.cloudwatch.model.PutMetricDataRequest;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;

/**
 * Applies Debezium change events to Aurora DSQL with idempotent PK upsert/delete,
 * OCC retry of each whole transaction, &lt;=3,000-row batches, and IAM-token reconnect.
 *
 * <p><b>Error handling (heterogeneous-engine policy).</b>
 * A change event that DSQL permanently rejects (type mismatch, constraint
 * violation, oversized value, missing object, …) MUST NOT crash the task or stall
 * the pipeline. Such a record is isolated to the dead-letter queue via the
 * Connect {@link ErrantRecordReporter} and the rest of the batch is still applied;
 * only transient failures are retried:
 *
 * <ul>
 *   <li><b>OCC 40001</b> — serialization failure: the whole transaction is re-run
 *       ({@link OccRetry}: the chunk, or one row), each time on a clean transaction (the
 *       failed attempt is rolled back first: a schema conflict can come when a statement runs,
 *       not only at COMMIT). Safe because apply is idempotent.</li>
 *   <li><b>Server unavailable (XX000)</b> — Aurora DSQL's temporary service condition: the
 *       same in-process retry as 40001 ({@link OccRetry}: one shared budget, the failed
 *       attempt rolled back first, the same session). Never dead-lettered: once the budget is
 *       spent it is transient (below). A COMMIT that fails with it may have committed; the
 *       re-run sets the same image per primary key, but a secondary UNIQUE index can reject
 *       (23505) an image the landed chunk already replaced: that image is skipped when a later
 *       change of the same row in the batch replaces it, and otherwise held like any unique
 *       conflict (below).</li>
 *   <li><b>Unique conflict (23505)</b> of an insert or update -- usually the new key of a
 *       primary-key change meeting the old row, whose delete travels on another partition:
 *       the change and everything after it on its partition wait (nothing of it is written
 *       and its commit is capped; after one more poll, read for a later change of the same row
 *       that replaces the held one, the partition is rewound and paused) while other
 *       partitions keep applying, and it is tried again at the end of each put; it is
 *       dead-lettered with its real reason only if the conflict outlasts
 *       {@link #UNIQUE_HOLD_BUDGET_NANOS}, time Aurora DSQL could not answer not counted (see
 *       {@link #holdOrReport}). A hold is released only when the put returns normally, so
 *       Connect's redelivery of a failed put's batch never writes a partition past its tail.</li>
 *   <li><b>Connectivity</b> — closed/expired connection (1h DSQL timeout, token
 *       expiry), or one Aurora DSQL refuses to open (its token, too many connections, the
 *       connection rate): reconnect and retry.</li>
 *   <li><b>Permanent</b> — any other SQLSTATE: do NOT retry; report the offending
 *       record to the DLQ and continue.</li>
 * </ul>
 *
 * <p>The fast path applies a whole batch in one transaction. On a permanent
 * failure the batch is replayed record-by-record so the exact poison row is
 * identified and quarantined while every healthy row still lands. Re-applying a
 * healthy row is safe (idempotent {@code ON CONFLICT} upsert / PK delete).
 *
 * <p>A Debezium tombstone (a keyed record with no value) is skipped, unparsed and unwritten: it
 * follows the {@code op=d} of the same key on the same partition, and that delete already
 * applied the source DELETE. It carries no source block, so its table could only be read from
 * the topic -- {@code <prefix>.<db>.<table>}, which cannot be split when a table name holds a
 * '.'. The topics are not compacted, so nothing relies on it as a delete marker.
 *
 * <p>Two kinds of row are refused BEFORE any write, so they never cost a chunk rollback or a
 * per-row replay: a bytea value over DSQL's per-value byte limit ({@link #oversizedColumn}), and a
 * value its target column would silently change or cannot hold -- a number other than 0/1 for a
 * boolean, more decimal places than a {@code numeric(p,s)} keeps, a fraction for an integer
 * column, bytes for a uuid that are not 16 ({@link ValueFit}, fed by a per-table catalog read
 * cached on this task).
 *
 * <p><b>How a value binds (plugin v61).</b> The same pre-write pass -- for a delete too -- keeps
 * the table's column types with the event ({@link Applicable#types}), so no catalog read ever
 * runs inside a chunk transaction or a one-row replay. {@link #bind} then sends a string for any
 * column but a text, varchar or char one untyped, for Aurora DSQL to parse as the column's type
 * (as {@code varchar} it is rejected: 42804, or 42883 on a key compare), and a delete's key of
 * another type for a text, varchar or char column as its text. A value of such a column first gets
 * the form Full Load sends ({@link #asFullLoadSends}). A table whose column types could not be
 * read binds each value by its own type.
 *
 * <p><b>The column a 22001 / 22003 refused (plugin v59).</b> Aurora DSQL's "value too long for
 * type character varying(n)", "numeric field overflow" and "integer out of range" name no column.
 * Once such a row is dead-lettered, its reason names each column that cannot hold its value, up
 * to six ({@link #unfitColumnNote}, judged by {@link ValueRange} from one catalog read per table,
 * in one attempt that fails open). Nothing changes on the write path.
 *
 * <p><b>Drift cool-down (per table).</b> A source DDL the target lacks (an added column, a
 * changed type or key, a dropped table), or a value sent for a column the target generates,
 * makes DSQL reject EVERY upsert of that one table, so without memory each chunk holding one
 * of its rows paid a failed batch, a rollback and a one-row-per-transaction replay of the WHOLE
 * chunk -- every other table on this task included.
 * Once DSQL rejects a table's row for such a structural reason ({@link #isStructuralDrift}),
 * that table's later rows go straight to the one-row-per-transaction path while every other
 * table keeps batching. It ends on the table's first applied row of the kind that failed, or
 * {@link #DRIFT_COOLDOWN_NANOS} after its last structural rejection. The invariant: the
 * cool-down only chooses the PATH (batched or one row per transaction), never a row's fate --
 * every row is still executed against DSQL and is dead-lettered only when its own statement
 * fails, with the same reason text as before. Nothing is refused pre-emptively.
 *
 * <p><b>Re-keyed tables (G15).</b> A table listed in {@code target.key.columns} has its change
 * records keyed on the SOURCE primary key, so every change to one source row arrives on one
 * partition, in source order. The sink writes it by the Aurora DSQL composite primary key
 * ({@link DebeziumEvents}): an UPDATE of a composite-key column is a MOVE -- the old row is
 * deleted and the new image inserted in ONE transaction (it weighs 2 rows in a chunk); a delete
 * is keyed on the exact composite key of its before-image, or on the source key once Aurora
 * DSQL's unique index on it is valid ({@link SourceKeyIndex}: one catalog read per table, read
 * only when such a delete or move arrives, so a delete is never a full scan); an UPDATE with no
 * before-image (its old composite key unknown) is, once that index is valid, a move that
 * replaces the row holding its source key, and until then a plain upsert. Every other table,
 * and an empty {@code target.key.columns}, takes exactly the path described above.
 */
public class DsqlSinkTask extends SinkTask {

  private static final Logger log = LoggerFactory.getLogger(DsqlSinkTask.class);

  /**
   * DSQL rejects a single value over 1 MiB ("datatype limit greater than 1048576 bytes not
   * supported for &lt;type&gt;", SQLSTATE 54000): a bytea value by its raw size, a text, json or
   * jsonb value by its STORED size, after Aurora DSQL's compression. A bytea value over it can
   * never be applied, so the sink quarantines it to the DLQ from a copy held in memory
   * <em>before</em> attempting any DSQL write — see {@link #oversizedColumn}. A text or JSON
   * value is sent and Aurora DSQL decides, as for Full Load; a rejection dead-letters that row.
   *
   * <p><b>Why the dead-letter actually works.</b> A record only reaches
   * this task if the broker accepted it, and the MSK Serverless broker caps a
   * message at 8 MiB, so any record we see is &le;8 MiB and CAN be produced to the
   * DLQ — provided the Kafka client limits are raised above the 1 MiB client
   * default (worker config {@code producer.max.request.size} /
   * {@code consumer.*.fetch.bytes}; see the {@code deploy/cdc-stack/cdc-stack.yaml}
   * {@code MaxMessageBytes} parameter). Without that, the SOURCE producer throws
   * {@code RecordTooLargeException} and the row never arrives — a stall this guard
   * cannot see. The two go together: raised limits make the row reachable, this
   * guard keeps an oversized bytea value from being sent to DSQL.
   *
   * <p><b>The hard limit is prevention.</b> A value &gt;8 MiB can't enter Kafka at
   * all, so it must be removed at capture (Debezium {@code column.exclude.list},
   * driven by the Evaluation {@code OVERSIZED_LOB} rule). In the 1-8 MiB band this guard
   * quarantines a bytea value and Aurora DSQL decides a text or JSON one; prevention handles the
   * &gt;8 MiB band.
   */
  static final int DSQL_MAX_VALUE_BYTES = 1024 * 1024; // 1 MiB

  /**
   * Per-transaction byte budget for chunking, with headroom under DSQL's 10 MiB
   * "data modified in one write transaction" limit. A chunk flushes when it reaches
   * {@link DsqlSinkConnectorConfig#batchSize()} rows OR when adding the next event would
   * push its estimated modified bytes past this budget (see {@link #put(Collection)} /
   * {@link Batches#partition(List, int, long, java.util.function.ToLongFunction)}). This
   * mirrors the Full Load loader's {@code MAX_BATCH_BYTES} (core/batched_import.py): without
   * it a wide / JSON-heavy 3,000-row chunk exceeds 10 MiB and collapses to the slow
   * one-row-per-transaction fallback (or errors). 8 MiB leaves ~2 MiB of headroom for
   * statement overhead + the conservative estimate.
   */
  static final long MAX_BATCH_BYTES = 8L * 1024 * 1024; // 8 MiB

  /** Fixed per-value estimate for a non-string/non-bytea scalar (number/bool/timestamp). */
  private static final long SCALAR_VALUE_BYTES = 16L;

  private DsqlSinkConnectorConfig config;
  private DsqlIamTokenProvider tokenProvider;
  private Connection connection;
  private ErrantRecordReporter dlqReporter; // null if the runtime has no DLQ wired

  // The target column types the value-fit guard checks against and bind() chooses each value's
  // bind type by (see ValueFit): one catalog read per newly seen table, then at
  // most one per ValueFit.TTL_NANOS per table, dropped on 42703/42P01/3F000 and on a type
  // mismatch, 42804/42883 (ValueFit.invalidatesTargetTypes). Read only in a put's pre-write
  // pass, never inside a write transaction. In memory, per task: Stop CDC deletes the
  // connector, so every Start begins cold.
  private final ValueFit.TargetTypeCache targetTypes =
      new ValueFit.TargetTypeCache(this::readTargetTypes);
  // Tables whose unreadable column types were already WARNed about on this task (once each).
  private final Set<String> catalogWarned = new HashSet<>();

  // The last write of each stored key, for tables whose key rounds (StoredRow): the writesKept used
  // last. In memory, per task, and dropped when the task loses a partition.
  final Map<Long, Write> writes =
      new java.util.LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Write> eldest) {
          return size() > writesKept;
        }
      };
  int writesKept = 1_000_000; // about 100 bytes each; a test sets less

  // By table: the time of the last transaction that changed keys that round, and its rows so far.
  private final Map<String, long[]> keyChanges = new HashMap<>();

  // What each column of a table can hold (ValueRange), read only for a row Aurora DSQL refused
  // with 22001 / 22003, so its dead letter names the column (unfitColumnNote): one read per
  // table per ValueFit.RECHECK_BEFORE_REFUSE_NANOS (ValueFit.UNKNOWN_RETRY_NANOS when it could
  // not be read), dropped with targetTypes. Never read in the steady state. In memory, per
  // task.
  private record ColumnRanges(
      Map<String, ValueRange.ColumnRange> ranges, long loadedAt, long lifeNanos) {}

  private final Map<String, ColumnRanges> columnRanges = new HashMap<>();

  // How many columns one such note names at most: the CDC step's banner names six per group
  // (ui/data_migration/_cdc_status.py _VALUE_FIT_COLUMN_LIMIT), and a longer note could push
  // " | pk:" out of the 2,000 characters the control plane keeps (core/cdc_dlq.py).
  static final int UNFIT_NOTE_MAX_COLUMNS = 6;

  // Re-keyed tables whose records are keyed on the SOURCE primary key (target.key.columns):
  // {schema.table: the Aurora DSQL composite primary-key columns}. Empty = every record is
  // parsed exactly as before (G15).
  private Map<String, List<String>> targetKeys = Map.of();
  // Whether a source-keyed table's unique index on its source key is valid, so a delete (or a
  // move's delete) can be keyed on it: one catalog read per table, cached (SourceKeyIndex),
  // dropped with targetTypes (ValueFit.invalidatesTargetTypes). In memory, per task.
  private final SourceKeyIndex sourceKeyIndex = new SourceKeyIndex(this::readSourceKeyIndex);
  // Tables whose unreadable unique indexes were already WARNed about on this task (once each).
  private final Set<String> sourceKeyWarned = new HashSet<>();

  /**
   * The WARN when a source-keyed table's unique indexes cannot be read (permanent error). Table
   * name and SQLSTATE only, never a value (Property 7). Package-private for tests.
   */
  static final String SOURCE_KEY_INDEX_WARN =
      "Source-key deletes are off for table {}: its Aurora DSQL unique indexes could not be read "
          + "(sqlstate={}); its deletes use the composite primary key and the read is retried "
          + "every 60 s";

  /**
   * The WARN when a table's Aurora DSQL column types cannot be read (permanent error). The read
   * has two uses, and both are off for the table: the value-fit check of its inserts and
   * updates, and the bind of a string for a column that is not a character one, which therefore
   * goes as varchar and is rejected (42804; 42883 on a delete's key compare). The read runs again
   * on the table's next put once {@link ValueFit#UNKNOWN_RETRY_NANOS} have passed, or as soon as
   * Aurora DSQL rejects one of its writes with a SQLSTATE that drops the entry
   * ({@link ValueFit#invalidatesTargetTypes}). Table name and SQLSTATE only, never a value
   * (Property 7). Package-private for tests.
   */
  static final String TARGET_TYPES_WARN =
      "Column types of table {} could not be read from Aurora DSQL (sqlstate={}): its inserts and "
          + "updates are written without the value-fit check (Aurora DSQL still rejects a number "
          + "other than 0 or 1 for a boolean column), and a string for a column that is not text, "
          + "varchar or char binds as varchar, which Aurora DSQL rejects (42804, or 42883 on a key "
          + "compare); the read is retried on the table's next put after 60 s, or after Aurora "
          + "DSQL rejects one of its writes with 42703, 42P01, 3F000, 42804 or 42883";

  /**
   * How long a table stays on the one-row-per-transaction path after its LAST structural
   * rejection when no row of it is applied in between (the ValueFit 60 s scale). Each further
   * structural rejection refreshes it, so sustained drift never pays a periodic failed batch;
   * a table repaired with no traffic that proves it returns to batching within this time.
   * Package-private for tests; deliberately not a config option.
   */
  static final long DRIFT_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(60);

  /**
   * One cooled table: when it expires, and whether ANY applied row ends it. A delete only ends
   * it for a missing table/schema (42P01/3F000), or when a delete is what failed: under column
   * drift (42703/42804/42P10/23502) deletes keep succeeding, so they prove nothing.
   */
  record DriftCooldown(long expiresAtNanos, boolean anySuccessClears) {}

  // Tables DSQL rejected for a structural reason, keyed by event.table(): at most one entry per
  // captured table, removed on the table's first matching applied row or on expiry. In memory,
  // per task (like targetTypes): every Start begins cold.
  private final Map<String, DriftCooldown> driftCooldown = new HashMap<>();

  // The clock value of the current put() (its single clock read), for the cool-down expiry.
  private long putNanos;

  /**
   * How long a change Aurora DSQL rejects on a unique index (23505) is held on its partition,
   * from its first rejection or from this task's last transient failure, whichever is later
   * ({@link #lastTransientNanos}), for the change that frees the value to apply (see
   * {@link #holdOrReport}); past it the change is dead-lettered with its real reason.
   * Package-private for tests; deliberately not a config option.
   */
  static final long UNIQUE_HOLD_BUDGET_NANOS = TimeUnit.MINUTES.toNanos(5);

  /** The first wait before a held change is tried again; it doubles up to the cap below. */
  static final long UNIQUE_HOLD_FIRST_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

  /** The longest wait between two tries of a held change (and the longest poll timeout set). */
  static final long UNIQUE_HOLD_MAX_WAIT_NANOS = TimeUnit.SECONDS.toNanos(10);

  /** The SQLSTATE of a unique violation. */
  static final String UNIQUE_VIOLATION_SQLSTATE = "23505";

  /**
   * How a hold ended: its head applied, was dead-lettered, or a later change of its row read one
   * poll further replaces it (REPLACED).
   */
  enum HoldEnd {
    APPLIED,
    DEAD_LETTERED,
    REPLACED
  }

  /**
   * One held partition: its head (the change a unique index rejected, at {@code offset}) and
   * when it is tried next. Nothing at or after {@code offset} on that partition is written until
   * the head applies or is dead-lettered. While {@code lookahead} is set the partition is not
   * paused yet: the next poll that brings its records past {@code frontier} is read (never
   * written) for a later change of the same row that replaces the head. Once {@code ended} is
   * set the hold is never tried again and is released when a put returns normally
   * ({@link #releaseEndedHolds}); a put that throws first keeps it, so Connect's redelivery of
   * that put's batch still skips the tail.
   */
  static final class UniqueHold {
    final Applicable head;
    final long offset;
    final long firstNanos;
    final String constraint;
    long nextNanos;
    int attempts;
    boolean lookahead;
    long frontier; // the last offset of this partition the put that made the hold carried
    HoldEnd ended; // null while the hold waits
    long endedNanos;

    UniqueHold(Applicable head, long offset, long firstNanos, String constraint) {
      this.head = head;
      this.offset = offset;
      this.firstNanos = firstNanos;
      this.nextNanos = firstNanos; // due at once: the freeing change may be later in this put
      this.constraint = constraint;
    }

    void end(HoldEnd how, long nowNanos) {
      this.ended = how;
      this.endedNanos = nowNanos;
    }
  }

  // Held partitions, in creation order. Empty in the steady state: every hold check below is
  // one isEmpty() and the hot path makes no SinkTaskContext call. In memory, per task.
  private final Map<TopicPartition, UniqueHold> holds = new java.util.LinkedHashMap<>();
  // Partitions this task paused for a hold, so open() can resume one a rebalance re-paused.
  private final Set<TopicPartition> pausedByHold = new HashSet<>();
  // Commit caps of released holds (offset + 1) until the rewind to it has run: Connect sets a
  // partition's current offset to the end of the put before the next poll rewinds it, and a
  // commit in between must not pass the diverted records.
  private final Map<TopicPartition, Long> releasedCaps = new HashMap<>();
  // Set while a put has not returned normally: the next put is then Connect's redelivery of
  // that put's batch (WorkerSinkTask keeps it on a RetriableException), whose records were
  // fetched BEFORE any rewind issued since, so releasedCaps are kept through it.
  private boolean redelivering;
  // The clock value of this task's last transient failure (Aurora DSQL unreachable, a dropped
  // connection, a 40001 or XX000 whose retry budget ran out), Long.MIN_VALUE before any: while
  // Aurora DSQL cannot answer, neither a held change nor the change that frees its value can
  // apply, so a hold's budget restarts after it (see UNIQUE_HOLD_BUDGET_NANOS).
  private long lastTransientNanos = Long.MIN_VALUE;
  // Held changes' tries in a row that failed transiently, reset by a try Aurora DSQL answers:
  // the next try waits holdWaitNanos(this) -- 500 ms doubling to 10 s -- so an outage is not
  // met with a reconnect every 500 ms. And when such a failure was last logged
  // (logUnansweredTry).
  private int unansweredTries;
  private long unansweredLoggedNanos;
  // Offsets after a hold that were dead-lettered before any write in the put that created it:
  // they are fetched again after the rewind and must not be dead-lettered twice. Dropped once
  // the committed offset passes them.
  private final Map<TopicPartition, Set<Long>> refusedAhead = new HashMap<>();
  // The current put's prepared batch and its pre-write refusals (the superseded check and
  // refusedAhead); empty outside put().
  private List<Applicable> putBatch = List.of();
  private List<SinkRecord> putRefused = List.of();
  private Collection<SinkRecord> putRecords = List.of();
  // The current put's records in a held partition's tail (skipped unparsed), parsed the first
  // time the superseded check needs them (heldTailInPut); null until then and outside put().
  private List<Applicable> putHeldTail;

  // --- Per-table applied-ops monitor metrics (best-effort CloudWatch) --------
  // The UI reads these instead of COUNT(*)-ing the source: the sink knows exactly
  // how many inserts / updates / deletes it applied per table (a DMS-style
  // change breakdown), a source-scan-free signal costing three running counters +
  // at most one PutMetricData per offset-commit window (queued, not inline -- see
  // scheduleEmit). NOTE updates are counted too -- the old single "net rows" counter
  // (inserts - deletes) skipped them entirely (netRowDelta 0), so an update-heavy table
  // looked idle. Emission is strictly best-effort: a CloudWatch error is logged and
  // NEVER breaks apply, and it never runs on the offset-commit path.
  private static final String METRIC_NAMESPACE = "MysqlDsqlMigrator/CDC";
  private static final String METRIC_INSERTS = "InsertsApplied";
  private static final String METRIC_UPDATES = "UpdatesApplied";
  private static final String METRIC_DELETES = "DeletesApplied";
  // End-to-end replication lag: apply-wall-clock - event's source commit time
  // (source.ts_ms). Time-based (milliseconds) and PK-agnostic, unlike the UI's
  // MAX(pk) leading-edge check. Per table we keep the WORST (max) lag seen since the
  // last emit and publish it as a gauge; the reader takes Maximum over a trailing
  // window ("worst recent lag"). Idle windows (no events) emit nothing = caught up.
  private static final String METRIC_REPLICATION_LAG = "ReplicationLagMs";
  private boolean metricsEnabled;
  private String metricsStack = "";
  private final Map<String, LongAdder> insertsByTable = new ConcurrentHashMap<>();
  private final Map<String, LongAdder> updatesByTable = new ConcurrentHashMap<>();
  final Map<String, LongAdder> deletesByTable = new ConcurrentHashMap<>();
  // Per-table worst replication lag (ms) since the last emit (reset on emit).
  private final Map<String, AtomicLong> lagByTable = new ConcurrentHashMap<>();
  private volatile CloudWatchClient cloudWatch; // built lazily on first emit
  // Emission runs OFF the Connect worker thread. flush() is called on the offset-COMMIT
  // path, which Connect bounds by offset.flush.timeout.ms; PutMetricData is a network
  // call (its first invocation also resolves credentials/endpoints, and in the cdc-stack
  // it egresses via NAT with no monitoring VPC endpoint), so doing it inline let a slow
  // CloudWatch consume the commit budget and surface as "Commit of offsets timed out" --
  // a monitor degrading replication, which best-effort metrics must never do.
  // Single-threaded so emissions stay ordered and at most one is in flight; the
  // sum-then-reset in emitMetrics is what makes handing the window off safe (each datum
  // is a delta owned by exactly one emission).
  private ExecutorService metricsExecutor;
  // Set while an emission is queued/running: skip queueing another (a slow CloudWatch
  // must not build a backlog of windows). The skipped counts are not lost -- they stay
  // in the counters and roll into the next window.
  private final AtomicBoolean emitInFlight = new AtomicBoolean(false);

  // Transactions this task ran again because Aurora DSQL answered 40001 or XX000 (OccRetry's
  // step between attempts) since the last offset commit, which logs them once (flush). Task
  // thread only, like put() and the commit.
  private long occRetries;
  private long unavailableRetries;

  /**
   * The INFO line, at most one per offset commit, when transactions were run again since the
   * last one. Counts and SQLSTATE codes only (Property 7); deliberately none of the phrases the
   * tool reads from this log. Package-private for tests.
   */
  static final String RETRY_SUMMARY =
      "Since the last offset commit, Aurora DSQL asked this task to retry a transaction {} "
          + "times (SQLSTATE 40001: {}, XX000: {}); each failed attempt was rolled back and "
          + "run again.";

  @Override
  public String version() {
    return "0.1.0-SNAPSHOT";
  }

  /**
   * Configure the metrics half of {@link #start} only.
   *
   * <p>Extracted so a unit test can exercise the emission plumbing (which is where the
   * offset-commit hazard lives) without a Connect {@code context} — {@link #start}
   * reads {@code context.errantRecordReporter()}, which no offline test can provide.
   */
  void startMetrics(Map<String, String> props) {
    this.config = new DsqlSinkConnectorConfig(props);
    this.targetKeys = config.targetKeyColumns();
    // The applied-ops and replication-lag metrics are on only when a Stack dimension was
    // supplied (the cdc-stack connector config sets it); otherwise stay silent (e.g.
    // local/unit runs).
    this.metricsStack = config.metricsStack();
    this.metricsEnabled = config.metricsEnabled() && !metricsStack.isEmpty();
    if (metricsEnabled) {
      // Daemon thread: it must never keep the JVM (or a task shutdown) waiting.
      this.metricsExecutor =
          Executors.newSingleThreadExecutor(
              r -> {
                Thread t = new Thread(r, "dsql-sink-metrics");
                t.setDaemon(true);
                return t;
              });
    }
  }

  @Override
  public void start(Map<String, String> props) {
    startMetrics(props);
    this.tokenProvider =
        new DsqlIamTokenProvider(config.clusterEndpoint(), config.region(), config.username());
    // The errant-record reporter is wired only when errors.deadletterqueue.* /
    // errors.tolerance=all are configured. On older runtimes context.
    // errantRecordReporter() may not exist (NoSuchMethodError) or may return null.
    try {
      this.dlqReporter = context.errantRecordReporter();
    } catch (NoSuchMethodError | NoClassDefFoundError e) {
      this.dlqReporter = null;
    }
    if (dlqReporter == null) {
      log.warn(
          "No ErrantRecordReporter available; a permanently-rejected record will "
              + "FAIL THE TASK (not be silently skipped), because skipping would "
              + "advance the offset past unwritten data. Configure errors.tolerance="
              + "all + errors.deadletterqueue.topic.name to quarantine such records "
              + "to the DLQ instead of stalling.");
    }
  }

  /**
   * Open (or reopen) the JDBC connection using a fresh IAM token. DSQL closes
   * connections after 1 hour; a closed/expired connection is transparently
   * reopened so the task survives long runs (spike H1).
   *
   * <p>A failure to OPEN it is transient ({@link #connectFailure}), whatever its SQLSTATE.
   */
  private Connection connection() throws SQLException {
    if (usable()) {
      return connection;
    }
    // reWriteBatchedInserts=true: pgjdbc collapses a batch of single-row INSERTs
    // into one multi-row "INSERT ... VALUES (..),(..),.. ON CONFLICT .." statement,
    // turning N execute round-trips into 1. DSQL is latency-bound, so this is a
    // large win on top of executeBatch's pipelining. It is SAFE here only because
    // applyChunkBatched dedupes each same-SQL run to one row per PK first: a
    // rewritten multi-row upsert with a duplicate conflict key would otherwise fail
    // with "ON CONFLICT DO UPDATE command cannot affect row a second time".
    String url = jdbcUrl(config.clusterEndpoint(), config.database());
    Properties props = new Properties();
    props.setProperty("user", config.username());
    String token;
    try {
      token = tokenProvider.currentToken(); // short-lived IAM token
    } catch (RuntimeException e) {
      throw connectFailure(e); // the AWS SDK could not sign one (credentials unavailable)
    }
    props.setProperty("password", token);
    Connection conn;
    try {
      conn = openConnection(url, props);
    } catch (SQLException | RuntimeException e) {
      // The next connect signs a new token: Aurora DSQL may have refused this one (signed with
      // credentials that expired within the 13 minutes it is cached).
      tokenProvider.invalidate();
      throw connectFailure(e);
    }
    conn.setAutoCommit(false); // batch within a transaction (<=3000 rows)
    this.connection = conn;
    return conn;
  }

  /**
   * Whether the cached connection still answers. pgjdbc's own state can be broken (an unchecked
   * exception while it read an earlier answer): its check then throws one too, and the connection
   * is dropped like any other that does not answer.
   */
  private boolean usable() throws SQLException {
    if (connection == null) {
      return false;
    }
    try {
      return !connection.isClosed() && connection.isValid(2);
    } catch (RuntimeException e) {
      discardConnection();
      return false;
    }
  }

  /**
   * Each connect sends a sign-in token, so the cluster's certificate and host name are verified
   * ({@code verify-full}) before it goes. Against the JVM's own trust store, which holds the
   * Amazon root: pgjdbc's default factory reads a root.crt file, which an MSK Connect worker has
   * not. Package-private for tests.
   */
  static String jdbcUrl(String host, String database) {
    return String.format(
        "jdbc:postgresql://%s:5432/%s?sslmode=verify-full"
            + "&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory&reWriteBatchedInserts=true",
        host, database);
  }

  /**
   * {@code e}, raised while a connection was being OPENED (the IAM token, or
   * {@code DriverManager.getConnection}), as a transient failure ({@link #isTransient}) that
   * keeps its SQLSTATE: Aurora DSQL refusing the token (28xxx), too many open connections
   * (53300) or the connection rate exceeded (53400) says nothing about the rows. Classified as
   * a statement's failure, it dead-lettered every row of every chunk while it lasted. A token
   * that could not be signed gets 08001, pgjdbc's own state for a connect that failed.
   * Package-private for tests.
   */
  static java.sql.SQLTransientConnectionException connectFailure(Exception e) {
    SQLException sql = e instanceof SQLException s ? s : null;
    return new java.sql.SQLTransientConnectionException(
        "Could not open a connection to Aurora DSQL",
        sql == null ? "08001" : sql.getSQLState(),
        sql == null ? 0 : sql.getErrorCode(),
        e);
  }

  /** {@code DriverManager.getConnection}. Package-private and overridable: the test seam. */
  Connection openConnection(String url, Properties props) throws SQLException {
    return DriverManager.getConnection(url, props);
  }

  /**
   * Apply one batch. A hold that ends in it (its head applied, was dead-lettered, or is replaced
   * by a later change of its row) is released only when it returns normally
   * ({@link #releaseEndedHolds}): a put that throws a {@link RetriableException} is redelivered
   * by Connect with the SAME batch -- fetched before any rewind issued since -- so a release
   * issued before the throw would let that redelivery write the partition's later records
   * ahead of its never-written tail, and the next commit pass that tail.
   */
  @Override
  public void put(Collection<SinkRecord> records) {
    boolean redelivery = redelivering;
    redelivering = true; // until this put returns normally
    if (!releasedCaps.isEmpty()) {
      if (redelivery) {
        // A redelivered batch predates these caps' rewinds: its records of a released partition
        // at or after the cap are skipped unparsed (they are fetched again, in order), and the
        // rewind is issued again for the poll after it (Connect sets the partition's current
        // offset to the end of the batch first).
        releasedCaps.forEach(context::offset);
      } else {
        // Any other put() runs after the poll that applied the rewinds of these releases.
        releasedCaps.clear();
      }
    }
    applyPut(records);
    releaseEndedHolds();
    redelivering = false;
  }

  /** The body of {@link #put}: parse, refuse pre-write, apply, then try the due holds. */
  private void applyPut(Collection<SinkRecord> records) {
    if (records.isEmpty()) {
      if (!holds.isEmpty()) {
        putNanos = nanoTime();
        resolveDueHolds(); // an idle poll (context.timeout) comes back here to try them
      }
      return;
    }
    // Keep each event paired with its originating SinkRecord so a poison row can
    // be reported to the DLQ with full Connect context.
    List<Applicable> batch = new ArrayList<>(records.size());
    long now = nanoTime(); // one clock read per put(): the value-fit cache + drift cool-down
    putNanos = now;
    // releasedCaps is non-empty here only in a redelivery (any other put clears it first).
    boolean skipping = !holds.isEmpty() || !refusedAhead.isEmpty() || !releasedCaps.isEmpty();
    List<SinkRecord> refused = new ArrayList<>(0);
    Map<TopicPartition, List<SinkRecord>> lookedAhead = null;
    for (SinkRecord record : records) {
      // A held partition's change at or after its hold is never written in this put (it is
      // fetched again from the hold once it resolves), and one already dead-lettered before a
      // write ahead of a hold is not dead-lettered twice (only on a redelivery or a re-fetch).
      if (skipping && skipHeldOrRefused(record)) {
        UniqueHold hold = holds.get(partitionOf(record));
        if (hold != null && hold.lookahead && record.kafkaOffset() > hold.frontier) {
          if (lookedAhead == null) {
            lookedAhead = new java.util.LinkedHashMap<>();
          }
          lookedAhead.computeIfAbsent(partitionOf(record), k -> new ArrayList<>()).add(record);
        }
        continue;
      }
      // A TOMBSTONE (no value), of any table: Debezium emits it right after the op=d with the
      // same key, so on the same partition, and that delete has applied the source DELETE (it
      // is idempotent, and it falls back to the before-image when the key is empty). Applying
      // the tombstone would only add a second delete by that key, of a table read from its
      // topic. Its offset is committed with the rest of the batch.
      if (record.value() == null) {
        continue;
      }
      ChangeEvent sent;
      ChangeEvent event;
      try {
        sent = DebeziumEvents.parse(record, targetKeys);
        event =
            sent.isDelete() && !config.deleteEnabled()
                ? sent
                : asFullLoadSends(record, sent, now);
      } catch (DataException e) {
        // Unparseable/poison envelope: quarantine the record, keep going.
        reportOrThrow(record, e);
        refused.add(record);
        continue;
      }
      if (event.isDelete() && !config.deleteEnabled()) {
        continue;
      }
      if (keepsItsRow(record, event, now)) {
        recordOps(event); // the source's delete, counted as the insert that follows it is
        continue;
      }
      // Size guard: a bytea value over DSQL's 1 MiB limit can never be applied, so quarantine
      // it here (before any DSQL write) rather than send it. Text and JSON are limited by their
      // stored, compressed size, so they are sent and Aurora DSQL decides.
      String oversized = oversizedColumn(event);
      if (oversized != null) {
        // The event is in scope here, so the op can be reported -- and on THIS path it is
        // the only source of it: no SQL is rendered (nothing was attempted), so the
        // delete-vs-upsert shape of the statement cannot stand in for it.
        reportOrThrow(
            record,
            event,
            new DataException(
                "Value for column '" + oversized + "' exceeds DSQL's "
                    + DSQL_MAX_VALUE_BYTES + "-byte limit; quarantined "
                    + "(exclude oversized LOB columns at capture). This row cannot be "
                    + "stored as-is and is never retried: exclude the column at capture "
                    + "and keep the value outside the database."));
        refused.add(record);
        continue;
      }
      // Value-fit guard: a number its Aurora DSQL column would silently change (a number
      // other than 0/1 for a boolean, more decimal places than numeric(p,s) keeps, a fraction
      // for an integer column) is quarantined here, pre-write -- nothing is sent to DSQL, so
      // it costs no chunk rollback and no per-row replay. A value that fits is untouched.
      String unfit = valueFitRefusal(record, event, now);
      if (unfit != null) {
        reportOrThrow(record, event, new DataException(unfit));
        refused.add(record);
        continue;
      }
      // The table's column types, which decide how each value binds: read here, for a delete too
      // (its key binds by them), so the catalog read -- one per table per ValueFit.TTL_NANOS, a
      // cache hit otherwise -- never runs inside a chunk transaction. Kept with the event, so a
      // later invalidation or expiry cannot change its bind.
      Map<String, ValueFit.TargetType> types = targetTypes.get(event.table(), now);
      StoredRow row = storedRow(record, sent, event, types, now);
      if (row != null
          && event.isInsert()
          && KeyChange.isOne(record)
          && !hasDefaultNumericKey(record, event, types)) {
        countKeyChange(event);
      }
      // A source-keyed delete or move (G15): key its delete on the SOURCE key once Aurora
      // DSQL's unique index on exactly those columns is valid -- a REPLICA IDENTITY DEFAULT
      // before-image carries a placeholder in the added column, so the exact composite key
      // would match nothing -- else keep the exact composite key (never a full scan). An
      // UPDATE whose old composite key is unknown (no before-image) becomes a move by the
      // source key the same way, else stays a plain upsert.
      if (event.hasSourceKey()
          && (event.isDelete() || event.isMove() || event.oldKeyUnknown())) {
        event = sourceKeySwitch(event, now);
      }
      batch.add(new Applicable(record, event, types, row));
    }
    if (lookedAhead != null) {
      endLookaheads(lookedAhead);
    }
    if (batch.isEmpty()) {
      if (!holds.isEmpty()) {
        resolveDueHolds();
      }
      return;
    }
    putBatch = batch;
    putRefused = refused;
    putRecords = records;
    try {
      applyPrepared(batch);
    } finally {
      putBatch = List.of();
      putRefused = List.of();
      putRecords = List.of();
      putHeldTail = null;
    }
    // After every chunk, so a freeing change elsewhere in this put has committed first.
    if (!holds.isEmpty()) {
      resolveDueHolds();
    }
  }

  /** Chunk and apply one put's prepared batch (the body of {@link #put}). */
  private void applyPrepared(List<Applicable> batch) {
    // Chunk on BOTH DSQL transaction limits: <= batchSize rows AND <= MAX_BATCH_BYTES of
    // modified data (headroom under the 10 MiB/txn cap). Byte-bounding is estimated on the
    // pre-dedupe event set, so it is a safe over-estimate -- applyChunkBatched's per-PK
    // dedupe can only shrink a chunk's real modified bytes, never grow them. A move (G15)
    // modifies two rows (its delete and its insert), so it weighs 2 against batchSize.
    for (List<Applicable> chunk :
        Batches.partition(
            batch,
            config.batchSize(),
            MAX_BATCH_BYTES,
            a -> estimateModifiedBytes(a.event()),
            a -> a.event().isMove() ? 2 : 1)) {
      applyBatch(chunk);
    }
  }

  /**
   * {@code event} (a source-keyed delete, move, or UPDATE whose old composite key is unknown)
   * with its delete keyed on the SOURCE key when the table's unique index on exactly those
   * columns is valid, else unchanged. Never a source key with a NULL component (a
   * {@code col = NULL} predicate matches nothing).
   */
  private ChangeEvent sourceKeySwitch(ChangeEvent event, long nowNanos) {
    List<Object> key = event.sourceKeyValues();
    if (key == null) {
      return event;
    }
    for (Object component : key) {
      if (component == null) {
        return event;
      }
    }
    if (!sourceKeyIndex.valid(event.table(), event.sourceKeyColumns(), nowNanos)) {
      return event;
    }
    return event.isDelete() ? event.keyedBySourceKey() : event.withMoveDeleteBySourceKey();
  }

  /**
   * Cheaply estimate the bytes an event MODIFIES in DSQL, for the per-transaction byte
   * budget ({@link #MAX_BATCH_BYTES}). An upsert modifies its after-image (all column
   * values); a delete modifies only the PK it matches on. Mirrors
   * {@code _estimate_row_bytes} in core/batched_import.py: a string -- and the text of a
   * {@link org.postgresql.util.PGobject} (json, jsonb, an array rendered as jsonb, interval) --
   * counts its UTF-8 encoded byte length (DSQL's cap is on WIRE bytes, and CJK/emoji are
   * multi-byte), a {@code byte[]} its length, and any other scalar a small fixed estimate. It
   * need not be exact -- only keep a chunk comfortably under the 10 MiB limit, which also
   * bounds the multi-row statement pgjdbc rewrites a run into (one statement never spans two
   * chunks) under Aurora DSQL's 10 MiB message limit. Package-private + static so a unit test
   * can assert the split without a live pipeline.
   */
  static long estimateModifiedBytes(ChangeEvent event) {
    List<Object> values = event.isDelete() ? event.pkValues() : event.values();
    long total = 0L;
    for (Object v : values) {
      total += estimateValueBytes(v);
    }
    if (event.isMove()) {
      // A move also deletes its old row (G15): count the key that delete matches on.
      for (Object v : event.moveDelete().pkValues()) {
        total += estimateValueBytes(v);
      }
    }
    return total;
  }

  /**
   * Estimated wire bytes of one value: its {@link #encodedBytes} -- UTF-8 for text and for a
   * PGobject's text, length for bytea -- else 1 for a null (or a PGobject with no text) and a
   * fixed estimate for any other scalar. A PGobject used to count as a fixed scalar, so a chunk
   * of 100 KiB JSON documents looked 32 bytes a row: one rewritten statement of 128 of them
   * passed 10 MiB, Aurora DSQL refused the message (08P01, a connection error) and Connect
   * redelivered the same batch forever.
   */
  private static long estimateValueBytes(Object v) {
    long bytes = encodedBytes(v);
    if (bytes >= 0L) {
      return bytes;
    }
    return v == null || v instanceof org.postgresql.util.PGobject ? 1L : SCALAR_VALUE_BYTES;
  }

  /**
   * The encoded byte length of a text or binary value, or -1 for any other (null, a number, a
   * timestamp, a PGobject with no text). A CharSequence and a PGobject's text (json, jsonb, an
   * array rendered as jsonb, interval) count their UTF-8 bytes -- what goes on the wire, and
   * CJK/emoji are multi-byte -- and a {@code byte[]} its length. The one sizer of the chunk byte
   * budget ({@link #estimateValueBytes}) and of the per-value guard ({@link #oversizedColumn}),
   * which applies it to bytea values only. Package-private for tests.
   */
  static long encodedBytes(Object v) {
    if (v instanceof CharSequence s) {
      return utf8Bytes(s.toString());
    }
    if (v instanceof org.postgresql.util.PGobject pg) {
      return pg.getValue() == null ? -1L : utf8Bytes(pg.getValue());
    }
    if (v instanceof byte[] b) {
      return b.length;
    }
    return -1L;
  }

  private static long utf8Bytes(String text) {
    return text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
  }

  /** The clock (monotonic nanoseconds). Package-private and overridable: the test seam. */
  long nanoTime() {
    return System.nanoTime();
  }

  /**
   * Apply one &lt;=batchSize chunk, routing by the drift cool-down: with no table cooling down
   * (the steady state) this is exactly {@link #applyChunk}. Otherwise the chunk is split in one
   * stable pass -- rows of tables not cooling down are batched as one smaller chunk, then the
   * cooled tables' rows are applied one per transaction, each table's rows in arrival order
   * (a key belongs to one table, so per-key order holds; cross-table order within a put was
   * never guaranteed, and CDC foreign keys are only applied at cut over). Cooled rows never
   * enter the batched path's per-PK dedupe. Splitting only shrinks a chunk, so the row and byte
   * limits still hold, and a transient failure in either half still redelivers the whole put.
   */
  private void applyBatch(List<Applicable> chunk) {
    if (!holds.isEmpty()) {
      chunk = withoutHeldTails(chunk); // a held partition's tail waits for its head
      if (chunk.isEmpty()) {
        return;
      }
    }
    if (driftCooldown.isEmpty()) {
      applyChunk(chunk); // hot path: no table is cooling down
      return;
    }
    expireDriftCooldowns();
    if (driftCooldown.isEmpty()) {
      applyChunk(chunk);
      return;
    }
    List<Applicable> healthy = new ArrayList<>(chunk.size());
    List<Applicable> cooled = new ArrayList<>();
    for (Applicable a : chunk) {
      (driftCooldown.containsKey(a.event().table()) ? cooled : healthy).add(a);
    }
    if (cooled.isEmpty()) {
      applyChunk(chunk);
      return;
    }
    if (!healthy.isEmpty()) {
      applyChunk(healthy);
    }
    applyRecordByRecord(cooled);
  }

  /** Drop the cool-downs that expired by this put's clock (bounded by the table count). */
  private void expireDriftCooldowns() {
    java.util.Iterator<Map.Entry<String, DriftCooldown>> it = driftCooldown.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<String, DriftCooldown> entry = it.next();
      if (entry.getValue().expiresAtNanos() <= putNanos) {
        it.remove();
        log.info("Table {}: no further rejections for 60 s; batching resumed.", entry.getKey());
      }
    }
  }

  /**
   * Structural SQLSTATEs: DSQL rejects the statement SHAPE for the whole table, so every row of
   * it would fail the same way (the drift kinds of core/cdc.py {@code _DRIFT_BY_SQLSTATE}).
   * Per-value codes (class 22, 23505, 23514, 23503, 07006, 54000, 25P02) do not count -- one
   * bad value says nothing about the next row. Transient codes (40001 incl. DSQL OC000/OC001,
   * XX000, 08xxx, 57xxx, no SQLSTATE) never get here: they are retried, never quarantined.
   * Only the PATH depends on this set, never a row's fate. tests/test_rr_a7_drift_contract.py
   * holds every other {@code _DRIFT_BY_SQLSTATE} key, each with why it is not in it, so a code
   * added there must be classified here. Package-private for tests.
   */
  static boolean isStructuralDrift(String sqlState) {
    if (sqlState == null) {
      return false;
    }
    return switch (sqlState) {
      case "42703", // ADD_COLUMN: a column the target lacks (added or renamed)
          "42P01", // MISSING_TABLE: the target table is gone
          "3F000", // MISSING_TABLE: the target schema is gone
          "42P10", // KEY_CHANGE: the record key no longer matches the primary key
          "42804", // TYPE_CHANGE: a column's type changed
          "42883", // TYPE_CHANGE: no operator/function for the new type
          "23502", // DROP_COLUMN / NULLABILITY_CHANGE: a NOT NULL column got no value
          "428C9" // GENERATED_COLUMN: a value sent for a column the target generates
          -> true;
      default -> false;
    };
  }

  /** Put {@code event}'s table on the one-row-per-transaction path (or refresh its expiry). */
  private void armDriftCooldown(ChangeEvent event, String sqlState) {
    boolean any = event.isDelete() || "42P01".equals(sqlState) || "3F000".equals(sqlState);
    DriftCooldown prev =
        driftCooldown.put(
            event.table(), new DriftCooldown(putNanos + DRIFT_COOLDOWN_NANOS, any));
    if (prev == null) {
      log.info(driftCooldownStartMessage(any), event.table(), sqlState);
    }
  }

  /**
   * The INFO line that starts a table's cool-down. It names the end condition that holds at
   * that first rejection: under column drift a successful delete proves nothing, so only an
   * applied insert or update ends it; for a missing table/schema or a rejected delete any
   * applied row does. Placeholders: table name and SQLSTATE only, never a value (Property 7).
   */
  static String driftCooldownStartMessage(boolean anySuccessClears) {
    return "Table {}: Aurora DSQL rejected a row for a schema reason (SQLSTATE {}); applying "
        + "this table's rows one per transaction until "
        + (anySuccessClears
            ? "one of its rows is applied"
            : "one of its inserts or updates is applied (a delete does not prove the repair)")
        + ", or for 60 s with no further rejection. Other tables keep batching.";
  }

  /** End {@code event}'s table's cool-down when this applied row proves it recovered. */
  private void clearDriftCooldownOnSuccess(ChangeEvent event) {
    String table = event.table();
    DriftCooldown c = driftCooldown.get(table);
    if (c != null && (!event.isDelete() || c.anySuccessClears())) {
      driftCooldown.remove(table);
      log.info("Table {}: a row applied again; batching resumed.", table);
    }
  }

  /** Package-private view for tests: the tables currently cooling down. */
  Set<String> driftCooledTables() {
    return java.util.Collections.unmodifiableSet(driftCooldown.keySet());
  }

  /**
   * Apply one chunk in a single transaction, retrying transient
   * failures. On a permanent SQL failure, fall back to record-by-record apply so
   * the poison row is isolated to the DLQ and the healthy rows still commit.
   */
  private void applyChunk(List<Applicable> chunk) {
    Map<Long, Write> written = new HashMap<>();
    List<Applicable> own = onTheirOwnRows(chunk, written);
    try {
      retried(
          () -> {
            Connection conn = connection();
            applyChunkBatched(conn, own);
            conn.commit();
            return null;
          });
      writes.putAll(written);
      recordOps(chunk); // committed: count the chunk's per-table applied ops
    } catch (SQLException e) {
      rollbackQuietly();
      if (isTransient(e)) {
        // OCC / server-unavailable (40001 / XX000) budget exhausted or connectivity
        // issue: discard the (possibly half-open) connection so the next attempt truly
        // reconnects -- isValid() can pass on a stale socket -- then re-raise as a
        // RetriableException so Connect redelivers the whole batch (not a poison row).
        // Apply is idempotent, so a replay of the same offsets is safe.
        //
        // RetriableException (NOT ConnectException): WorkerSinkTask.deliverMessages()
        // catches RetriableException and pauses+redelivers the SAME batch on the next
        // poll; a plain ConnectException falls through to its fatal catch and KILLS
        // the task (offset never advances, CDC stalled until a manual restart). This
        // is retried INDEFINITELY until DSQL recovers -- it is NOT bounded by
        // errors.retry.timeout (that only wraps the conversion stage, never put()).
        // Do not "fix" this into a bounded/fail-fast retry: that would dead-letter
        // healthy rows during a routine reconnect (idle close / token expiry / worker
        // recycle) -- the exact data-loss mode this path exists to prevent.
        throw transientFailure(e);
      }
      // Permanent failure somewhere in the batch — find and isolate the poison
      // row(s); apply the rest. Single-row chunk → that row is the poison.
      if (chunk.size() == 1) {
        holdOrReport(chunk.get(0), e);
        return;
      }
      applyRecordByRecord(chunk);
    }
  }

  /** The WARN when a transaction changes more keys than {@link #writes} keeps. */
  static final String KEY_CHANGES_FORGOTTEN =
      "Table {}: one transaction changed the primary key of more than {} rows, more than the sink "
          + "keeps in memory. The key's type on Aurora DSQL keeps less than the source's, so two "
          + "rows can have had one key for a while, and one of them can be missing now. Run "
          + "Validation for this table.";

  /** Count a primary-key change of a key that rounds; true when it logged the WARN. */
  boolean countKeyChange(ChangeEvent event) {
    long[] rows = keyChanges.computeIfAbsent(event.table(), table -> new long[2]);
    if (rows[0] != event.sourceTsMs()) {
      rows[0] = event.sourceTsMs();
      rows[1] = 0;
    }
    if (++rows[1] != writesKept + 1L) {
      return false;
    }
    log.warn(KEY_CHANGES_FORGOTTEN, event.table(), writesKept);
    return true;
  }

  /** {@code chunk} with each change {@link #onItsOwnRow}; {@code written} gets its writes. */
  private List<Applicable> onTheirOwnRows(List<Applicable> chunk, Map<Long, Write> written) {
    List<Applicable> out = new ArrayList<>(chunk.size());
    for (Applicable a : chunk) {
      Applicable own = onItsOwnRow(a, written);
      if (own != null) {
        out.add(own);
      }
    }
    return out;
  }

  /**
   * {@code a}, unless it deletes a row that another source row wrote last: in {@code written}, the
   * writes of this transaction, or before it. Two source rows can have one stored key for a while,
   * as in an UPDATE that moves each row of a table to the next day, and the later one's row is the
   * one that is there. It stays ({@code null}), but the columns that its writes have left out can
   * still hold the large values of the deleted one: they are reset.
   */
  private Applicable onItsOwnRow(Applicable a, Map<Long, Write> written) {
    StoredRow row = a.row();
    if (row == null) {
      return a;
    }
    ChangeEvent event = a.event();
    if (!event.isDelete()) {
      noteWrite(row.key(), row, written);
      if (row.sourceKey() != null) {
        noteWrite(row.sourceKey(), row, written);
      }
      return a;
    }
    boolean bySourceKey = event.pkColumns().equals(event.sourceKeyColumns());
    Long key = bySourceKey ? row.sourceKey() : row.key();
    Write last = lastWrite(key, written);
    if (last == null || last.source() == row.source()) {
      return a;
    }
    return last.leftOut().isEmpty()
        ? null
        : new Applicable(a.record(), event.asReset(last.leftOut()), a.types(), null);
  }

  private void noteWrite(Long key, StoredRow row, Map<Long, Write> written) {
    List<String> leftOut = row.leftOut();
    Write last = lastWrite(key, written);
    if (!leftOut.isEmpty() && last != null && last.source() == row.source()) {
      leftOut = leftOut.stream().filter(last.leftOut()::contains).toList();
    }
    written.put(key, new Write(row.source(), leftOut));
  }

  private Write lastWrite(Long key, Map<Long, Write> written) {
    Write last = written.get(key);
    return last == null ? writes.get(key) : last;
  }

  /**
   * Replay a chunk one row at a time (each in its own transaction). Healthy rows
   * commit; a row that hits a permanent error is quarantined to the DLQ; a
   * transient error re-raises so Connect retries. Also the path of a cooled table's
   * rows (see {@link #applyBatch}); the first applied row of the kind that failed ends
   * that table's cool-down.
   */
  private void applyRecordByRecord(List<Applicable> chunk) {
    for (Applicable a : chunk) {
      if (!holds.isEmpty() && isHeldTail(a.record())) {
        continue; // its partition was held earlier in this chunk: fetched again later
      }
      try {
        commitOne(a);
        recordOps(a.event()); // committed this row: count its applied op
        if (!driftCooldown.isEmpty()) {
          clearDriftCooldownOnSuccess(a.event());
        }
      } catch (SQLException e) {
        rollbackQuietly();
        if (isTransient(e)) {
          // Transient: reconnect + re-raise as RetriableException so Connect
          // redelivers (see applyChunk for the full rationale). Not fatal.
          throw transientFailure(e);
        }
        holdOrReport(a, e);
      }
    }
  }

  // --- Unique conflicts: a change waits on its own partition (plugin v53) ----------------------

  /**
   * The INFO line when a change is held. Table, index name, partition and offset only, never a
   * value (Property 7). Package-private for tests.
   */
  static final String UNIQUE_HOLD_START =
      "Table {}: Aurora DSQL reported a conflict on unique index {} (SQLSTATE 23505) for the "
          + "change at partition {} offset {}; that partition is held until the earlier change "
          + "that frees the value (such as the old row's delete from a primary-key change) is "
          + "applied, for up to 5 min. Other partitions keep applying.";

  /** The INFO line when a held change applied. Package-private for tests. */
  static final String UNIQUE_HOLD_RESOLVED =
      "Table {}: the held change applied after {} s ({} attempts); partition {} resumed.";

  /** The WARN line before a held change is dead-lettered. Package-private for tests. */
  static final String UNIQUE_HOLD_EXPIRED =
      "Table {}: the conflict on unique index {} did not clear within 5 min, so the change at "
          + "partition {} offset {} is dead-lettered (a value the target already holds, or the "
          + "change that frees it is more than 5 min behind).";

  /** The DEBUG line when a later change of the same row replaces a conflicting one. */
  static final String UNIQUE_SUPERSEDED =
      "Table {}: the change at partition {} offset {} conflicted on unique index {} and a later "
          + "change of the same row in this batch replaces it; skipped.";

  /**
   * The INFO line when a held change is replaced by a later change of its row read one poll
   * further (the look-ahead), which ends its hold. Package-private for tests.
   */
  static final String UNIQUE_HOLD_REPLACED =
      "Table {}: a later change of the same row replaces the held change at partition {} offset "
          + "{}, so the hold on unique index {} ended and that partition continues.";

  /** The INFO line when a held partition is revoked (rebalance, stop). Package-private. */
  static final String UNIQUE_HOLD_DROPPED =
      "Table {}: partition {} was revoked while the change at offset {} was held; its commit "
          + "stayed at that change, so the partition's next owner reads it again.";

  /**
   * The WARN when a held change's try fails transiently (Aurora DSQL unreachable, a dropped
   * connection, a 40001 or XX000 past its retries). The put does not throw for it, so Connect
   * logs nothing; the line starts like the RetriableException Connect logs for any other
   * transient failure, the text the stall notice and the manual point to. SQLSTATE, table,
   * partition, offset and the next wait only, never a driver message (Property 7).
   * Package-private for tests.
   */
  static final String UNIQUE_HOLD_TRY_FAILED =
      "DSQL apply failed (transient sqlstate={}); the sink tries the change held on table {} at "
          + "partition {} offset {} again in {} ms, less often (up to every 10 s) while this "
          + "lasts, and this time does not count against its 5 min.";

  /**
   * How often, at most, {@link #UNIQUE_HOLD_TRY_FAILED} repeats while the tries keep failing
   * (Connect's default offset-commit interval, about how often it logged the RetriableException
   * a failed try threw before G25). Package-private for tests.
   */
  static final long UNIQUE_HOLD_TRY_FAILED_LOG_NANOS = TimeUnit.SECONDS.toNanos(60);

  private static TopicPartition partitionOf(SinkRecord record) {
    return new TopicPartition(record.topic(), record.kafkaPartition());
  }

  /** True when {@code record} is at or after its partition's hold: not written in this put. */
  private boolean isHeldTail(SinkRecord record) {
    UniqueHold hold = holds.get(partitionOf(record));
    return hold != null && record.kafkaOffset() >= hold.offset;
  }

  /** {@code chunk} without its held partitions' tails ({@code chunk} itself when none). */
  private List<Applicable> withoutHeldTails(List<Applicable> chunk) {
    List<Applicable> out = null;
    for (int i = 0; i < chunk.size(); i++) {
      Applicable a = chunk.get(i);
      if (isHeldTail(a.record())) {
        if (out == null) {
          out = new ArrayList<>(chunk.subList(0, i));
        }
      } else if (out != null) {
        out.add(a);
      }
    }
    return out == null ? chunk : out;
  }

  /**
   * The pre-parse skip of {@link #put}: a held tail, an offset already refused ahead, or -- in
   * a redelivery -- a released partition's record at or after its cap.
   */
  private boolean skipHeldOrRefused(SinkRecord record) {
    if (!holds.isEmpty() && isHeldTail(record)) {
      return true;
    }
    if (!releasedCaps.isEmpty()) {
      Long cap = releasedCaps.get(partitionOf(record));
      if (cap != null && record.kafkaOffset() >= cap) {
        return true;
      }
    }
    if (refusedAhead.isEmpty()) {
      return false;
    }
    Set<Long> refused = refusedAhead.get(partitionOf(record));
    return refused != null && refused.contains(record.kafkaOffset());
  }

  /**
   * True when a change {@code e} rejected may be freed by another change: a unique violation
   * (23505) of an insert or update, with deletes applied (else the freeing delete never comes).
   * Not the composite-key cause of a re-keyed table (an UPDATE of its leading key column whose
   * old key is unknown, before the source-key index is valid): nothing ever frees that one, so
   * it is dead-lettered at once as before. Package-private for tests.
   */
  boolean holdable(ChangeEvent event, SQLException e) {
    return UNIQUE_VIOLATION_SQLSTATE.equals(e.getSQLState())
        && !event.isDelete()
        && config.deleteEnabled()
        && !(event.hasSourceKey() && event.oldKeyUnknown() && !event.isMove());
  }

  /**
   * The fate of a change Aurora DSQL rejected for good on its own (one row per transaction).
   *
   * <p>Any rejection but a holdable unique violation ({@link #holdable}) is dead-lettered
   * exactly as before ({@link #reportOrThrow(SinkRecord, ChangeEvent, SQLException)}).
   *
   * <p>A holdable one has usually met the old image of a row whose change has not applied yet:
   * Debezium replicates an UPDATE of the primary key as a delete of the old key and an insert
   * of the new key, records keyed by different keys land on different partitions, and nothing
   * orders partitions against each other; Aurora DSQL checks a unique index at once (deferral
   * is for foreign keys only), so the insert fails while the old row still holds its values.
   * The same goes for a unique value passed from one row to another. So:
   *
   * <ul>
   *   <li>on a table that is not re-keyed, a LATER change of the same row on the same
   *       partition in this put that replaces it entirely (a plain delete, or an upsert of the
   *       same column set) makes it moot: it is skipped, not dead-lettered (the image a re-run
   *       of a landed XX000 commit repeats, G22, or an older image replayed onto a target that
   *       already holds a later one). A known limit: the row keeps its current values until
   *       that later change applies, so a change of ANOTHER row between the two on the
   *       partition that needs a value the skipped change would have freed is held with the
   *       later change in its tail, and dead-lettered once its budget runs out (as on v52,
   *       which dead-lettered both): never lost silently. The same goes for a head the
   *       look-ahead below finds replaced;</li>
   *   <li>otherwise its partition is held: nothing at or after it on that partition is
   *       written (its tail is fetched again), the committed offset stays at or below it
   *       ({@link #preCommit}), and it is tried alone at the end of each put
   *       ({@link #resolveDueHolds}) until it applies or, {@link #UNIQUE_HOLD_BUDGET_NANOS}
   *       after its first rejection (or after this task's last transient failure, whichever is
   *       later), is dead-lettered with its real reason. Other partitions keep applying. On a
   *       table that is not re-keyed the partition is first read one poll further
   *       ({@link #endLookaheads}): the change that frees the value can be a later change of
   *       the held row itself on the same partition (a primary-key change and its reversal, or
   *       an older image replayed after a restart or a re-read of the stream), and a pause would
   *       keep it from ever arriving. Only then -- and at once for a move or a re-keyed table --
   *       is Connect asked to rewind the partition to it and pause it.</li>
   * </ul>
   */
  private void holdOrReport(Applicable a, SQLException e) {
    SinkRecord record = a.record();
    ChangeEvent event = a.event();
    if (!holdable(event, e)) {
      reportOrThrow(record, event, e);
      return;
    }
    String constraint = constraintName(e);
    if (!event.hasSourceKey() && !event.isMove() && supersededInPut(a)) {
      log.debug(
          UNIQUE_SUPERSEDED, event.table(), record.kafkaPartition(), record.kafkaOffset(),
          constraint);
      return;
    }
    TopicPartition tp = partitionOf(record);
    if (holds.containsKey(tp)) {
      // Only a record below its partition's hold gets here (a redelivered one): as before.
      reportOrThrow(record, event, e);
      return;
    }
    long offset = record.kafkaOffset();
    UniqueHold hold = new UniqueHold(a, offset, putNanos, constraint);
    holds.put(tp, hold);
    for (SinkRecord refused : putRefused) {
      if (refused.kafkaOffset() > offset && tp.equals(partitionOf(refused))) {
        refusedAhead.computeIfAbsent(tp, k -> new HashSet<>()).add(refused.kafkaOffset());
      }
    }
    if (!event.hasSourceKey() && !event.isMove()) {
      // Not paused yet: the next poll of this partition may carry a later change of this row
      // that replaces it (see endLookaheads). Nothing at or after it is written meanwhile.
      hold.lookahead = true;
      long frontier = offset;
      for (SinkRecord r : putRecords) {
        if (r.kafkaOffset() > frontier && tp.equals(partitionOf(r))) {
          frontier = r.kafkaOffset();
        }
      }
      hold.frontier = frontier;
    } else {
      pauseHeld(tp, hold);
    }
    recordLag(event); // the wait shows as replication lag on its table (see flush)
    log.info(UNIQUE_HOLD_START, event.table(), constraint, tp.partition(), offset);
  }

  /** Rewind {@code tp} to its hold and pause it. */
  private void pauseHeld(TopicPartition tp, UniqueHold hold) {
    hold.lookahead = false;
    context.offset(tp, hold.offset);
    context.pause(tp);
    pausedByHold.add(tp);
  }

  /**
   * End the one-poll look-ahead of each hold whose partition brought records past what the put
   * that made it carried ({@code seen}, in offset order, none of them written). A later change
   * of the held row among them that replaces it entirely ({@link #replaces}) makes the head moot:
   * the hold ends, and once the put returns normally the partition is rewound past the head
   * ({@link #releaseEndedHolds}), so those records are fetched again and applied in order --
   * after the rest of this put, whose chunks can still fail transiently, has been written.
   * Otherwise the partition is rewound to the hold and paused. A record that does not parse
   * here is only skipped (it is fetched again and handled as ever).
   */
  private void endLookaheads(Map<TopicPartition, List<SinkRecord>> seen) {
    for (Map.Entry<TopicPartition, List<SinkRecord>> entry : seen.entrySet()) {
      TopicPartition tp = entry.getKey();
      UniqueHold hold = holds.get(tp);
      if (hold == null || !hold.lookahead || hold.ended != null) {
        continue;
      }
      boolean superseded = false;
      for (SinkRecord r : entry.getValue()) {
        if (r.value() == null) {
          continue; // a tombstone applies nothing, so it replaces nothing (see put)
        }
        ChangeEvent le;
        try {
          le = asFullLoadSends(r, DebeziumEvents.parse(r, targetKeys), putNanos);
        } catch (RuntimeException e) {
          continue;
        }
        if (replaces(hold.head, r, le) && !keepsItsRow(r, le, putNanos)) {
          superseded = true;
          break;
        }
      }
      if (superseded) {
        hold.end(HoldEnd.REPLACED, putNanos);
      } else {
        pauseHeld(tp, hold);
      }
    }
  }

  /**
   * True when this put holds a LATER change of {@code failing}'s row on its partition that
   * replaces it entirely: a plain delete (not a delete that spares a row), or a plain upsert
   * rendering the same SQL (the same column set, so a partial image never replaces a full one).
   * A change below its partition's hold gets here only in Connect's redelivery of the put that
   * made the hold, whose later changes of that partition are then the hold's tail, skipped
   * unparsed: they are looked at too ({@link #heldTailInPut}), so the redelivery skips the
   * change again, as the put did the first time, instead of dead-lettering it. Tables that are
   * not re-keyed only (the caller checks). Linear; the error path only.
   */
  private boolean supersededInPut(Applicable failing) {
    for (Applicable later : putBatch) {
      if (replaces(failing, later.record(), later.event())) {
        return true;
      }
    }
    if (holds.containsKey(partitionOf(failing.record()))) {
      for (Applicable later : heldTailInPut()) {
        if (replaces(failing, later.record(), later.event())) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * This put's records at or after their partition's hold, parsed once per put and only when
   * {@link #supersededInPut} needs them. One that does not parse is left out: it is fetched
   * again with its partition and handled as ever.
   */
  private List<Applicable> heldTailInPut() {
    if (putHeldTail == null) {
      List<Applicable> tail = new ArrayList<>();
      for (SinkRecord r : putRecords) {
        if (isHeldTail(r) && r.value() != null) { // a tombstone replaces nothing (see put)
          try {
            ChangeEvent event =
                asFullLoadSends(r, DebeziumEvents.parse(r, targetKeys), putNanos);
            if (!keepsItsRow(r, event, putNanos)) {
              tail.add(new Applicable(r, event));
            }
          } catch (RuntimeException e) {
            // not a replacement: fetched again with its partition
          }
        }
      }
      putHeldTail = tail;
    }
    return putHeldTail;
  }

  /**
   * True when {@code le} (record {@code lr}) is a LATER change of {@code failing}'s row on its
   * partition -- never an earlier one -- that replaces it entirely: a plain delete (not a delete
   * that spares a row), or a plain upsert rendering the same SQL (the same column set, so a
   * partial image never replaces a full one). The rule of {@link #supersededInPut} and
   * {@link #endLookaheads}.
   *
   * <p>The row is matched by the equality of {@link #byContent}, as in {@link #dedupeRunByPk},
   * not by the looser {@link #rowIdentity}: a false match would skip a change that still has to
   * be written, a missed one leaves it to the hold or the dead-letter path. The sink's third
   * row-key rule is {@link DebeziumEvents#sameKey}. Package-private for unit tests.
   */
  static boolean replaces(Applicable failing, SinkRecord lr, ChangeEvent le) {
    SinkRecord fr = failing.record();
    ChangeEvent fe = failing.event();
    if (lr.kafkaOffset() <= fr.kafkaOffset()
        || !java.util.Objects.equals(lr.topic(), fr.topic())
        || !java.util.Objects.equals(lr.kafkaPartition(), fr.kafkaPartition())) {
      return false;
    }
    if (le.hasSourceKey()
        || le.isMove()
        || !le.table().equals(fe.table())
        || !byContent(le.pkValues()).equals(byContent(fe.pkValues()))) {
      return false;
    }
    if (le.isDelete()) {
      return le.unlessColumns() == null;
    }
    return renderSql(le).equals(renderSql(fe));
  }

  /**
   * Try every due hold alone, one row in one transaction (the same retry as a row of
   * {@link #applyRecordByRecord}), in the order the holds were made. Applied: the hold ends and
   * its partition is rewound past it and resumed when the put returns. Rejected again by a
   * unique index within the budget: tried again after a doubling wait (500 ms up to 10 s). Past
   * the budget, or rejected for another reason: dead-lettered exactly as before, and released
   * the same way. A transient failure does not fail the put -- every write of it has already
   * committed, and redelivering the batch would only repeat them: the hold stays, the
   * connection is dropped, every hold is tried again after a wait that doubles from 500 ms up
   * to 10 s while the tries keep failing ({@link #unansweredTries}), the failure is logged
   * ({@link #logUnansweredTry}), and the time does not count against the budget
   * ({@link #lastTransientNanos}). While holds remain, the next poll is bounded so an idle task
   * comes back to try them, and each paused partition's rewind is re-issued. Never sleeps.
   */
  private void resolveDueHolds() {
    long now = nanoTime();
    for (Map.Entry<TopicPartition, UniqueHold> entry : holds.entrySet()) {
      UniqueHold hold = entry.getValue();
      if (hold.ended != null || now < hold.nextNanos) {
        continue;
      }
      TopicPartition tp = entry.getKey();
      ChangeEvent event = hold.head.event();
      try {
        commitOne(hold.head);
      } catch (SQLException e) {
        rollbackQuietly();
        if (isTransient(e)) {
          discardConnection();
          lastTransientNanos = nanoTime();
          unansweredTries++;
          long retryIn = holdWaitNanos(unansweredTries);
          for (UniqueHold other : holds.values()) {
            other.nextNanos = Math.max(other.nextNanos, now + retryIn); // the others meet it too
          }
          logUnansweredTry(tp, hold, e, retryIn, now);
          recordLag(event);
          break;
        }
        unansweredTries = 0; // Aurora DSQL answered
        boolean unique = UNIQUE_VIOLATION_SQLSTATE.equals(e.getSQLState());
        if (unique
            && now - Math.max(hold.firstNanos, lastTransientNanos) < UNIQUE_HOLD_BUDGET_NANOS) {
          hold.attempts++;
          hold.nextNanos = now + holdWaitNanos(hold.attempts);
          recordLag(event);
          log.debug(
              "Table {}: the held change at partition {} offset {} still conflicts on unique "
                  + "index {} (attempt {}).",
              event.table(), tp.partition(), hold.offset, hold.constraint, hold.attempts);
          continue;
        }
        if (unique) {
          log.warn(UNIQUE_HOLD_EXPIRED, event.table(), hold.constraint, tp.partition(), hold.offset);
        }
        reportOrThrow(hold.head.record(), event, e); // the unchanged dead letter and reason
        hold.end(HoldEnd.DEAD_LETTERED, now);
        continue;
      }
      unansweredTries = 0;
      recordOps(event); // committed the held row: count its applied op
      if (!driftCooldown.isEmpty()) {
        clearDriftCooldownOnSuccess(event);
      }
      hold.end(HoldEnd.APPLIED, now);
    }
    long wait = Long.MAX_VALUE;
    for (Map.Entry<TopicPartition, UniqueHold> entry : holds.entrySet()) {
      UniqueHold hold = entry.getValue();
      if (hold.ended != null) {
        continue;
      }
      if (!hold.lookahead) {
        context.offset(entry.getKey(), hold.offset); // idempotent
      }
      wait = Math.min(wait, hold.nextNanos - now);
    }
    if (wait == Long.MAX_VALUE) {
      return; // no hold waits any more
    }
    long waitMs = TimeUnit.NANOSECONDS.toMillis(Math.max(0L, wait));
    context.timeout(
        Math.max(1L, Math.min(waitMs, TimeUnit.NANOSECONDS.toMillis(UNIQUE_HOLD_MAX_WAIT_NANOS))));
  }

  /**
   * Release every hold that ended -- in this put, or in a put that threw before it -- now that
   * this put returns normally: rewind its partition past the head and resume it, capping the
   * commit until that rewind has run. Nothing can fail after this, so Connect never redelivers
   * a released partition's later records ahead of its never-written tail.
   */
  private void releaseEndedHolds() {
    if (holds.isEmpty()) {
      return;
    }
    java.util.Iterator<Map.Entry<TopicPartition, UniqueHold>> it = holds.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<TopicPartition, UniqueHold> entry = it.next();
      UniqueHold hold = entry.getValue();
      if (hold.ended == null) {
        continue;
      }
      TopicPartition tp = entry.getKey();
      it.remove();
      release(tp, hold);
      ChangeEvent event = hold.head.event();
      if (hold.ended == HoldEnd.APPLIED) {
        log.info(
            UNIQUE_HOLD_RESOLVED,
            event.table(),
            TimeUnit.NANOSECONDS.toSeconds(Math.max(0L, hold.endedNanos - hold.firstNanos)),
            hold.attempts + 1,
            tp.partition());
      } else if (hold.ended == HoldEnd.REPLACED) {
        log.info(UNIQUE_HOLD_REPLACED, event.table(), tp.partition(), hold.offset, hold.constraint);
      } // DEAD_LETTERED: its WARN and the quarantine line were logged when it was decided
    }
  }

  /** The wait after the {@code attempts}-th failed try: 500 ms, doubling, capped at 10 s. */
  static long holdWaitNanos(int attempts) {
    int doublings = Math.max(0, Math.min(attempts - 1, 20));
    return Math.min(UNIQUE_HOLD_FIRST_WAIT_NANOS << doublings, UNIQUE_HOLD_MAX_WAIT_NANOS);
  }

  /**
   * Log {@link #UNIQUE_HOLD_TRY_FAILED} for a held change's try that failed transiently with
   * {@code e}, the next try {@code retryInNanos} away: on the first such try since one Aurora
   * DSQL answered, then at most once per {@link #UNIQUE_HOLD_TRY_FAILED_LOG_NANOS} while they
   * keep failing. Package-private for tests; true when it logged.
   */
  boolean logUnansweredTry(
      TopicPartition tp, UniqueHold hold, SQLException e, long retryInNanos, long now) {
    if (unansweredTries > 1 && now - unansweredLoggedNanos < UNIQUE_HOLD_TRY_FAILED_LOG_NANOS) {
      return false;
    }
    unansweredLoggedNanos = now;
    log.warn(
        UNIQUE_HOLD_TRY_FAILED, e.getSQLState(), hold.head.event().table(), tp.partition(),
        hold.offset, TimeUnit.NANOSECONDS.toMillis(retryInNanos));
    return true;
  }

  /** Rewind {@code tp} past its released hold and resume it; cap its commit until then. */
  private void release(TopicPartition tp, UniqueHold hold) {
    long next = hold.offset + 1;
    releasedCaps.put(tp, next);
    context.offset(tp, next);
    if (pausedByHold.remove(tp)) {
      context.resume(tp);
    }
  }

  /**
   * The offsets Connect may commit: the current ones, with every held partition capped at its
   * hold (and a just-released one at the record after it until its rewind has run), so a
   * restart, a rebalance or a crash re-reads the held change and its tail -- at least once, in
   * order, idempotent. With no hold this is exactly the default (flush, then the same map).
   */
  @Override
  public Map<TopicPartition, OffsetAndMetadata> preCommit(
      Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
    Map<TopicPartition, OffsetAndMetadata> offsets = super.preCommit(currentOffsets);
    if (holds.isEmpty() && releasedCaps.isEmpty() && refusedAhead.isEmpty()) {
      return offsets; // hot path: the same map
    }
    Map<TopicPartition, OffsetAndMetadata> capped = new HashMap<>(offsets);
    for (Map.Entry<TopicPartition, UniqueHold> entry : holds.entrySet()) {
      cap(capped, entry.getKey(), entry.getValue().offset);
    }
    for (Map.Entry<TopicPartition, Long> entry : releasedCaps.entrySet()) {
      cap(capped, entry.getKey(), entry.getValue());
    }
    // An offset refused ahead of a hold is never fetched again once the commit passes it.
    java.util.Iterator<Map.Entry<TopicPartition, Set<Long>>> it =
        refusedAhead.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<TopicPartition, Set<Long>> entry = it.next();
      OffsetAndMetadata committed = capped.get(entry.getKey());
      if (committed != null) {
        entry.getValue().removeIf(o -> o < committed.offset());
      }
      if (entry.getValue().isEmpty()) {
        it.remove();
      }
    }
    return capped;
  }

  private static void cap(Map<TopicPartition, OffsetAndMetadata> offsets, TopicPartition tp, long max) {
    OffsetAndMetadata current = offsets.get(tp);
    if (current != null && current.offset() > max) {
      offsets.put(tp, new OffsetAndMetadata(max, current.metadata()));
    }
  }

  /**
   * Resume a partition a hold had paused but no longer holds (a rebalance dropped its hold;
   * Connect pauses again a partition the task paused when it is assigned back).
   */
  @Override
  public void open(Collection<TopicPartition> partitions) {
    if (pausedByHold.isEmpty()) {
      return;
    }
    Set<TopicPartition> assigned = context.assignment();
    java.util.Iterator<TopicPartition> it = pausedByHold.iterator();
    while (it.hasNext()) {
      TopicPartition tp = it.next();
      if (!holds.containsKey(tp)
          && (partitions.contains(tp) || (assigned != null && assigned.contains(tp)))) {
        context.resume(tp);
        it.remove();
      }
    }
  }

  /**
   * Drop the holds of revoked partitions: their commit was already capped at the hold, so the
   * next owner reads the held change again.
   */
  @Override
  public void close(Collection<TopicPartition> partitions) {
    writes.clear(); // the partitions' next owner writes their rows
    for (TopicPartition tp : partitions) {
      UniqueHold hold = holds.remove(tp);
      if (hold != null) {
        log.info(UNIQUE_HOLD_DROPPED, hold.head.event().table(), tp.partition(), hold.offset);
      }
      refusedAhead.remove(tp);
      releasedCaps.remove(tp);
    }
  }

  /** Package-private view for tests: the held partitions and their hold offsets. */
  Map<TopicPartition, Long> heldOffsets() {
    Map<TopicPartition, Long> out = new java.util.LinkedHashMap<>();
    for (Map.Entry<TopicPartition, UniqueHold> entry : holds.entrySet()) {
      out.put(entry.getKey(), entry.getValue().offset);
    }
    return out;
  }

  /**
   * The constraint Aurora DSQL named in a rejection (an identifier, never a value), or
   * {@code "(unnamed)"}. Package-private for tests.
   */
  static String constraintName(Throwable cause) {
    for (Throwable current = cause; current != null; current = current.getCause()) {
      if (current instanceof PSQLException psql) {
        ServerErrorMessage server = psql.getServerErrorMessage();
        if (server != null && server.getConstraint() != null && !server.getConstraint().isEmpty()) {
          return server.getConstraint();
        }
      }
      if (current.getCause() == current) {
        break;
      }
    }
    return "(unnamed)";
  }

  /**
   * Return the name of the first column whose value exceeds DSQL's per-value byte limit before
   * any write, or {@code null} if all values may be sent. Only a {@code byte[]} (bytea) is
   * checked, by its {@link #encodedBytes}. The rule per type, from Aurora DSQL's "Supported data
   * types" page
   * (https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html)
   * and, for text, a live measurement (2026-11-07, with an incompressible control):
   *
   * <ul>
   *   <li><b>bytea</b>: 1 MiB of RAW bytes, with no compression (measured: 1.05 MiB of random
   *       bytes and 1.5 MiB of zero bytes were both refused). Refused above it, here.
   *   <li><b>text</b>: 1 MiB of STORED bytes, after Aurora DSQL's compression. Measured: random
   *       base64 text (incompressible, stored at its raw size) was accepted at 0.95 MiB and
   *       refused at 1.05 MiB; "x" repeated 8 MiB was stored in 32,915 bytes; JSON-shaped text of
   *       1.5 MiB was stored in 807,991 bytes, and at 3 MiB refused; random-word prose of 1.5 MiB
   *       was refused (DSQL's compressor is weaker than zlib). The page documents the compression
   *       but not which size binds text, hence the measurement. So a String is never sized here:
   *       the sink cannot tell how well Aurora DSQL compresses it.
   *   <li><b>json / jsonb</b>, and a PostgreSQL array the sink renders as jsonb
   *       ({@link DebeziumTypeConverter#pgArrayAsJsonb}): the page says the 1 MiB limit applies
   *       to the COMPRESSED size (measured: 1.5 MiB stored, 3 MiB refused). These arrive as a
   *       {@link org.postgresql.util.PGobject} and are never sized here.
   * </ul>
   *
   * <p>Text and JSON are sent as they are and DSQL decides, as it does for Full Load, which
   * sends such values the same way; a real rejection (54000, the same message on a multi-row
   * upsert, its conflict update and a plain UPDATE) dead-letters that one row on the per-row
   * path, naming the column when the row shows which it is ({@link #valueLimitNote}). Refusing
   * them here would dead-letter, on CDC only, values Full Load loads. Numbers, booleans and
   * timestamps are small. The chunk byte budget still counts every text, PGobject text and
   * bytea by its raw bytes ({@link #estimateValueBytes}). Package-private for tests.
   */
  static String oversizedColumn(ChangeEvent event) {
    if (event.isDelete()) {
      return null; // deletes carry only PK values, never a large payload
    }
    List<String> cols = event.columns();
    List<Object> vals = event.values();
    for (int i = 0; i < vals.size(); i++) {
      Object v = vals.get(i);
      if (v instanceof byte[] && encodedBytes(v) > DSQL_MAX_VALUE_BYTES) {
        return i < cols.size() ? cols.get(i) : ("column[" + i + "]");
      }
    }
    return null;
  }

  /**
   * Aurora DSQL's rejection of ONE value over its 1 MiB per-value limit, SQLSTATE 54000:
   * "datatype limit greater than 1048576 bytes not supported for &lt;type&gt;". Measured for text,
   * json, jsonb and bytea, on a single-row insert, a multi-row upsert (its insert and its
   * conflict update) and a plain UPDATE. It names the TYPE, never the column. Any other 54000
   * (the transaction, row or key size) and any other limit (varchar's 65535 bytes) do not match.
   */
  private static final Pattern VALUE_LIMIT =
      Pattern.compile(
          "datatype limit greater than " + DSQL_MAX_VALUE_BYTES
              + " bytes not supported for (\\w+)",
          Pattern.CASE_INSENSITIVE);

  /**
   * What a {@link #VALUE_LIMIT} rejection of {@code event}'s own statement adds to its
   * dead-letter reason: the column, in the size guard's format ("Value for column
   * '&lt;name&gt;' ...", which the control plane reads -- core/cdc_dlq.py
   * {@code oversized_column_from_reason} -- to pre-tick the column to stop capturing), its type
   * and its size as sent; or {@code ""}. A column is named only when exactly ONE value of the
   * row has the named type and an encoded size over 1 MiB (a stored size over 1 MiB implies a
   * raw size over 1 MiB): text is a {@code String}, json and jsonb a json or jsonb
   * {@link org.postgresql.util.PGobject} (the sink binds every JSON document as json, also into
   * a jsonb column, and an array as jsonb), bytea a {@code byte[]}. With none or several
   * candidates no column is named, and the operator chooses. Names, types and sizes only, never
   * a value (Property 7). Package-private for tests.
   */
  static String valueLimitNote(ChangeEvent event, String sqlState, String message) {
    if (event.isDelete() || !"54000".equals(sqlState) || message == null) {
      return "";
    }
    java.util.regex.Matcher limit = VALUE_LIMIT.matcher(message);
    if (!limit.find()) {
      return "";
    }
    String type = limit.group(1).toLowerCase(java.util.Locale.ROOT);
    List<String> cols = event.columns();
    List<Object> vals = event.values();
    int found = -1;
    for (int i = 0; i < vals.size() && i < cols.size(); i++) {
      Object v = vals.get(i);
      if (holdsValueOfType(v, type) && encodedBytes(v) > DSQL_MAX_VALUE_BYTES) {
        if (found >= 0) {
          return ""; // several candidates: name none rather than guess
        }
        found = i;
      }
    }
    if (found < 0) {
      return "";
    }
    return " -- Value for column '" + cols.get(found) + "' (" + type + ", "
        + encodedBytes(vals.get(found)) + " bytes sent) exceeds DSQL's " + DSQL_MAX_VALUE_BYTES
        + "-byte limit as stored. This row cannot be stored as-is and is never retried: "
        + "exclude the column at capture and keep the value outside the database.";
  }

  /** Whether {@code v} is how the sink binds a value of the Aurora DSQL type {@code type}. */
  private static boolean holdsValueOfType(Object v, String type) {
    return switch (type) {
      case "text" -> v instanceof String;
      case "bytea" -> v instanceof byte[];
      case "json", "jsonb" ->
          v instanceof org.postgresql.util.PGobject pg
              && ("json".equals(pg.getType()) || "jsonb".equals(pg.getType()));
      default -> false;
    };
  }

  /**
   * What a {@code 22001} or {@code 22003} rejection of {@code event}'s own statement adds to its
   * dead-letter reason: each column whose value its Aurora DSQL column cannot hold (the first
   * six), with its type ({@link ValueRange#note}: {@code  [column: "amount" numeric(18,6)]}), or
   * {@code ""}.
   * Aurora DSQL's "numeric field overflow", "integer out of range" and "value too long for type
   * character varying(n)" never name the column, and name only the first of several (measured
   * live). Names and types only, never a value (Property 7). Package-private for tests.
   *
   * <p>Runs only for a row Aurora DSQL already refused, after its transaction was rolled back:
   * the table's column ranges are read once per table ({@link #columnRanges}), in ONE attempt
   * that fails open -- an unreadable catalog names no column, and is never retried here nor
   * turned into a redelivery. {@code ""} for a delete, any other SQLSTATE and a value no rule
   * proves out of range. A column whose name holds a {@code '|'} (the reason's section
   * separator, which the control plane splits on) is left out; the others are still named.
   *
   * <p>It names the first {@link #UNFIT_NOTE_MAX_COLUMNS}, in column order: the CDC step's
   * banner names no more per group, and the control plane keeps only the first 2,000
   * characters of a reason, so a longer note would push its own closing {@code ']'} and the
   * {@code " | pk:"} after it out of that window (six names of 63 bytes, quotes doubled, with
   * the longest type still leave them well inside it).
   */
  String unfitColumnNote(ChangeEvent event, String sqlState) {
    if (event.isDelete()
        || !(ValueRange.OUT_OF_RANGE_SQLSTATE.equals(sqlState)
            || ValueRange.TOO_LONG_SQLSTATE.equals(sqlState))) {
      return "";
    }
    try {
      Map<String, ValueRange.ColumnRange> ranges = columnRanges(event.table());
      if (ranges.isEmpty()) {
        return "";
      }
      return ValueRange.note(
          ValueRange.unfitColumns(event, ranges, sqlState).stream()
              .filter(u -> u.column().indexOf('|') < 0)
              .limit(UNFIT_NOTE_MAX_COLUMNS)
              .toList());
    } catch (RuntimeException e) {
      return ""; // naming the column must never cost the dead letter
    }
  }

  /**
   * The column ranges of {@code table}, from this task's cache or read once
   * ({@link #readColumnRanges}); empty when they are unknown. Read again after
   * {@link ValueFit#RECHECK_BEFORE_REFUSE_NANOS}, or {@link ValueFit#UNKNOWN_RETRY_NANOS}
   * after a failed read. Every use names the columns of a row Aurora DSQL just refused, as
   * {@link #valueFitRefusal} re-reads before it refuses: a table recreated wider out of band
   * (the recreate runbook) must not be named with the type it no longer has. At most one read
   * per table per 30 s, on the dead-letter path only.
   */
  private Map<String, ValueRange.ColumnRange> columnRanges(String table) {
    long now = nanoTime();
    ColumnRanges entry = columnRanges.get(table);
    if (entry != null && now - entry.loadedAt() < entry.lifeNanos()) {
      return entry.ranges();
    }
    Map<String, ValueRange.ColumnRange> loaded = readColumnRanges(table);
    ColumnRanges fresh =
        loaded == null
            ? new ColumnRanges(Map.of(), now, ValueFit.UNKNOWN_RETRY_NANOS)
            : new ColumnRanges(Map.copyOf(loaded), now, ValueFit.RECHECK_BEFORE_REFUSE_NANOS);
    columnRanges.put(table, fresh);
    return fresh.ranges();
  }

  /**
   * ONE attempt at {@link #loadColumnRanges} for a {@code schema.table} target, or {@code null}
   * when it fails or the table is not visible. No {@link OccRetry} and no
   * {@link RetriableException}: this is a dead letter's annotation, so any failure -- a
   * transient one included -- rolls back and names no column (the next write reconnects as
   * usual). SQLSTATE only in the DEBUG line (Property 7).
   */
  private Map<String, ValueRange.ColumnRange> readColumnRanges(String table) {
    String[] key = ValueFit.catalogKey(table);
    if (key == null) {
      return null;
    }
    try {
      return loadColumnRanges(key[0], key[1]);
    } catch (SQLException | RuntimeException e) {
      if (e instanceof RuntimeException) {
        discardConnection(); // the driver's state is unknown
      } else {
        rollbackQuietly();
      }
      log.debug(
          "Column ranges of table {} could not be read; its dead letter names no column "
              + "(sqlstate={})",
          table,
          e instanceof SQLException s ? s.getSQLState() : null);
      return null;
    }
  }

  /**
   * One bounded {@code information_schema.columns} read ({@link ValueRange#CATALOG_SQL}) of
   * what each column of one table can hold, committed at once. Returns {@code null} when the
   * table is not visible (0 rows). Package-private and overridable: the offline test seam.
   */
  Map<String, ValueRange.ColumnRange> loadColumnRanges(String schema, String table)
      throws SQLException {
    Connection conn = connection();
    Map<String, ValueRange.ColumnRange> out = new HashMap<>();
    int rows = 0;
    try (PreparedStatement ps = conn.prepareStatement(ValueRange.CATALOG_SQL)) {
      ps.setString(1, schema);
      ps.setString(2, table);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          rows++;
          ValueRange.ColumnRange range =
              ValueRange.ColumnRange.of(
                  rs.getString(2), intOrNull(rs, 3), intOrNull(rs, 4), intOrNull(rs, 5));
          if (range != null) {
            out.put(rs.getString(1), range);
          }
        }
      }
    }
    conn.commit(); // end the read transaction: the next write starts its own
    return rows == 0 ? null : out;
  }

  /**
   * The value-free reason to refuse {@code event} because its target column would change one
   * of its numbers, or {@code null} (the common case). Package-private for tests.
   *
   * <p>Steady-state cost per event: one cache lookup, then per NUMBER value one map lookup
   * and O(1) compares, with no allocation while every value fits. A refusal computed from an
   * entry older than {@link ValueFit#RECHECK_BEFORE_REFUSE_NANOS} re-reads the table first, so
   * a column recreated wider out of band does not keep refusing values that now fit.
   */
  String valueFitRefusal(SinkRecord record, ChangeEvent event, long nowNanos) {
    if (event.isDelete()) {
      return null;
    }
    String table = event.table();
    Map<String, ValueFit.TargetType> cols = targetTypes.get(table, nowNanos);
    if (cols.isEmpty()) {
      return null;
    }
    String refusal = ValueFit.refusal(event, cols, record, DsqlSinkTask::isVariableScaleSource);
    if (refusal != null
        && targetTypes.ageNanos(table, nowNanos) > ValueFit.RECHECK_BEFORE_REFUSE_NANOS) {
      targetTypes.invalidate(table);
      cols = targetTypes.get(table, nowNanos);
      refusal =
          cols.isEmpty()
              ? null
              : ValueFit.refusal(event, cols, record, DsqlSinkTask::isVariableScaleSource);
    }
    return refusal;
  }

  /**
   * The cache loader: the column types of a {@code schema.table} target ({@link ValueFit.Kind}),
   * or {@code null} when they are unknown. Mirrors the apply
   * path's failure semantics: a 40001 or an XX000 is retried ({@link OccRetry}); a transient
   * failure -- including a 40001 or XX000 whose budget ran out -- discards the connection and
   * throws a {@link RetriableException} so Connect redelivers the batch (a transient failure
   * never fails open); any other failure FAILS OPEN -- the table's values are written unchecked
   * and each bound by its own type (a string as varchar, which Aurora DSQL rejects for any but a
   * character column with a 42804 naming the column), with one WARN per table per task
   * ({@link #TARGET_TYPES_WARN}), and the read is retried after
   * {@link ValueFit#UNKNOWN_RETRY_NANOS}, or sooner when a rejection drops the entry
   * ({@link ValueFit#invalidatesTargetTypes}). It never fails the task and never dead-letters a
   * row for this.
   */
  Map<String, ValueFit.TargetType> readTargetTypes(String table) {
    String[] key = ValueFit.catalogKey(table);
    if (key == null) {
      return null;
    }
    try {
      return retried(() -> loadTargetTypes(key[0], key[1]));
    } catch (SQLException e) {
      rollbackQuietly();
      if (isTransient(e)) {
        throw transientFailure(e);
      }
      if (catalogWarned.add(table)) {
        // Table name and SQLSTATE only: the driver message is not logged (Property 7).
        log.warn(TARGET_TYPES_WARN, table, e.getSQLState());
      } else {
        log.debug(
            "Column types of table {} still could not be read (sqlstate={})",
            table,
            e.getSQLState());
      }
      return null;
    }
  }

  /**
   * One bounded {@code information_schema.columns} read for one table, committed before any
   * chunk transaction starts. Returns {@code null} when the table is not visible (0 rows), so
   * it is never cached as final. Package-private and overridable: the offline test seam.
   */
  Map<String, ValueFit.TargetType> loadTargetTypes(String schema, String table)
      throws SQLException {
    try {
      Connection conn = connection();
      Map<String, ValueFit.TargetType> out = new HashMap<>();
      int rows = 0;
      try (PreparedStatement ps = conn.prepareStatement(ValueFit.CATALOG_SQL)) {
        ps.setString(1, schema);
        ps.setString(2, table);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            rows++;
            ValueFit.TargetType type =
                ValueFit.TargetType.fromCatalog(
                    rs.getString(2), intOrNull(rs, 3), intOrNull(rs, 4));
            if (type != null) {
              out.put(rs.getString(1), type);
            }
          }
        }
      }
      conn.commit(); // end the read transaction before any chunk transaction
      return rows == 0 ? null : out;
    } catch (SQLException e) {
      rollbackQuietly();
      throw e;
    }
  }

  private static Integer intOrNull(ResultSet rs, int column) throws SQLException {
    int value = rs.getInt(column);
    return rs.wasNull() ? null : value;
  }

  /**
   * The {@link SourceKeyIndex} loader: whether a {@code schema.table} target has a VALID unique
   * index on exactly {@code columns} ({@code null} when unknown). Same failure semantics as
   * {@link #readTargetTypes}: a 40001 or an XX000 is retried; a transient failure -- including
   * a 40001 or XX000 whose budget ran out -- discards the connection and throws a
   * {@link RetriableException} so Connect redelivers the batch (a transient failure never
   * switches source-key deletes off); any other failure counts as not valid -- the table's
   * deletes keep the exact composite key -- with one WARN per table per task, and the read is
   * retried after {@link SourceKeyIndex#NOT_VALID_TTL_NANOS}.
   */
  Boolean readSourceKeyIndex(String table, List<String> columns) {
    String[] key = ValueFit.catalogKey(table);
    if (key == null) {
      return null;
    }
    try {
      return retried(() -> loadSourceKeyIndex(key[0], key[1], columns));
    } catch (SQLException e) {
      rollbackQuietly();
      if (isTransient(e)) {
        throw transientFailure(e);
      }
      if (sourceKeyWarned.add(table)) {
        // Table name and SQLSTATE only: the driver message is not logged (Property 7).
        log.warn(SOURCE_KEY_INDEX_WARN, table, e.getSQLState());
      } else {
        log.debug(
            "Source-key deletes still off for table {} (sqlstate={})", table, e.getSQLState());
      }
      return null;
    }
  }

  /**
   * One bounded {@code pg_index} read for one table ({@link SourceKeyIndex#CATALOG_SQL}),
   * committed before any chunk transaction starts: true when some unique index is valid with
   * exactly the column SET {@code columns}. Package-private and overridable: the offline test
   * seam.
   */
  boolean loadSourceKeyIndex(String schema, String table, List<String> columns)
      throws SQLException {
    try {
      Connection conn = connection();
      Set<String> wanted =
          columns.stream().map(ValueRange::storedName).collect(Collectors.toUnmodifiableSet());
      boolean valid = false;
      try (PreparedStatement ps = conn.prepareStatement(SourceKeyIndex.CATALOG_SQL)) {
        ps.setString(1, schema);
        ps.setString(2, table);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            java.sql.Array names = rs.getArray(3);
            if (SourceKeyIndex.validOn(
                rs.getBoolean(2), names == null ? null : (Object[]) names.getArray(), wanted)) {
              valid = true;
            }
          }
        }
      }
      conn.commit(); // end the read transaction before any chunk transaction
      return valid;
    } catch (SQLException e) {
      rollbackQuietly();
      throw e;
    }
  }

  /** Package-private view for tests: the tables whose unique indexes could not be read. */
  Set<String> sourceKeyWarnedTables() {
    return java.util.Collections.unmodifiableSet(sourceKeyWarned);
  }

  /**
   * True when {@code column} of the record's after-image is a Debezium
   * {@code VariableScaleDecimal} -- an UNCONSTRAINED PostgreSQL {@code numeric} -- whose
   * rounding into Aurora DSQL's default {@code numeric(18,6)} is by design (see
   * {@link ValueFit}). Null-safe; any unexpected shape is {@code false}.
   */
  static boolean isVariableScaleSource(SinkRecord record, String column) {
    return DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL.equals(afterFieldType(record, column));
  }

  /** The Debezium type name of {@code column} in the after-image, or {@code null}. */
  private static String afterFieldType(SinkRecord record, String column) {
    Schema schema = afterFieldSchema(record, column);
    return schema == null ? null : schema.name();
  }

  /** The PostgreSQL type of {@code column} ({@link DebeziumEvents#sourceType}), or {@code ""}. */
  private static String sourceType(SinkRecord record, String column) {
    Schema schema = afterFieldSchema(record, column);
    return schema == null ? "" : DebeziumEvents.sourceType(schema);
  }

  /**
   * The schema of {@code column} in the after-image, which every event has, a delete's included,
   * or {@code null}.
   */
  private static Schema afterFieldSchema(SinkRecord record, String column) {
    try {
      if (record == null || !(record.value() instanceof Struct envelope)) {
        return null;
      }
      Field after = envelope.schema().field("after");
      Field field = after == null ? null : DebeziumEvents.fieldOf(after.schema(), column);
      return field == null ? null : field.schema();
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * {@code event} with each value in the form Full Load sends to its column, where Debezium's is
   * another: the two then store one value, and a key finds the row the other wrote.
   *
   * <ul>
   *   <li>Text for a bytea column is the bytes it means ({@link ByteaText}); text that means none
   *       stays text and is refused ({@link ValueFit}).
   *   <li>16 bytes of a MySQL column for a uuid column are the uuid that holds them in that order;
   *       bytes of another length stay bytes and are refused ({@link ValueFit}).
   *   <li>A boolean or a BIT(1) for a numeric, real or double precision column is 1 or 0.
   *   <li>For a text, varchar or char column a MySQL TIMESTAMP is its date and time in UTC, with
   *       no offset (else Aurora DSQL stores {@code ...+00}), a MySQL BIT(1) or PostgreSQL bit(1)
   *       is 0 or 1 (else {@code false} or {@code true}), and an hstore ({@link HstoreText}) and a
   *       PostGIS value (its EWKB in upper-case hex) are PostgreSQL's own text.
   *   <li>A PostgreSQL char(n) for a text or varchar column has no padding.
   *   <li>A PostgreSQL bit(n) for an integer column is the number its bits mean.
   *   <li>A key is the value the column stores, where that is a rounded one ({@link #storedKey}).
   *       An update of a re-keyed table that leaves the stored key as it was is no move.
   * </ul>
   *
   * Any other value is unchanged, and so is each value of a table whose column types are unknown.
   */
  private ChangeEvent asFullLoadSends(SinkRecord record, ChangeEvent event, long nowNanos) {
    Map<String, ValueFit.TargetType> types = targetTypes.get(event.table(), nowNanos);
    if (types.isEmpty()) {
      return event;
    }
    boolean postgres = DebeziumEvents.isPostgresSource((Struct) record.value());
    ChangeEvent sent = event.mapValues(
        (column, raw) -> {
          Object value = event.isKeyColumn(column) ? storedKey(record, types, column, raw) : raw;
          if (!(value instanceof String
              || value instanceof Boolean
              || value instanceof OffsetDateTime
              || value instanceof byte[]
              || value instanceof org.postgresql.util.PGobject)) {
            return value;
          }
          ValueFit.TargetType type = types.get(ValueRange.storedName(column));
          if (type == null) {
            return value;
          }
          if (value instanceof Boolean bit && type.isDecimal()) {
            return bit ? 1 : 0;
          }
          Object form = postgres ? fromPostgres(record, column, value, type) : fromMySql(value, type);
          if (form instanceof String text && type.isBytea()) {
            byte[] bytes = ByteaText.decode(text);
            return bytes == null ? text : bytes;
          }
          return form;
        });
    // As a move, its delete would take the row and with it each value that the image leaves out.
    if (sent.isMove() && byContent(sent.movedFromPkValues()).equals(byContent(sent.pkValues()))) {
      return sent.withMovedFrom(null);
    }
    // The table of a default numeric key can have several partitions, where the insert of a
    // primary-key change can be applied before this delete. When that insert may have written this
    // very row, the delete is by the number as it was sent, which finds no row that was rounded.
    return event.isDelete()
            && !event.hasSourceKey()
            && KeyChange.isOne(record)
            && keepsStoredKey(record, sent, nowNanos) == null
        ? sent.mapValues(
            (column, value) ->
                isDefaultNumeric(record, types, column, value)
                    ? event.pkValues().get(event.pkColumns().indexOf(column))
                    : value)
        : sent;
  }

  /**
   * A key column's {@code value} as the column stores it ({@link ValueFit#stored}). A PostgreSQL
   * numeric without a precision is rounded too, by design, in Aurora DSQL's default numeric.
   */
  private static Object storedKey(
      SinkRecord record, Map<String, ValueFit.TargetType> types, String column, Object value) {
    ValueFit.TargetType type = types.get(ValueRange.storedName(column));
    if (type == null) {
      return value;
    }
    return isDefaultNumeric(record, types, column, value)
        ? ValueFit.atScale((BigDecimal) value, type)
        : ValueFit.stored(value, type);
  }

  /** Whether {@code column} can store two values of a key like {@code value} as one. */
  private static boolean rounds(
      SinkRecord record, Map<String, ValueFit.TargetType> types, String column, Object value) {
    ValueFit.TargetType type = types.get(ValueRange.storedName(column));
    return isDefaultNumeric(record, types, column, value)
        || (type != null && ValueFit.rounds(value, type));
  }

  private static boolean isDefaultNumeric(
      SinkRecord record, Map<String, ValueFit.TargetType> types, String column, Object value) {
    ValueFit.TargetType type = types.get(ValueRange.storedName(column));
    return type != null
        && type.defaultNumeric()
        && value instanceof BigDecimal
        && isVariableScaleSource(record, column);
  }

  private static boolean hasDefaultNumericKey(
      SinkRecord record, ChangeEvent event, Map<String, ValueFit.TargetType> types) {
    for (int i = 0; i < event.pkColumns().size(); i++) {
      if (isDefaultNumeric(record, types, event.pkColumns().get(i), event.pkValues().get(i))) {
        return true;
      }
    }
    return false;
  }

  /**
   * The row of a change, in a table whose key rounds: two source rows can be one row there.
   *
   * @param key the {@link #hash} of its table and primary key, as stored
   * @param sourceKey of a re-keyed table, the hash of its table and source key, as stored; else null
   * @param source the hash of the source row's own key
   * @param leftOut the columns that this write leaves as they are in a row that may be another's
   */
  private record StoredRow(Long key, Long sourceKey, long source, List<String> leftOut) {}

  /**
   * The last write of a stored key.
   *
   * @param source the hash of the source row's own key
   * @param leftOut the columns that no write of this source row has set, so that they can hold the
   *     values of another one
   */
  record Write(long source, List<String> leftOut) {}

  /**
   * The row of a change, {@code sent} with its values as they came and {@code event} as Full Load
   * sends them; null when its key is exact.
   */
  private StoredRow storedRow(
      SinkRecord record,
      ChangeEvent sent,
      ChangeEvent event,
      Map<String, ValueFit.TargetType> types,
      long nowNanos) {
    List<String> columns = sent.pkColumns();
    for (int i = 0; i < columns.size(); i++) {
      if (rounds(record, types, columns.get(i), sent.pkValues().get(i))) {
        List<String> leftOut = DebeziumEvents.leftOut(record, event);
        if (!leftOut.isEmpty()
            && event.isInsert()
            && hasDefaultNumericKey(record, event, types)
            && keepsStoredKey(record, event, nowNanos) == null) {
          // The row that is there may be its own, whose delete comes later from another partition.
          leftOut = List.of();
        }
        return new StoredRow(
            hash(storedKey(record, types, sent.table(), columns, sent.pkValues())),
            sent.hasSourceKey()
                ? hash(
                    storedKey(
                        record, types, sent.table(), sent.sourceKeyColumns(),
                        sent.sourceKeyValues()))
                : null,
            hash(rowKey(sent)),
            leftOut);
      }
    }
    return null;
  }

  /** A 64-bit hash (FNV-1a) of the text of each of {@code values}; two lists hardly ever share one. */
  static long hash(List<Object> values) {
    long hash = 0xcbf29ce484222325L;
    for (Object value : values) {
      String text =
          value instanceof java.nio.ByteBuffer bytes
              ? java.util.HexFormat.of().formatHex(bytes.array())
              : String.valueOf(value);
      hash = (hash ^ text.length()) * 0x100000001b3L;
      for (int i = 0; i < text.length(); i++) {
        hash = (hash ^ text.charAt(i)) * 0x100000001b3L;
      }
    }
    return hash;
  }

  /** {@code table} and each value of a key as its column stores it, to compare. */
  private static List<Object> storedKey(
      SinkRecord record,
      Map<String, ValueFit.TargetType> types,
      String table,
      List<String> columns,
      List<Object> values) {
    List<Object> key = new ArrayList<>(columns.size() + 1);
    for (int i = 0; i < columns.size(); i++) {
      key.add(storedKey(record, types, columns.get(i), values.get(i)));
    }
    key.add(table);
    return byContent(key);
  }

  /** The key of {@code event}'s source row, to compare. */
  private static List<Object> rowKey(ChangeEvent event) {
    return byContent(event.hasSourceKey() ? event.sourceKeyValues() : event.pkValues());
  }

  /**
   * True for the delete of a primary-key change that leaves the stored key as it was: the insert
   * that follows updates that row. Deleted, the row would lose each large value that the insert
   * leaves out, and the row itself when the insert is applied first, from another partition. A
   * re-keyed table's delete is applied as ever: the header does not name the column that leads its
   * key. {@code event} is {@code record}'s, from {@link #asFullLoadSends}.
   */
  private boolean keepsItsRow(SinkRecord record, ChangeEvent event, long nowNanos) {
    return event.isDelete()
        && !event.hasSourceKey()
        && Boolean.TRUE.equals(keepsStoredKey(record, event, nowNanos));
  }

  /**
   * Whether the target stores the other key of {@code record}'s primary-key change ({@link
   * KeyChange}) as {@code event}'s own, or {@code null} when the record is no such change or its
   * header does not tell.
   */
  private Boolean keepsStoredKey(SinkRecord record, ChangeEvent event, long nowNanos) {
    List<Struct> other = KeyChange.otherKey(record);
    if (other == null) {
      return null;
    }
    List<Object> key = rowKey(event);
    List<Object> least;
    List<Object> greatest;
    try {
      least = storedKeyOf(record, other.get(0), nowNanos);
      greatest = storedKeyOf(record, other.get(1), nowNanos);
    } catch (DataException e) {
      return null;
    }
    if (key.equals(least) && key.equals(greatest)) {
      return true;
    }
    for (int i = 0; i < key.size(); i++) {
      if (least.get(i).equals(greatest.get(i)) && !least.get(i).equals(key.get(i))) {
        return false;
      }
    }
    return null;
  }

  /** {@code key} as the target stores it, were it the key of {@code record}. */
  private List<Object> storedKeyOf(SinkRecord record, Struct key, long nowNanos) {
    SinkRecord renamed =
        record.newRecord(
            record.topic(), record.kafkaPartition(), record.keySchema(), key,
            record.valueSchema(), record.value(), record.timestamp(), new ConnectHeaders());
    return rowKey(asFullLoadSends(renamed, DebeziumEvents.parse(renamed, targetKeys), nowNanos));
  }

  /** {@link #asFullLoadSends} for the types of a MySQL source. */
  private static Object fromMySql(Object value, ValueFit.TargetType type) {
    if (type.isUuid() && value instanceof byte[] bytes && bytes.length == ValueFit.UUID_BYTES) {
      java.nio.ByteBuffer halves = java.nio.ByteBuffer.wrap(bytes);
      return new java.util.UUID(halves.getLong(), halves.getLong());
    }
    if (type.kind() != ValueFit.Kind.CHARACTER) {
      return value;
    }
    if (value instanceof OffsetDateTime at) {
      return at.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
    }
    return value instanceof Boolean bit ? (Object) (bit ? 1 : 0) : value;
  }

  /** {@link #asFullLoadSends} for the types of a PostgreSQL source. */
  private static Object fromPostgres(
      SinkRecord record, String column, Object value, ValueFit.TargetType type) {
    boolean character = type.kind() == ValueFit.Kind.CHARACTER;
    if (value instanceof String text) {
      if (type.kind() == ValueFit.Kind.INTEGRAL
          && !text.isEmpty() // no number: Aurora DSQL refuses it, as it does Full Load's
          && DebeziumTypeConverter.BITS_TYPE.equals(afterFieldType(record, column))) {
        return new BigDecimal(new BigInteger(text, 2));
      }
      return character
              && !"character".equals(type.sqlName())
              && "BPCHAR".equals(sourceType(record, column))
          ? withoutPadding(text)
          : text;
    }
    if (!character) {
      return value;
    }
    if (value instanceof Boolean bit && "BIT".equals(sourceType(record, column))) {
      return bit ? 1 : 0;
    }
    if (value instanceof org.postgresql.util.PGobject json
        && "HSTORE".equals(sourceType(record, column))) {
      try {
        return HstoreText.of(json.getValue());
      } catch (RuntimeException e) {
        throw new DataException( // the cause's message could hold a part of the value
            "Cannot convert the value of column '" + column + "' (hstore): it is not the JSON"
                + " object of strings that Debezium writes");
      }
    }
    return value instanceof byte[] wkb && isPostgis(record, column)
        ? java.util.HexFormat.of().withUpperCase().formatHex(wkb)
        : value;
  }

  /** {@code text} with no spaces at its end: the padding of a PostgreSQL char(n). */
  private static String withoutPadding(String text) {
    int end = text.length();
    while (end > 0 && text.charAt(end - 1) == ' ') {
      end--;
    }
    return text.substring(0, end);
  }

  /** True when {@code column}'s value is a PostGIS geometry or geography. */
  private static boolean isPostgis(SinkRecord record, String column) {
    String type = afterFieldType(record, column);
    return DebeziumTypeConverter.GEOMETRY_TYPE.equals(type)
        || DebeziumTypeConverter.GEOGRAPHY_TYPE.equals(type);
  }

  /**
   * Apply a chunk in one transaction, coalescing every maximal run of
   * consecutive events that render to the SAME SQL into a single
   * {@link PreparedStatement#executeBatch()}. DSQL is a distributed store where
   * each statement round-trip dominates apply cost (the task is latency-bound,
   * not CPU-bound), so collapsing N per-row round-trips into one batched send is
   * the primary throughput lever.
   *
   * <p><b>Ordering is preserved.</b> Only <em>contiguous</em> same-SQL events are
   * grouped, so a delete that follows an upsert on the same PK (or vice-versa)
   * still executes in arrival order — batching never reorders the writes to one row.
   * A run breaks whenever the rendered SQL changes (different table, column set, or
   * upsert↔delete), so mixed streams degrade gracefully to smaller batches, never
   * to incorrect order. (Consecutive moves of DIFFERENT rows run their deletes before
   * their upserts; see {@link #withMoveDeletes}.)
   *
   * <p><b>Why {@code executeBatch}, not multi-row {@code VALUES}.</b> A rewritten
   * multi-row {@code INSERT ... ON CONFLICT} would reject a chunk that carries the
   * same PK twice ("ON CONFLICT DO UPDATE command cannot affect row a second
   * time"); plain {@code executeBatch} runs each statement independently, so
   * intra-chunk duplicate PKs stay safe while still pipelining the round-trips.
   */
  private void applyChunkBatched(Connection conn, List<Applicable> chunk) throws SQLException {
    // A move (G15) runs its delete before its upsert, in this same transaction; consecutive
    // moves of different rows run all their deletes, then all their upserts, so each half is
    // one batch (withMoveDeletes). A delete renders different SQL from an upsert, so the
    // dedupe below never folds a move's delete into an insert.
    List<Applicable> statements = withMoveDeletes(chunk);
    int i = 0;
    while (i < statements.size()) {
      String sql = renderSql(statements.get(i).event());
      int end = runEnd(statements, i); // exclusive end of the maximal same-SQL run
      // Dedupe the run to the LAST event per PK. Within one same-SQL run every
      // event is the same kind (all upsert or all delete) on the same table, so
      // collapsing repeated PKs to their final image is apply-equivalent (the
      // last write wins under ON CONFLICT / PK delete) AND order-preserving. This
      // is what makes reWriteBatchedInserts safe: the rewritten multi-row upsert
      // can never carry a duplicate conflict key.
      List<Applicable> run = dedupeRunByPk(statements, i, end);
      try (PreparedStatement ps = conn.prepareStatement(sql)) {
        Described described = describe(ps); // once per statement
        for (Applicable a : run) {
          bind(ps, a.event(), described.meta(), a.types());
          ps.addBatch();
        }
        try {
          if (run.size() == 1) {
            ps.executeUpdate();
          } else {
            ps.executeBatch();
          }
        } catch (SQLException e) {
          throw described.cause(e);
        }
      }
      i = end;
    }
  }

  /**
   * {@code chunk} with each move's delete (G15, {@link ChangeEvent#moveDelete()}) placed before
   * the move, paired with the same {@link SinkRecord}; {@code chunk} itself when it holds no
   * move (every table but a re-keyed one). Pure and package-private for tests.
   *
   * <p>A group of consecutive moves of different rows ({@link #moveGroupEnd}) runs all its
   * deletes, then all its upserts: each half is then ONE same-SQL run, sent as one batch,
   * instead of two single-row round trips per move (a bulk UPDATE of the leading column). The
   * reorder is apply-equivalent because the composite key contains the source key (a
   * source-keyed record's key is a strict subset of it): a move's delete -- by its old
   * composite key or by its source key -- never matches another source key's row, and its
   * upsert never conflicts with one. The same row moved twice starts a new group, so its moves
   * keep their order.
   */
  static List<Applicable> withMoveDeletes(List<Applicable> chunk) {
    boolean anyMove = false;
    for (Applicable a : chunk) {
      if (a.event().isMove()) {
        anyMove = true;
        break;
      }
    }
    if (!anyMove) {
      return chunk;
    }
    List<Applicable> out = new ArrayList<>(chunk.size() * 2);
    int i = 0;
    while (i < chunk.size()) {
      int end = moveGroupEnd(chunk, i);
      if (end == i) {
        out.add(chunk.get(i++)); // not a move
        continue;
      }
      for (int j = i; j < end; j++) {
        Applicable move = chunk.get(j);
        out.add(new Applicable(move.record(), move.event().moveDelete(), move.types(), null));
      }
      out.addAll(chunk.subList(i, end));
      i = end;
    }
    return out;
  }

  /**
   * Exclusive end of the group of consecutive moves that starts at {@code start}, or
   * {@code start} itself when that event is not a move: moves of one table, keyed on the same
   * source-key columns, whose source keys are different rows by {@link #rowIdentity}. Anything
   * that could be the same row ends the group -- a repeated key, a key of another kind (the
   * key column's type changed), a null component -- which costs only batching, never order.
   */
  private static int moveGroupEnd(List<Applicable> chunk, int start) {
    ChangeEvent first = chunk.get(start).event();
    if (!first.isMove()) {
      return start;
    }
    List<Object> firstRow = rowIdentity(first.sourceKeyValues());
    if (firstRow == null) {
      return start + 1; // no comparable key: this move on its own
    }
    Set<List<Object>> rows = new HashSet<>();
    rows.add(firstRow);
    int end = start + 1;
    while (end < chunk.size()) {
      ChangeEvent e = chunk.get(end).event();
      List<Object> row =
          e.isMove()
                  && e.table().equals(first.table())
                  && java.util.Objects.equals(first.sourceKeyColumns(), e.sourceKeyColumns())
              ? rowIdentity(e.sourceKeyValues())
              : null;
      if (row == null || !sameKinds(row, firstRow) || !rows.add(row)) {
        break;
      }
      end++;
    }
    return end;
  }

  /**
   * A source key as values that are equal whenever Aurora DSQL could compare the keys equal:
   * numbers by value (an INT widened to BIGINT, a NUMERIC scale), bytes by content, text
   * without trailing spaces (CHAR padding); anything else as itself. {@code null} for a missing
   * or empty key, or one with a null component.
   *
   * <p>The loosest of the sink's three row-key equality rules, on purpose: two moves share a
   * group ({@link #moveGroupEnd}) only when they cannot be one row, because a group runs all its
   * deletes before its upserts; a doubt only costs batching. The others are
   * {@link DebeziumEvents#sameKey} (did one update move its key) and the equality of
   * {@link #byContent} in {@link #dedupeRunByPk} and {@link #replaces}.
   */
  private static List<Object> rowIdentity(List<Object> key) {
    if (key == null || key.isEmpty()) {
      return null;
    }
    List<Object> out = new ArrayList<>(key.size());
    for (Object v : key) {
      if (v == null) {
        return null;
      }
      if (v instanceof Number n) {
        out.add(canonicalNumber(n));
      } else if (v instanceof byte[] b) {
        out.add(java.nio.ByteBuffer.wrap(b.clone()));
      } else if (v instanceof String s) {
        out.add(s.stripTrailing());
      } else {
        out.add(v);
      }
    }
    return out;
  }

  private static Object canonicalNumber(Number n) {
    try {
      return (n instanceof BigDecimal d ? d : new BigDecimal(n.toString())).stripTrailingZeros();
    } catch (NumberFormatException e) {
      return n.toString(); // NaN or an infinity
    }
  }

  /** True when two identities hold the same kind of value in each component. */
  private static boolean sameKinds(List<Object> a, List<Object> b) {
    if (a.size() != b.size()) {
      return false;
    }
    for (int i = 0; i < a.size(); i++) {
      if (a.get(i).getClass() != b.get(i).getClass()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Collapse a same-SQL run {@code chunk[start, end)} to one entry per primary key,
   * keeping the LAST occurrence (its final after-image / delete). Preserves the
   * relative order of the surviving rows. Pure and package-private for unit tests.
   *
   * <p>Correctness: a run is a maximal block of consecutive events that render to
   * identical SQL, so all are the same operation kind on the same table. Applying
   * only the last write for a PK is equivalent to applying every write in order
   * because the apply is idempotent last-write-wins (ON CONFLICT upsert / PK
   * delete). Deduping here is REQUIRED for {@code reWriteBatchedInserts}: a
   * rewritten multi-row {@code ON CONFLICT} rejects a duplicate conflict key
   * ("cannot affect row a second time").
   *
   * <p>Primary keys are equal by {@link #byContent}, one of the sink's three row-key equality
   * rules, which {@link #replaces} shares: only equal values are folded, so two keys Aurora DSQL
   * compares equal but Java does not ({@code 5.0} and {@code 5.00}) keep both images, in order.
   * The others are {@link DebeziumEvents#sameKey} and {@link #rowIdentity}.
   */
  static List<Applicable> dedupeRunByPk(List<Applicable> chunk, int start, int end) {
    // LinkedHashMap keyed by PK: a re-put keeps the key's FIRST-seen position but
    // overwrites the value, so each surviving row is the LAST image for its PK and
    // the run's relative order is preserved. (Order among distinct PKs is in fact
    // apply-irrelevant within a same-SQL run, but keeping it stable is clearer.)
    java.util.LinkedHashMap<List<Object>, Applicable> byPk = new java.util.LinkedHashMap<>();
    for (int j = start; j < end; j++) {
      Applicable a = chunk.get(j);
      byPk.put(byContent(a.event().pkValues()), a);
    }
    return new ArrayList<>(byPk.values());
  }

  /**
   * {@code key} as a list to compare with {@code equals}: each value by its own {@code equals},
   * and a {@code byte[]} by its bytes.
   */
  private static List<Object> byContent(List<Object> key) {
    List<Object> out = key;
    for (int i = 0; i < key.size(); i++) {
      if (key.get(i) instanceof byte[] bytes) {
        out = out == key ? new ArrayList<>(key) : out;
        out.set(i, java.nio.ByteBuffer.wrap(bytes));
      }
    }
    return out;
  }

  /**
   * Exclusive end index of the maximal run of consecutive events, starting at
   * {@code start}, that render to the same SQL as {@code chunk[start]}. Pure and
   * package-private so the run-grouping (which preserves apply order) is unit
   * tested without a live JDBC connection.
   */
  static int runEnd(List<Applicable> chunk, int start) {
    String sql = renderSql(chunk.get(start).event());
    int j = start + 1;
    while (j < chunk.size() && renderSql(chunk.get(j).event()).equals(sql)) {
      j++;
    }
    return j;
  }

  /** Render the upsert/delete SQL for a change event (its batching group key). */
  static String renderSql(ChangeEvent event) {
    if (event.isReset()) {
      return DsqlDialect.resetSql(event.table(), event.pkColumns(), event.columns());
    }
    if (event.isDelete() && event.unlessColumns() != null) {
      return DsqlDialect.deleteUnlessSql(event.table(), event.pkColumns(), event.unlessColumns());
    }
    return event.isDelete()
        ? DsqlDialect.deleteSql(event.table(), event.pkColumns())
        : DsqlDialect.upsertSql(event.table(), event.columns(), event.pkColumns());
  }

  /**
   * Execute one change event (upsert or delete) on the open connection. A move (G15) runs its
   * delete first, on the same connection and so in the same transaction: the caller commits or
   * rolls back both together. {@code types} is the event's, from its put's pre-write pass
   * ({@link Applicable#types}).
   */
  private void executeOne(
      Connection conn, ChangeEvent event, Map<String, ValueFit.TargetType> types)
      throws SQLException {
    if (event.isMove()) {
      executeStatement(conn, event.moveDelete(), types);
    }
    executeStatement(conn, event, types);
  }

  /**
   * Apply {@code a}'s event alone in one transaction and commit it, under {@link #retried}: a row
   * of {@link #applyRecordByRecord} and a held change's try ({@link #resolveDueHolds}). The
   * caller rolls back on the error it throws.
   */
  private void commitOne(Applicable a) throws SQLException {
    Map<Long, Write> written = new HashMap<>();
    Applicable own = onItsOwnRow(a, written);
    if (own == null) {
      return;
    }
    retried(
        () -> {
          Connection conn = connection();
          executeOne(conn, own.event(), own.types());
          conn.commit();
          return null;
        });
    writes.putAll(written);
  }

  private void executeStatement(
      Connection conn, ChangeEvent event, Map<String, ValueFit.TargetType> types)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(renderSql(event))) {
      Described described = describe(ps);
      bind(ps, event, described.meta(), types);
      try {
        ps.executeUpdate();
      } catch (SQLException e) {
        throw described.cause(e);
      }
    }
  }

  // Canonical dashed UUID (8-4-4-4-12 hex). A CHAR(36)/VARCHAR UUID PK is a
  // surrogate whose value is safe to log; an arbitrary string PK (e.g. an email or
  // account number) is a natural key that may be PII and must be withheld.
  private static final Pattern UUID_RE =
      Pattern.compile(
          "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

  /**
   * True if a PK value is a SURROGATE key whose value is safe to emit to the log
   * (integers and UUIDs), false for a natural key whose value is withheld
   * (Property 7). Decided on the value's runtime type -- NOT the Connect
   * {@code Schema.Type} -- because Debezium encodes {@code BIGINT UNSIGNED} as a
   * {@link BigDecimal} (Connect {@code BYTES}), which a type-based check would
   * wrongly withhold. Package-private + static so a unit test can assert it
   * without a live pipeline.
   */
  static boolean isSurrogate(Object value) {
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long
        || value instanceof BigInteger) {
      return true;
    }
    // Whole-number decimal (unsigned BIGINT and NUMERIC(n,0)) is a surrogate; a
    // fractional decimal is not a key we render.
    if (value instanceof BigDecimal bd) {
      return bd.scale() <= 0;
    }
    // A UUID string is a surrogate; any other string is treated as a natural key.
    return value instanceof String s && UUID_RE.matcher(s).matches();
  }

  /**
   * Render parallel PK column/value lists as {@code col=value} (surrogate) /
   * {@code col=<withheld>} (natural key), joined by {@code ", "}. Returns {@code ""}
   * for empty or length-mismatched lists so the caller emits nothing. Static +
   * package-private for unit testing.
   */
  static String formatPk(List<String> cols, List<Object> vals) {
    if (cols == null || vals == null || cols.isEmpty() || cols.size() != vals.size()) {
      return "";
    }
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < cols.size(); i++) {
      if (i > 0) {
        sb.append(", ");
      }
      Object v = vals.get(i);
      sb.append(cols.get(i)).append('=').append(isSurrogate(v) ? String.valueOf(v) : "<withheld>");
    }
    return sb.toString();
  }

  /**
   * Render a Connect record key {@link Struct} (the PK, {@code pk.mode=record_key})
   * the same way as {@link #formatPk(List, List)}. Returns {@code ""} when the key
   * is absent or not a Struct.
   */
  static String formatPk(Object key) {
    if (!(key instanceof Struct struct)) {
      return "";
    }
    List<String> cols = new ArrayList<>();
    List<Object> vals = new ArrayList<>();
    for (Field field : struct.schema().fields()) {
      cols.add(field.name());
      vals.add(struct.get(field));
    }
    return formatPk(cols, vals);
  }

  /** Wrap a formatted PK as a {@code " | pk: ..."} log suffix; {@code ""} when empty. */
  private static String pkSuffix(String formattedPk) {
    return formattedPk.isEmpty() ? "" : " | pk: " + formattedPk;
  }

  /**
   * The DML operation, as a {@code " | op: d"} tag for the quarantine reason.
   *
   * <p>Without it a quarantine record cannot be recovered from. CDC replicates STATE, so a
   * lost INSERT or UPDATE converges by re-reading the source's CURRENT row -- but a lost
   * DELETE does NOT: the row is gone from the source, so no source query can reveal that the
   * target still holds it. Those two need opposite remedies (apply the current value vs.
   * delete on the target), and the op is the only thing that tells them apart. It was parsed
   * into a local and thrown away: a real operator grepped 2,705 log lines for it and found
   * nothing.
   *
   * <p>Debezium's own letters, so the tag matches the envelope the operator can read in the
   * DLQ topic: {@code c} create, {@code u} update, {@code d} delete, {@code r} snapshot read.
   */
  // Package-private so a unit test can assert the rendering directly, the same seam
  // sqlStateTag/safeCauseMessage already use.
  static String opSuffix(ChangeEvent event) {
    if (event == null) {
      return "";
    }
    if (event.isDelete()) {
      return " | op: d";
    }
    if (event.isInsert()) {
      return " | op: c/r";
    }
    if (event.isUpdate()) {
      return " | op: u";
    }
    return "";
  }

  /**
   * Quarantine a permanently-rejected record to the DLQ and continue. If no
   * reporter is wired, log and skip rather than killing the task (the pipeline
   * keeps moving; the loss is visible in the log).
   */
  private void reportOrThrow(SinkRecord record, Exception cause) {
    // No ChangeEvent on this path (the envelope did not parse), so read the PK straight off
    // the Connect record key and report no op -- there is genuinely none to report.
    quarantine(record, cause, safeCauseMessage(cause) + pkSuffix(formatPk(record.key())));
  }

  /**
   * Quarantine a PRE-WRITE rejection that does have a parsed event (the size guard).
   *
   * <p>Separate from the {@code SQLException} overload below because nothing was attempted,
   * so there is no SQL template to render -- but the op and the event's own type-converted PK
   * ARE available, and both are what make the record recoverable.
   */
  private void reportOrThrow(SinkRecord record, ChangeEvent event, Exception cause) {
    String pk = pkSuffix(formatPk(event.pkColumns(), event.pkValues()));
    if (pk.isEmpty()) {
      pk = pkSuffix(formatPk(record.key()));
    }
    quarantine(record, cause, safeCauseMessage(cause) + pk + opSuffix(event));
  }

  /**
   * Quarantine a row whose DSQL write failed, annotating the reason with the
   * rendered SQL TEMPLATE (column names only; every value is a {@code ?}
   * placeholder). The driver message goes through {@link #safeCauseMessage} first,
   * because pgjdbc appends the server's DETAIL -- which carries row values -- to
   * {@code getMessage()}; that was the one path by which a failing row could reach
   * CloudWatch Logs (Property 7). The
   * SQL is re-rendered here, on the quarantine path only (not the hot path), so a
   * reader of the DLQ log / UI sees the exact statement shape DSQL rejected
   * (e.g. an {@code INSERT} referencing a column the target lacks) without a
   * separate lookup. Re-rendering is a few microseconds and runs only per poison
   * row, so it does not affect steady-state throughput.
   *
   * <p>This is the one place a DSQL-proven permanent rejection passes, so it is where a
   * structural one ({@link #isStructuralDrift}) puts the table on the drift cool-down.
   */
  private void reportOrThrow(SinkRecord record, ChangeEvent event, SQLException cause) {
    // A missing column / table / schema, or a type mismatch (42804 / 42883), means the table's
    // cached column types -- and its source-key index state -- may be stale (the target was
    // recreated or altered): read them again on the next put(). The cached types decide how a
    // string binds, so a stale entry would otherwise keep binding a column that became inet or
    // uuid as varchar, dead-lettering its rows until the TTL expiry. This put's events keep the
    // types they were read with: no catalog read inside a write.
    if (ValueFit.invalidatesTargetTypes(cause.getSQLState())) {
      targetTypes.invalidate(event.table());
      sourceKeyIndex.invalidate(event.table());
      columnRanges.remove(event.table());
    }
    // A structural rejection: apply this table's later rows one per transaction for a while,
    // instead of failing and replaying every chunk that holds one (see applyBatch).
    String state = cause.getSQLState();
    if (isStructuralDrift(state)) {
      armDriftCooldown(event, state);
    }
    String sql;
    try {
      sql = renderSql(event); // the statement this event runs: one event-to-SQL mapping
    } catch (RuntimeException e) {
      sql = null; // never let SQL rendering mask the real failure
    }
    // PK BEFORE the SQL template: the Python parser truncates the surfaced message
    // at a fixed length, so a long template must not push the (more actionable) PK
    // out of the window. Source the PK from the event -- it is already
    // type-converted and covers the delete before-image fallback where the record
    // key is empty.
    String pk = pkSuffix(formatPk(event.pkColumns(), event.pkValues()));
    // The server's words can echo a source value (22P02 quotes it): one shaped like the column
    // note must not read as one.
    String message = ValueRange.defuse(safeCauseMessage(cause));
    // Aurora DSQL's per-value limit names only the TYPE: name the column when the row shows it.
    message += valueLimitNote(event, state, message);
    // Its 22001 / 22003 name no column at all: name each one that cannot hold its value.
    message += unfitColumnNote(event, state);
    String op = opSuffix(event);
    String reason = sql == null ? message + pk + op : message + pk + op + " | sql: " + sql;
    quarantine(record, cause, sqlStateTag(cause) + reason);
  }

  /**
   * The driver's message with the server's VALUE-BEARING fields removed.
   *
   * <p>pgjdbc builds {@code SQLException.getMessage()} from
   * {@code ServerErrorMessage.toString()}, which appends the server's {@code Detail},
   * {@code Hint} and {@code Where} lines -- and DETAIL carries ROW VALUES: a not-null
   * violation reports {@code Failing row contains (1, alice@example.com, ...)} and a unique
   * violation reports {@code Key (id)=(42) already exists}. The quarantine reason is
   * {@code log.warn}'d, so it lands in CloudWatch Logs, where the row is NOT otherwise
   * present -- unlike the Kafka DLQ record, whose value already IS the row and which still
   * receives the unmodified exception. So only the server's PRIMARY message is used here,
   * plus the constraint name when the server named one (an identifier, not a value).
   *
   * <p>Honest limit: for a few SQLSTATEs the server puts the offending literal in the
   * PRIMARY message itself ({@code 22P02: invalid input syntax for type integer: "abc"}), so
   * this bounds the exposure to one value rather than eliminating it. A full failing row can
   * no longer reach the log.
   */
  static String safeCauseMessage(Throwable cause) {
    for (Throwable current = cause; current != null; current = current.getCause()) {
      if (current instanceof PSQLException) {
        ServerErrorMessage server = ((PSQLException) current).getServerErrorMessage();
        if (server != null) {
          String primary = server.getMessage();
          if (primary != null && !primary.isEmpty()) {
            String constraint = server.getConstraint();
            return (constraint == null || constraint.isEmpty())
                ? primary
                : primary + " [constraint: " + constraint + "]";
          }
        }
      }
    }
    // Client-side failures (connection closed, token expiry, driver errors) carry no row
    // data, so their message is used as-is.
    return cause == null ? "" : String.valueOf(cause.getMessage());
  }

  /**
   * A leading {@code "sqlstate=<state> "} tag (or {@code ""} when the driver gave
   * no SQLSTATE). Placed at the FRONT of the quarantine reason so it survives the
   * Python parser's fixed-length truncation and is the first {@code sqlstate=}
   * token the parser sees -- that lets the control plane classify a permanent
   * rejection into a drift kind purely from the CloudWatch log line, with no extra
   * probe. The map lives in core/cdc.py {@code _DRIFT_BY_SQLSTATE}: 42703 a column the
   * target lacks (added or renamed), 23502 a NOT NULL column got no value or a NULL
   * (told apart by the SQL template), 42804/42883 a type change, 42P10 the record key
   * no longer matches the primary key, 23514 a CHECK rejected a value, 428C9 a value sent
   * for a GENERATED column, 22001/22003 a value its column cannot hold; the rest of class 22
   * is per-value and not classified.
   * pgjdbc's {@code getMessage()} does not include the SQLSTATE, so this is the only
   * place it reaches the log; it carries no row values (Property 7).
   *
   * <p>Package-private + static so a unit test can assert the tag shape without a
   * live JDBC connection (mirrors {@link #transientRetryException}).
   */
  static String sqlStateTag(SQLException cause) {
    String state = cause.getSQLState();
    return (state == null || state.isEmpty()) ? "" : "sqlstate=" + state + " ";
  }

  /**
   * Report a record to the DLQ (or log-and-skip if none) with a final reason. The
   * ORIGINAL {@code cause} is handed to the DLQ reporter so the Kafka DLQ message
   * keeps its accurate {@code __connect.errors.exception.*} headers; the enriched
   * {@code reason} (which may carry the SQL template) goes to the worker log,
   * which is what the tool parses for the UI / activity log.
   */
  private void quarantine(SinkRecord record, Exception cause, String reason) {
    if (dlqReporter == null) {
      // No DLQ wired: a record that can neither be applied NOR quarantined must
      // NOT be silently skipped -- that advances the offset past unwritten data
      // (the observed data-loss mode). Fail the task loudly instead; the operator
      // configures errors.tolerance=all + errors.deadletterqueue.topic.name to
      // quarantine, or fixes the poison row. Loud stall beats silent loss.
      throw new ConnectException(
          "Record cannot be applied to DSQL and no DLQ is configured to quarantine it "
              + "(topic=" + record.topic() + ", partition=" + record.kafkaPartition()
              + ", offset=" + record.kafkaOffset() + "): " + reason,
          cause);
    }
    // The reporter returns a Future that completes when the DLQ produce is
    // acknowledged. We do NOT await it here (that would serialize the hot path),
    // but a produce failure must not be swallowed: log it via the callback so a
    // failed quarantine is visible rather than looking like a clean skip.
    java.util.concurrent.Future<Void> ack = dlqReporter.report(record, cause);
    log.warn(
        "Quarantined record to DLQ (topic={}, partition={}, offset={}): {}",
        record.topic(), record.kafkaPartition(), record.kafkaOffset(), reason);
    if (ack != null) {
      // Observe the produce result on the producer's callback thread; a failure
      // here means the row is neither applied nor durably dead-lettered.
      try {
        java.util.concurrent.CompletableFuture
            .runAsync(() -> {
              try {
                ack.get();
              } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
              } catch (java.util.concurrent.ExecutionException ee) {
                log.error(
                    "DLQ produce FAILED for quarantined record (topic={}, partition={}, "
                        + "offset={}); the record was not durably dead-lettered: {}",
                    record.topic(), record.kafkaPartition(), record.kafkaOffset(),
                    ee.getCause() == null ? ee.toString() : ee.getCause().toString());
              }
            });
      } catch (RuntimeException ignored) {
        // Never let the observation wiring itself break the apply path.
      }
    }
  }

  /**
   * Wrap a transient {@link SQLException} as a Kafka Connect {@link RetriableException}
   * so {@code WorkerSinkTask} redelivers the batch instead of killing the task. Call
   * this ONLY when {@link #isTransient(SQLException)} is true -- it is not a
   * general-purpose wrapper (wrapping a permanent error would make Connect retry a
   * poison row forever). Pure + package-private so a unit test can assert the surfaced
   * exception TYPE without a live JDBC connection.
   *
   * <p>The cause is {@link #valueFreeCopy}: Connect logs a RetriableException with its cause
   * chain at ERROR on every redelivery, and pgjdbc renders a failed batch entry WITH its bound
   * values into the BatchUpdateException message (logServerErrorDetail defaults to true), so
   * the driver text must not ride along (Property 7).
   */
  static RetriableException transientRetryException(SQLException e) {
    return new RetriableException(
        "DSQL apply failed (transient sqlstate=" + e.getSQLState() + "); Connect will retry",
        valueFreeCopy(e));
  }

  /**
   * The exception to throw for a transient {@code e} (Connect redelivers the batch): drop the
   * possibly half-open connection so the next attempt truly reconnects ({@code isValid()} can
   * pass on a stale socket), and note the time, so a hold's budget does not run while Aurora
   * DSQL cannot answer ({@link #lastTransientNanos}).
   */
  private RetriableException transientFailure(SQLException e) {
    discardConnection();
    lastTransientNanos = nanoTime();
    return transientRetryException(e);
  }

  /**
   * {@code e} reduced to its SQLSTATE, vendor code and the names of its own and its root
   * cause's exception classes, with its stack trace -- never a driver message. Package-private
   * for tests.
   */
  static SQLException valueFreeCopy(SQLException e) {
    Throwable root = e;
    for (int depth = 0; depth < 16; depth++) { // bounded: a cause chain can be cyclic
      Throwable next = root.getCause();
      if (next == null || next == root) {
        break;
      }
      root = next;
    }
    String classes =
        root == e
            ? e.getClass().getName()
            : e.getClass().getName() + " caused by " + root.getClass().getName();
    SQLException copy = new SQLException(classes, e.getSQLState(), e.getErrorCode());
    copy.setStackTrace(e.getStackTrace());
    return copy;
  }

  /**
   * Transient = redelivered, never dead-lettered: a 40001 or an XX000 whose in-process budget
   * ran out ({@link OccRetry} re-ran the transaction up to occ.max.retries times), or a
   * connectivity drop.
   *
   * <p><b>Why this is broader than SQLSTATE 08.</b> A connection torn down out
   * from under an in-flight statement -- DSQL's 1h idle close, IAM-token expiry,
   * or (the case that caused observed data loss) an MSK Connect worker
   * replacement that recycles the JDBC connection -- does NOT reliably surface as
   * SQLSTATE class {@code 08}. The pgjdbc driver raises such failures with a
   * {@code null} SQLSTATE ("This connection has been closed.") or a class
   * {@code 57} operator-intervention state ({@code 57P01} admin shutdown, etc.).
   * Treating those as <em>permanent</em> routed whole batches of healthy rows to
   * {@link #quarantine} during a worker bounce, advancing the offset past rows
   * that were never applied (a contiguous gap, no DLQ). They are connectivity
   * failures, so they are transient: rethrow so Connect replays the same offsets
   * after a reconnect (apply is idempotent, so a replay is safe). So is any failure to OPEN
   * a connection, whatever its SQLSTATE: {@link #connection()} raises it as a
   * {@link java.sql.SQLTransientConnectionException} ({@link #connectFailure}).
   */
  // Package-private for unit testing (DsqlSinkTaskTest); semantically internal.
  boolean isTransient(SQLException e) {
    if (OccRetry.retriesInProcess(e)) {
      return true; // 40001 or XX000 whose in-process budget ran out
    }
    // A closed/aborted connection often arrives with no SQLSTATE, or as a
    // dedicated connection-exception subclass -- treat both as transient.
    if (e instanceof java.sql.SQLNonTransientConnectionException
        || e instanceof java.sql.SQLRecoverableException
        || e instanceof java.sql.SQLTransientConnectionException) {
      return true;
    }
    String state = e.getSQLState();
    if (state == null) {
      // pgjdbc "connection has been closed" frequently carries no SQLSTATE.
      return true;
    }
    // 08 = connection exception; 57 = operator intervention (admin shutdown /
    // connection terminated) -- both mean "reconnect and retry", not "poison row".
    return state.startsWith("08") || state.startsWith("57");
  }

  /**
   * Bind statement parameters: delete binds PK values, upsert binds column values.
   *
   * <p>MySQL {@code TINYINT(1)} is the boolean convention and the schema converter
   * maps it to a DSQL {@code boolean} column, but Debezium serializes it as a plain
   * integer (INT16) with no logical schema name, so it arrives as a {@code Short}/
   * {@code Integer}. Binding that via {@code setObject} into a {@code boolean}
   * column fails ("column is of type boolean but expression is of type smallint").
   * We therefore consult the statement's parameter metadata and convert a numeric
   * bind to a {@link Boolean} when the target parameter is {@code BIT}/{@code BOOLEAN}:
   * 0 -&gt; false, 1 -&gt; true. Any other number is bound UNCHANGED, so Aurora DSQL
   * rejects it (42804) instead of storing a value it never had -- the pre-write value-fit
   * guard in {@link #put} normally refuses it first with a named reason ({@link ValueFit});
   * this is the backstop when the column types could not be read. The Full Load value
   * converter refuses the same values, so both data paths agree.
   *
   * <p>The MIRROR case is MySQL {@code BIT(1)}: Debezium serializes it as a plain
   * Kafka {@code BOOLEAN} (no logical schema name), but the schema converter maps
   * {@code BIT(n)} to a DSQL INTEGER column (smallint/integer/bigint), so it arrives
   * as a {@link Boolean} bound into an integer column and fails ("column is of type
   * smallint but expression is of type boolean"), DLQing every row of a table with a
   * {@code BIT(1)} column. We therefore convert a {@code Boolean} bind to {@code 0}/
   * {@code 1} when the target parameter is an integer type — mirroring the Full Load
   * BIT-&gt;int decode so both data paths agree. (Only BIT(1) reaches here as a
   * Boolean: BIT(2..64) arrives as {@code io.debezium.data.Bits} bytes and TINYINT(1)
   * as an INT16, so this never mis-coerces a genuine boolean-target column.)
   *
   * <p><b>By the column's type (plugin v61).</b> {@code types} is the table's, read before any
   * write ({@link Applicable#types}). A {@code String} for a column that is not text, varchar or
   * char is bound with {@code setObject(i, s, Types.OTHER)}, which pgjdbc sends untyped, so Aurora
   * DSQL parses it as the column's type -- the way Full Load's text reaches such a column. Bound
   * as {@code varchar} (pgjdbc's default for a string) it is rejected: 42804 on an insert or
   * update, 42883 on the key compare of a delete. A delete's value of another type for a text,
   * varchar or char key is bound as its text ({@link DebeziumTypeConverter#keyText}): an insert
   * casts it to the column's type, a compare does not (42883). A float for a numeric column is
   * bound as its shortest decimal text. Every other value, and every value when {@code types} is
   * empty, binds by its own type. Static: it can read no catalog.
   */
  private static void bind(
      PreparedStatement ps,
      ChangeEvent event,
      java.sql.ParameterMetaData meta,
      Map<String, ValueFit.TargetType> types)
      throws SQLException {
    List<Object> binds = event.isDelete() ? event.deleteBindValues() : event.values();
    for (int i = 0; i < binds.size(); i++) {
      Object value = binds.get(i);
      // The metadata is consulted only for a Number (boolean target?) or a Boolean (integer
      // target?), exactly as before: every other value goes straight to setObject.
      boolean booleanParam =
          value instanceof Number && meta != null && isBooleanParam(meta, i + 1);
      boolean integerParam =
          (value instanceof Boolean || value instanceof java.math.BigDecimal)
              && meta != null
              && isIntegerParam(meta, i + 1);
      // A MySQL TIME duration (bound as an interval) into a time column: PostgreSQL's
      // assignment cast interval -> time keeps only the time of day (30:00:00 would land as
      // 06:00:00), so when the value-fit guard could not read the column types this refuses
      // it here, by name, rather than store a different value.
      if (meta != null && isDurationIntoTime(value, meta, i + 1)) {
        List<String> columns = event.isDelete() ? event.pkColumns() : event.columns();
        String column = i < columns.size() ? columns.get(i) : ("parameter " + (i + 1));
        throw new SQLException(
            "Column " + column + ": a MySQL TIME outside 00:00:00..24:00:00 is a duration,"
                + " which a time-of-day column cannot hold (remap the column to interval at"
                + " Schema Conversion, as for Full Load)",
            "22008");
      }
      ValueFit.TargetType type =
          value instanceof String
                  || value instanceof Float
                  || value instanceof Double
                  || event.isDelete()
              ? types.get(ValueRange.storedName(bindColumn(event, i)))
              : null;
      if (type != null
          && type.isUuid()
          && value instanceof byte[] bytes
          && bytes.length != ValueFit.UUID_BYTES) {
        throw new SQLException( // a delete's key: an insert or update was refused before
            "Column " + bindColumn(event, i) + ": " + ValueFit.Rule.NOT_A_UUID.phrase(type),
            "22P02");
      }
      if (type != null && value instanceof String text && type.bindsStringUntyped()) {
        if (type.isBytea()) {
          throw new SQLException( // a delete's key: an insert or update was refused before
              "Column " + bindColumn(event, i) + ": " + ValueFit.Rule.NOT_BYTEA.phrase(type),
              "22P02");
        }
        ps.setObject(i + 1, text, java.sql.Types.OTHER); // untyped: Aurora DSQL parses it
        continue;
      }
      if (type != null
          && type.kind() == ValueFit.Kind.NUMERIC
          && (value instanceof Float || value instanceof Double)
          && Double.isFinite(((Number) value).doubleValue())) {
        // Bound as a float, a numeric keeps 6 or 15 digits of it (123456.7 becomes 123457).
        ps.setObject(
            i + 1,
            DebeziumTypeConverter.shortestDecimalText((Number) value),
            java.sql.Types.OTHER);
        continue;
      }
      if (type != null && type.kind() == ValueFit.Kind.CHARACTER) {
        String text = value instanceof String ? null : DebeziumTypeConverter.keyText(value);
        if (text != null) {
          value = text;
        }
      }
      ps.setObject(i + 1, bindValue(value, booleanParam, integerParam));
    }
  }

  /**
   * The column bound at 0-based placeholder {@code i} of {@code event}'s statement: an upsert's
   * {@link ChangeEvent#columns()}; a delete's key columns, then any spared columns
   * ({@link ChangeEvent#deleteBindValues()}). {@code null} past the end. Pure and
   * package-private for tests.
   */
  static String bindColumn(ChangeEvent event, int i) {
    if (!event.isDelete()) {
      List<String> columns = event.columns();
      return i < columns.size() ? columns.get(i) : null;
    }
    List<String> key = event.pkColumns();
    if (i < key.size()) {
      return key.get(i);
    }
    List<String> spared = event.unlessColumns();
    int j = i - key.size();
    return spared != null && j < spared.size() ? spared.get(j) : null;
  }

  /** An interval (a TIME duration) bound to a time / timetz parameter. */
  static boolean isDurationIntoTime(Object value, java.sql.ParameterMetaData meta, int idx) {
    if (!(value instanceof org.postgresql.util.PGobject pg) || !"interval".equals(pg.getType())) {
      return false;
    }
    try {
      int type = meta.getParameterType(idx);
      return type == java.sql.Types.TIME || type == java.sql.Types.TIME_WITH_TIMEZONE;
    } catch (SQLException ignored) {
      return false;
    }
  }

  /**
   * The object to bind for {@code value}: a Number becomes a Boolean only when it is EXACTLY
   * 0 or 1 and the parameter is boolean; a Boolean becomes 0/1 when the parameter is an
   * integer; a whole {@link java.math.BigDecimal} becomes a {@code Long} when the parameter is
   * an integer; anything else is the ORIGINAL object (never a rescaled or converted copy). Pure
   * and package-private for tests.
   *
   * <p>The BigDecimal case is the key of a numeric column made a bigint identity (a PostgreSQL
   * {@code numeric(12,0)} serial key, or an opted-in MySQL {@code bigint unsigned}), which
   * Debezium sends as a decimal: bound as NUMERIC, {@code "id" = ?} resolves to
   * {@code "id"::numeric = $1}, which the bigint primary key cannot serve, so every DELETE
   * (and move) scanned the whole table. A fractional or out-of-range one is bound unchanged,
   * for the value-fit guard or Aurora DSQL to refuse by name.
   */
  static Object bindValue(Object value, boolean booleanParam, boolean integerParam) {
    if (booleanParam && value instanceof Number n && ValueFit.isZeroOrOne(n)) {
      return n.longValue() != 0L;
    }
    if (integerParam && value instanceof Boolean b) {
      return b ? 1 : 0;
    }
    if (integerParam && value instanceof java.math.BigDecimal d) {
      try {
        return d.longValueExact();
      } catch (ArithmeticException notWhole) {
        return value;
      }
    }
    return value;
  }

  /**
   * Fetch a statement's parameter metadata ONCE, tolerating drivers that can't
   * describe params before execute. Hoisted out of {@link #bind} because on pgjdbc
   * {@code getParameterMetaData()} issues a server-side Parse/Describe round-trip;
   * calling it per row (as the old bind did) generated one extra round-trip per
   * change event — the dominant cost on a latency-bound sink (it showed up as
   * ~1 read-only transaction per applied row in DSQL's TotalTransactions metric).
   * The parameter types are identical for every row of a given SQL, so one fetch
   * per statement is all that is needed.
   *
   * <p>A {@code 40001} or {@code XX000} ({@link OccRetry#retriesInProcess}) is rethrown, not
   * swallowed: it belongs to the transaction, not to the driver, and OccRetry rolls back and
   * re-runs the transaction. Swallowed inside an open transaction it left the transaction
   * aborted (25P02 on the next execute, never retried); at a transaction's start it bound a
   * TINYINT(1) 0/1 without the boolean conversion (42804: dead-lettered, and a false
   * TYPE_CHANGE cool-down). Any other failure still falls back to plain {@code setObject}
   * binding -- 0A000, 42703 and a null SQLSTATE (a driver limitation, which would otherwise be
   * redelivered forever) included -- and a connection-level one (08, 57) fails again at
   * execute, where it is transient. The failure is kept ({@link Described#cause}): inside an
   * open transaction -- a move's upsert after its delete, or any statement group after a
   * chunk's first -- it aborted the transaction, and the execute then fails only with the
   * 25P02 that names no cause, so the describe's own error (such as 42703, a column the target
   * lacks) is reported in its place.
   */
  private static Described describe(PreparedStatement ps) throws SQLException {
    try {
      return new Described(ps.getParameterMetaData(), null);
    } catch (SQLException e) {
      if (OccRetry.retriesInProcess(e)) {
        // An OCC conflict (OC001: a stale catalog) or Aurora DSQL's server unavailable
        // (XX000) is the transaction's, not the driver's: swallowed, it left an open
        // transaction aborted, or bound a 0/1 without the boolean conversion. OccRetry
        // rolls back and re-runs the transaction.
        throw e;
      }
      return new Described(null, e); // fall back to plain setObject binding; keep the cause
    }
  }

  /** "current transaction is aborted, commands ignored until end of transaction block". */
  static final String IN_FAILED_TRANSACTION_SQLSTATE = "25P02";

  /**
   * A statement's parameter describe: its metadata, or {@code null} with the describe's own
   * failure kept. pgjdbc sends the describe with no BEGIN, so at a transaction's start a failed
   * describe aborts nothing and the execute reports its own error; inside an open transaction
   * (a move's upsert after its delete, any statement group after a chunk's first) it aborts the
   * transaction, and the execute then fails with 25P02, which names no cause.
   */
  record Described(java.sql.ParameterMetaData meta, SQLException failure) {
    /** The describe's failure when {@code executeFailure} is only the 25P02 it caused. */
    SQLException cause(SQLException executeFailure) {
      return failure != null
              && IN_FAILED_TRANSACTION_SQLSTATE.equals(executeFailure.getSQLState())
          ? failure
          : executeFailure;
    }
  }

  /** True when prepared-statement parameter {@code idx} (1-based) targets boolean. */
  private static boolean isBooleanParam(java.sql.ParameterMetaData meta, int idx) {
    try {
      int type = meta.getParameterType(idx);
      return type == java.sql.Types.BOOLEAN || type == java.sql.Types.BIT;
    } catch (SQLException ignored) {
      return false;
    }
  }

  /**
   * True when prepared-statement parameter {@code idx} (1-based) targets an integer
   * type (the DSQL target for a MySQL {@code BIT(n)} column: smallint/integer/bigint).
   * Used to coerce a {@code BIT(1)} Boolean into 0/1 — see {@link #bind}.
   */
  private static boolean isIntegerParam(java.sql.ParameterMetaData meta, int idx) {
    try {
      int type = meta.getParameterType(idx);
      return type == java.sql.Types.SMALLINT
          || type == java.sql.Types.INTEGER
          || type == java.sql.Types.BIGINT
          || type == java.sql.Types.TINYINT;
    } catch (SQLException ignored) {
      return false;
    }
  }

  private void rollbackQuietly() {
    try {
      if (connection != null && !connection.isClosed()) {
        connection.rollback();
      }
    } catch (SQLException | RuntimeException e) {
      // A failed rollback, whatever its SQLSTATE, may leave the session holding the aborted
      // transaction (pgjdbc's isValid() still answers true in one, and Aurora DSQL keeps a
      // connection open across an XX000): drop it, so the next transaction opens a new session
      // instead of failing with 25P02 -- which dead-lettered the next healthy row.
      discardConnection();
    }
  }

  /**
   * {@code work} under {@link OccRetry} with this task's budget ({@code occ.max.retries}
   * attempts, {@code occ.retry.backoff.ms} base backoff) and step between attempts
   * ({@link #beforeRetry}). Every in-process retry of the sink runs through it: a chunk
   * ({@link #applyChunk}), one row ({@link #commitOne}) and the two catalog reads
   * ({@link #readTargetTypes}, {@link #readSourceKeyIndex}).
   *
   * <p>An unchecked exception is the driver's: its connection is dropped, and the work runs once
   * more on a new one, so a row is never refused for what an earlier one did to the driver. A
   * second one is the work's own: a chunk is then applied row by row, and a single row is
   * dead-lettered ({@link #driverFailure}).
   */
  private <T> T retried(OccRetry.SqlWork<T> work) throws SQLException {
    for (int attempt = 1; ; attempt++) {
      try {
        return OccRetry.withRetry(
            work, this::beforeRetry, config.maxRetries(), config.retryBackoffMs());
      } catch (ConnectException e) {
        throw e; // the sink's own
      } catch (RuntimeException e) {
        discardConnection();
        if (attempt == 2) {
          throw driverFailure(e);
        }
      }
    }
  }

  /**
   * A permanent failure with SQLSTATE HY000 (a general error) for an unchecked exception of the
   * driver. It names the exception's class and not its message, which can hold a value.
   */
  private static SQLException driverFailure(RuntimeException e) {
    SQLException failure =
        new SQLException(
            "The PostgreSQL driver failed on this statement, on two connections: "
                + e.getClass().getName(),
            "HY000");
    failure.setStackTrace(e.getStackTrace());
    return failure;
  }

  /**
   * {@link OccRetry}'s step between attempts at every call site ({@link #retried}): count the
   * retry by its SQLSTATE (logged once per offset commit, {@link #logRetrySummary}), then
   * {@link #rollbackBeforeRetry}. Package-private for tests.
   */
  void beforeRetry(SQLException retried) {
    if (OccRetry.SERVER_UNAVAILABLE_SQLSTATE.equals(retried.getSQLState())) {
      unavailableRetries++;
    } else {
      occRetries++; // OccRetry retries only a 40001 or an XX000
    }
    rollbackBeforeRetry();
  }

  /**
   * Log, once, how many transactions Aurora DSQL asked this task to retry since the last call,
   * by SQLSTATE, and reset the counts; nothing when there were none (the steady state). One
   * INFO line per offset commit at most: a retry is an expected condition, but one that
   * succeeded left no trace at all, so a slowdown from Aurora DSQL asking for retries could not
   * be told from an undersized sink. Package-private for tests; true when it logged.
   */
  boolean logRetrySummary() {
    long occ = occRetries;
    long unavailable = unavailableRetries;
    if (occ == 0L && unavailable == 0L) {
      return false;
    }
    occRetries = 0L;
    unavailableRetries = 0L;
    log.info(RETRY_SUMMARY, occ + unavailable, occ, unavailable);
    return true;
  }

  /** Package-private view for tests: the retries since the last summary, by SQLSTATE. */
  long retriesSinceSummary(String sqlState) {
    return OccRetry.SERVER_UNAVAILABLE_SQLSTATE.equals(sqlState) ? unavailableRetries : occRetries;
  }

  /**
   * {@link OccRetry}'s step between attempts: roll back what the failed attempt left, so the
   * next attempt starts on a clean transaction (after a COMMIT-time 40001 or XX000 there is
   * nothing to roll back and pgjdbc sends nothing). If the rollback itself fails, the
   * connection is dropped, so the next attempt opens a new session instead of running on a
   * transaction in an unknown state. Package-private for tests.
   */
  void rollbackBeforeRetry() {
    try {
      if (connection != null && !connection.isClosed()) {
        connection.rollback();
      }
    } catch (SQLException | RuntimeException e) {
      // SQLSTATE only: the driver message is not logged (Property 7).
      log.warn(
          "Could not roll back the failed attempt before its retry (sqlstate={}); the retry "
              + "opens a new connection",
          e instanceof SQLException sql ? sql.getSQLState() : null);
      discardConnection();
    }
  }

  /**
   * Drop the cached connection after a transient/connectivity failure so the next
   * {@link #connection()} opens a fresh one. {@code isValid(2)} can return true on
   * a half-open socket, so a connection that just failed must not be reused -- we
   * close it best-effort and null the field to force a reconnect on retry.
   */
  private void discardConnection() {
    Connection stale = this.connection;
    this.connection = null;
    if (stale != null) {
      try {
        stale.close();
      } catch (SQLException | RuntimeException ignored) {
        // best-effort; the field is already cleared so the next call reconnects
      }
    }
  }

  /**
   * Called by Connect on each offset commit: hand the per-table deltas accumulated
   * since the last emit to the background metrics thread, then return immediately.
   *
   * <p><b>This must not block.</b> Connect calls {@code flush()} inside the offset
   * commit, which it bounds by {@code offset.flush.timeout.ms}; a blocking
   * PutMetricData here could exhaust that budget and produce a repeating "Commit of
   * offsets timed out" — i.e. a best-effort monitor degrading replication. So the
   * network call is queued, never awaited (see {@link #scheduleEmit}).
   *
   * <p>Before that, each change still held on a unique index counts as replication lag (now
   * minus its source commit time) without an op, so its table's {@code ReplicationLagMs} grows
   * while it waits -- no write applies it, so nothing else would report it -- and drops once it
   * applies or is dead-lettered. Then the retries since the last commit are logged (one INFO
   * line at most). Both are in-memory work on the task thread.
   */
  @Override
  public void flush(Map<TopicPartition, OffsetAndMetadata> offsets) {
    for (UniqueHold hold : holds.values()) {
      if (hold.ended == null) {
        recordLag(hold.head.event());
      }
    }
    logRetrySummary();
    scheduleEmit();
  }

  @Override
  public void stop() {
    // A hold dies with the task: its partition's commit was capped at it, so it is read again.
    holds.clear();
    pausedByHold.clear();
    releasedCaps.clear();
    refusedAhead.clear();
    // Task teardown, no longer on the commit path -- emit the final window INLINE so
    // counts accumulated since the last commit are not lost to a daemon thread dying
    // with the JVM. Bounded by the SDK's own timeouts and swallowed like every other
    // emission, so a slow CloudWatch delays only this shutdown, never replication.
    shutdownMetricsExecutor();
    emitMetrics();
    closeCloudWatchQuietly();
    try {
      if (connection != null && !connection.isClosed()) {
        connection.close();
      }
    } catch (SQLException | RuntimeException ignored) {
      // best-effort
    }
  }

  // --- Per-table applied-ops metric helpers (best-effort; never affect apply) ---

  /** Count every applied event by op kind (insert/update/delete) into its table. */
  private void recordOps(List<Applicable> chunk) {
    if (!metricsEnabled) {
      return;
    }
    for (Applicable a : chunk) {
      recordOps(a.event());
    }
  }

  // Package-private (not private) so a same-package test can assert the COUNTING rule
  // directly. One source DELETE is counted once: put() skips the tombstone Debezium sends
  // after its op=d, so only the op=d is applied and counted.
  void recordOps(ChangeEvent event) {
    if (!metricsEnabled) {
      return;
    }
    // Count the applied op by KIND (inserts / updates / deletes). Unlike the old net
    // counter (which added netRowDelta and skipped delta==0), updates ARE counted --
    // they were previously invisible in "net rows".
    final Map<String, LongAdder> counter =
        event.isDelete()
            ? deletesByTable
            : event.isInsert() ? insertsByTable : updatesByTable;
    counter.computeIfAbsent(event.table(), t -> new LongAdder()).increment();
    recordLag(event);
  }

  /**
   * End-to-end replication lag of {@code event} -- applied just now, or still held on a unique
   * index: how long from the source commit (source.ts_ms) to now. Keeps the WORST lag per table
   * since the last emit; counts no op. Clamped to >= 0 (source/target clock skew can make a
   * fresh event read slightly negative). Only when source.ts_ms was present.
   */
  private void recordLag(ChangeEvent event) {
    if (!metricsEnabled) {
      return;
    }
    long src = event.sourceTsMs();
    if (src > 0L) {
      long lag = Math.max(0L, System.currentTimeMillis() - src);
      lagByTable.computeIfAbsent(event.table(), t -> new AtomicLong(0L)).accumulateAndGet(lag, Math::max);
    }
  }

  /**
   * Append one COUNT {@link MetricDatum} per table (dimensions Stack + Table) for the
   * counts accumulated in {@code byTable} since the last emit, then reset each counter
   * ({@code sumThenReset}). A table with a zero count this window emits nothing.
   */
  private void emitOpCounter(
      List<MetricDatum> data, Map<String, LongAdder> byTable, String metricName) {
    for (Map.Entry<String, LongAdder> e : byTable.entrySet()) {
      long count = e.getValue().sumThenReset();
      if (count == 0) {
        continue;
      }
      data.add(
          MetricDatum.builder()
              .metricName(metricName)
              .dimensions(
                  Dimension.builder().name("Stack").value(metricsStack).build(),
                  Dimension.builder().name("Table").value(e.getKey()).build())
              .value((double) count)
              .unit(StandardUnit.COUNT)
              .build());
    }
  }

  /**
   * Emit the per-table applied-ops counters ({@code InsertsApplied} /
   * {@code UpdatesApplied} / {@code DeletesApplied}) and the worst replication lag
   * ({@code ReplicationLagMs}) accumulated since the last emit, then reset. A failure
   * is logged and swallowed: the metrics are a monitor, so emission must never fail
   * replication.
   *
   * <p><b>Runs on the background metrics thread</b> (queued by {@link #scheduleEmit}),
   * concurrently with the Connect worker's {@code put()} — it is deliberately NOT on
   * the offset-commit path. That is safe because each counter is read-and-cleared
   * atomically ({@link LongAdder#sumThenReset()} / {@link AtomicLong#getAndSet}): an
   * apply that increments during an emission lands either in this window or the next,
   * never in both and never lost. {@link #scheduleEmit} keeps at most one emission in
   * flight, so two windows cannot interleave their resets. The exception is
   * {@link #stop()}, which emits inline after the executor is shut down.
   *
   * <p>Package-private and overridable so a test can substitute a slow emission and
   * assert that {@code flush()} does not wait for it.
   */
  void emitMetrics() {
    if (!metricsEnabled) {
      return;
    }
    List<MetricDatum> data = new ArrayList<>();
    // Applied-ops counters: one COUNT datum per (table, kind) for the counts since the
    // last emit, then reset. A table/kind idle this window emits nothing.
    emitOpCounter(data, insertsByTable, METRIC_INSERTS);
    emitOpCounter(data, updatesByTable, METRIC_UPDATES);
    emitOpCounter(data, deletesByTable, METRIC_DELETES);
    // Replication lag (gauge): the worst apply-time lag per table since the last
    // emit, then reset. getAndSet(0) reads-and-clears so an idle next window (no
    // events) emits no datapoint (= caught up). Same Stack+Table dimensions and the
    // same PutMetricData request as the applied-ops datums above.
    for (Map.Entry<String, AtomicLong> e : lagByTable.entrySet()) {
      long lagMs = e.getValue().getAndSet(0L);
      if (lagMs <= 0L) {
        continue;
      }
      data.add(
          MetricDatum.builder()
              .metricName(METRIC_REPLICATION_LAG)
              .dimensions(
                  Dimension.builder().name("Stack").value(metricsStack).build(),
                  Dimension.builder().name("Table").value(e.getKey()).build())
              .value((double) lagMs)
              .unit(StandardUnit.MILLISECONDS)
              .build());
    }
    if (data.isEmpty()) {
      return;
    }
    try {
      // PutMetricData accepts up to 1000 datums/request; the captured-table count is
      // far below that, so one request per commit window suffices.
      cloudWatch()
          .putMetricData(
              PutMetricDataRequest.builder().namespace(METRIC_NAMESPACE).metricData(data).build());
    } catch (RuntimeException ex) {
      // Drop this window (do NOT re-accumulate: avoids unbounded growth if CloudWatch
      // stays unreachable); the next window re-reports its own delta.
      log.warn(
          "Could not emit CDC monitor metrics (InsertsApplied / UpdatesApplied / "
              + "DeletesApplied / ReplicationLagMs; best-effort; replication unaffected): {}",
          ex.toString());
    }
  }

  /**
   * Queue one {@link #emitMetrics()} on the background thread, or skip it.
   *
   * <p>Skips when an emission is already queued/running: a slow CloudWatch must not
   * build a backlog of windows. Nothing is lost by skipping — the counters are not
   * read until the emission runs, so the skipped window's counts simply roll into the
   * next one. Package-private so a test can drive it with an injected executor.
   */
  void scheduleEmit() {
    if (!metricsEnabled) {
      return;
    }
    ExecutorService executor = metricsExecutor;
    if (executor == null) {
      emitMetrics(); // no executor (e.g. a unit test): behave as before, inline
      return;
    }
    if (!emitInFlight.compareAndSet(false, true)) {
      return; // one already pending; its window will include these counts
    }
    try {
      executor.execute(
          () -> {
            try {
              emitMetrics();
            } finally {
              emitInFlight.set(false);
            }
          });
    } catch (RejectedExecutionException e) {
      // Executor already shut down (task stopping) -- drop this window; stop() emits
      // the final one inline.
      emitInFlight.set(false);
    }
  }

  /** Stop accepting new emissions and give an in-flight one a bounded moment to finish. */
  private void shutdownMetricsExecutor() {
    ExecutorService executor = metricsExecutor;
    this.metricsExecutor = null;
    if (executor == null) {
      return;
    }
    executor.shutdown();
    try {
      // Bounded: a hung PutMetricData must not hold up task shutdown.
      executor.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private CloudWatchClient cloudWatch() {
    CloudWatchClient client = cloudWatch;
    if (client == null) {
      synchronized (this) {
        client = cloudWatch;
        if (client == null) {
          client = CloudWatchClient.builder().region(Region.of(config.region())).build();
          cloudWatch = client;
        }
      }
    }
    return client;
  }

  private void closeCloudWatchQuietly() {
    CloudWatchClient client = cloudWatch;
    if (client != null) {
      try {
        client.close();
      } catch (RuntimeException ignored) {
        // best-effort
      }
      cloudWatch = null;
    }
  }

  /**
   * A change event paired with the SinkRecord it came from (for DLQ reporting), and its table's
   * column types as its put's pre-write pass read them ({@link #types}).
   */
  static final class Applicable {
    private final SinkRecord record;
    private final ChangeEvent event;
    private final Map<String, ValueFit.TargetType> types;
    private final StoredRow row;

    Applicable(SinkRecord record, ChangeEvent event) {
      this(record, event, Map.of(), null);
    }

    Applicable(
        SinkRecord record,
        ChangeEvent event,
        Map<String, ValueFit.TargetType> types,
        StoredRow row) {
      this.record = record;
      this.event = event;
      this.types = types == null ? Map.of() : types;
      this.row = row;
    }

    /** The {@link StoredRow} of a table whose key rounds, else {@code null}. */
    StoredRow row() {
      return row;
    }

    /**
     * The column types of this event's table, by stored name, which decide how its values bind
     * ({@link #bind}); empty when they could not be read. Kept with the event, so a held change's
     * later try, a one-row replay and a move's delete bind as its put read them, with no catalog
     * read.
     */
    Map<String, ValueFit.TargetType> types() {
      return types;
    }

    SinkRecord record() {
      return record;
    }

    ChangeEvent event() {
      return event;
    }
  }
}
