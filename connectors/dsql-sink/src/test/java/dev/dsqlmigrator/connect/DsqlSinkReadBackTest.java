// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * A task that starts in the middle of a partition of a table whose key rounds reads the changes
 * before it back, so that it knows which source row wrote each row last.
 *
 * Without that, the first change that it applies can be the delete of an UPDATE that has moved
 * another source row onto the same stored key, and Aurora DSQL loses that row.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DsqlSinkReadBackTest {

  // --- The source's changes -------------------------------------------------------------------------

  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .field("connector", Schema.STRING_SCHEMA)
          .field("schema", Schema.STRING_SCHEMA)
          .field("table", Schema.STRING_SCHEMA)
          .build();

  private static final Schema TIMESTAMP =
      SchemaBuilder.string().name(DebeziumTypeConverter.ZONED_TIMESTAMP).build();
  private static final Schema MILLIS =
      SchemaBuilder.int64().name(DebeziumTypeConverter.TIMESTAMP_MS).build();

  /**
   * A source row: {@code id} is a timestamptz, a timestamp(3) ({@link Instant}), or the number of a
   * table with an exact key. {@code lead} is the leading key column of a re-keyed table, else
   * {@code null}.
   */
  private record Row(Long lead, Object id, String v) {
    Row(Object id, String v) {
      this(null, id, v);
    }

    Struct image() {
      SchemaBuilder schema = SchemaBuilder.struct().optional();
      if (lead != null) {
        schema.field("lead", Schema.INT64_SCHEMA);
      }
      schema.field(
          "id",
          id instanceof String ? TIMESTAMP : id instanceof Instant ? MILLIS : Schema.INT64_SCHEMA);
      schema.field("v", Schema.OPTIONAL_STRING_SCHEMA);
      Object value = id instanceof Instant at ? (Object) at.toEpochMilli() : id;
      Struct image = new Struct(schema.build()).put("id", value).put("v", v);
      return lead == null ? image : image.put("lead", lead);
    }
  }

  private static final String DAYS = "days"; // its key is a timestamp, and a date on Aurora DSQL
  private static final String MORE_DAYS = "more_days";
  private static final String PLAIN = "plain"; // its key is a bigint on both

  private static TopicPartition partition(String table, int partition) {
    return new TopicPartition("dsqlcdc.shop." + table, partition);
  }

  private static final TopicPartition D = partition(DAYS, 0);
  private static final TopicPartition M = partition(MORE_DAYS, 0);
  private static final TopicPartition P = partition(PLAIN, 0);

  private static SinkRecord change(TopicPartition tp, long offset, Row before, Row after) {
    Struct image = (after == null ? before : after).image();
    Schema key = SchemaBuilder.struct().field("id", image.schema().field("id").schema()).build();
    Schema envelope =
        SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA)
            .field("before", image.schema())
            .field("after", image.schema())
            .field("source", SOURCE)
            .build();
    Struct source =
        new Struct(SOURCE)
            .put("connector", "postgresql")
            .put("schema", "shop")
            .put("table", tp.topic().substring("dsqlcdc.shop.".length()));
    Struct change =
        new Struct(envelope)
            .put("op", after == null ? "d" : before == null ? "c" : "u")
            .put("before", before == null ? null : before.image())
            .put("after", after == null ? null : image)
            .put("source", source);
    return new SinkRecord(
        tp.topic(), tp.partition(), key, new Struct(key).put("id", image.get("id")), envelope,
        change, offset);
  }

  private final ConnectSinkLoop connect = new ConnectSinkLoop();
  private final Map<TopicPartition, Long> ends = new HashMap<>();

  /** Write a change to the end of {@code tp}. */
  private void produce(TopicPartition tp, Row before, Row after) {
    long offset = ends.merge(tp, 1L, Long::sum) - 1;
    connect.append(change(tp, offset, before, after));
  }

  /** An UPDATE that changes the key, as Debezium sends it: a delete, its tombstone, an insert. */
  private void produceMove(TopicPartition tp, Row before, Row after) {
    SinkRecord delete = change(tp, ends.get(tp), before, null);
    produce(tp, before, null);
    connect.append(
        new SinkRecord(
            tp.topic(), tp.partition(), delete.keySchema(), delete.key(), null, null,
            ends.merge(tp, 1L, Long::sum) - 1));
    produce(tp, null, after);
  }

  private void partitionFrom(TopicPartition tp, long start) {
    connect.declare(tp, start);
    ends.put(tp, start);
  }

  private static String at(int day, int second) {
    return String.format("2024-01-%02dT12:%02d:%02dZ", day, second / 60, second % 60);
  }

  private static String date(int day) {
    return String.format("2024-01-%02d", day);
  }

  private static void put(
      Map<String, Map<String, String>> rows, String table, String key, String v) {
    rows.computeIfAbsent(table, k -> new TreeMap<>()).put(key, v);
  }

  // --- Aurora DSQL ----------------------------------------------------------------------------------

  /** The machine of a task stops, in the middle of a put. */
  private static final class Killed extends RuntimeException {}

  /** The rows on Aurora DSQL, by table and stored key; a unique index on v can be set. */
  private static final class Target {
    private static final Pattern NAME = Pattern.compile("\"([^\"]+)\"");

    Map<String, Map<String, String>> rows = new TreeMap<>(); // the committed ones
    private Map<String, Map<String, String>> working = new TreeMap<>();
    final List<String> statements = new ArrayList<>();
    final List<String> unique = new ArrayList<>(); // the tables with a unique index on v
    int killIn = -1; // statements until the task is killed
    int failIn = -1; // statements until one fails
    String failure;

    private static Map<String, Map<String, String>> copy(Map<String, Map<String, String>> rows) {
      Map<String, Map<String, String>> out = new TreeMap<>();
      rows.forEach((table, of) -> out.put(table, new TreeMap<>(of)));
      return out;
    }

    void seed(String table, String key, String v) {
      put(rows, table, key, v);
      working = copy(rows);
    }

    void remove(String table, String key) {
      rows.get(table).remove(key);
      working = copy(rows);
    }

    private void execute(String sql, List<Object> binds) throws SQLException {
      if (killIn >= 0 && killIn-- == 0) {
        throw new Killed();
      }
      if (failIn >= 0 && failIn-- == 0) {
        throw new SQLException("unavailable", failure);
      }
      List<String> names = new ArrayList<>();
      Matcher m = NAME.matcher(sql.contains(" ON CONFLICT") ? sql.split(" ON CONFLICT")[0] : sql);
      while (m.find()) {
        names.add(m.group(1));
      }
      String table = names.get(1);
      Map<String, String> of = working.computeIfAbsent(table, k -> new TreeMap<>());
      List<String> key = new ArrayList<>();
      String v = null;
      for (int i = 0; i < binds.size(); i++) {
        if (names.get(i + 2).equals("v")) {
          v = binds.get(i) instanceof byte[] bytes ? new String(bytes) : (String) binds.get(i);
        } else {
          key.add(DebeziumTypeConverter.keyText(binds.get(i)));
        }
      }
      String at = String.join(",", key);
      if (sql.startsWith("DELETE")) {
        of.remove(at);
        statements.add("delete " + table + " " + at);
        return;
      }
      if (v != null && unique.contains(table)) {
        for (Map.Entry<String, String> other : of.entrySet()) {
          if (!other.getKey().equals(at) && v.equals(other.getValue())) {
            throw HoldHarness.uniqueViolation("uk_v");
          }
        }
      }
      of.put(at, v);
      statements.add("insert " + table + " " + at + " " + v);
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
      return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private PreparedStatement statement(String sql) {
      List<Object> current = new ArrayList<>();
      List<List<Object>> batch = new ArrayList<>();
      return proxy(
          PreparedStatement.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "getParameterMetaData", "close" -> null;
                case "setObject" -> current.add(a[1]) ? null : null;
                case "addBatch" -> {
                  batch.add(new ArrayList<>(current));
                  current.clear();
                  yield null;
                }
                case "executeUpdate" -> {
                  execute(sql, batch.isEmpty() ? current : batch.get(0));
                  yield 1;
                }
                case "executeBatch" -> {
                  for (List<Object> binds : batch) {
                    execute(sql, binds);
                  }
                  yield new int[batch.size()];
                }
                default -> throw new UnsupportedOperationException(m.getName());
              });
    }

    /** A new connection, without what another one has not committed. */
    Connection connection() {
      working = copy(rows);
      return proxy(
          Connection.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "isClosed" -> false;
                case "isValid" -> true;
                case "prepareStatement" -> statement((String) a[0]);
                case "commit" -> {
                  rows = copy(working);
                  yield null;
                }
                case "rollback" -> {
                  working = copy(rows);
                  yield null;
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(m.getName());
              });
    }
  }

  private final Target dsql = new Target();
  private final HoldHarness.RecordingReporter dlq = new HoldHarness.RecordingReporter();
  private long nanos = 1;

  private final class Task extends DsqlSinkTask {
    final RecordingSinkTaskContext ctx = new RecordingSinkTaskContext();

    @Override
    long nanoTime() {
      return nanos;
    }

    @Override
    Map<String, ValueFit.TargetType> loadTargetTypes(String schema, String table) {
      if (typesUnknown) {
        return null;
      }
      return Map.of(
          "lead", ValueFit.TargetType.fromCatalog("bigint", null, null),
          "id", typesOfId.getOrDefault(table, ValueFit.TargetType.fromCatalog("date", null, null)),
          "v", ValueFit.TargetType.fromCatalog(typeOfV, null, null));
    }

    @Override
    boolean loadSourceKeyIndex(String schema, String table, List<String> columns) {
      return false;
    }

    @Override
    void emitMetrics() {
      // never CloudWatch in a unit test
    }

    @Override
    public void put(Collection<SinkRecord> records) {
      try {
        if (HoldHarness.get(this, "connection") == null) { // dropped after a failure
          HoldHarness.setField(this, "connection", dsql.connection());
        }
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
      super.put(records);
    }
  }

  /** Start a new task on each partition, from the committed offsets. */
  private Task start(int batchSize) throws Exception {
    Task task = new Task();
    task.initialize(task.ctx);
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
    props.put(DsqlSinkConnectorConfig.BATCH_SIZE, String.valueOf(batchSize));
    props.put(DsqlSinkConnectorConfig.TARGET_KEY_COLUMNS, targetKeys);
    task.startMetrics(props);
    HoldHarness.setField(task, "dlqReporter", dlq);
    connect.start(task, task.ctx);
    connect.clock = ms -> nanos += TimeUnit.MILLISECONDS.toNanos(ms);
    return task;
  }

  private String targetKeys = "";
  private String typeOfV = "text";
  private final Map<String, ValueFit.TargetType> typesOfId =
      new HashMap<>(Map.of(PLAIN, ValueFit.TargetType.fromCatalog("bigint", null, null)));
  private boolean typesUnknown;

  /** The rewinds that {@code task} has asked for. */
  private static List<String> rewinds(Task task) {
    return task.ctx.calls.stream()
        .filter(call -> call.startsWith("offset:"))
        .map(call -> call.substring("offset:dsqlcdc.shop.".length()))
        .toList();
  }

  private void pollAndCommit(int times) {
    for (int i = 0; i < times; i++) {
      connect.poll();
      connect.commit(false);
    }
  }

  // --- Reading back, step by step ---------------------------------------------------------------------

  /** Three rows (offsets 0 to 2), each moved to the next day by one UPDATE (3 to 11). */
  private void threeDaysMoved(TopicPartition tp) {
    for (int day = 5; day <= 7; day++) {
      produce(tp, null, new Row(at(day, day), "v" + day));
    }
    for (int day = 5; day <= 7; day++) {
      produceMove(tp, new Row(at(day, day), "v" + day), new Row(at(day + 1, day), "v" + day));
    }
  }

  private static final Map<String, String> MOVED =
      Map.of("2024-01-06", "v5", "2024-01-07", "v6", "2024-01-08", "v7");

  @Test
  void aTaskCanStartAtAnyChangeOfAnUpdate() throws Exception {
    for (int applied = 0; applied <= 12; applied++) {
      DsqlSinkReadBackTest test = new DsqlSinkReadBackTest();
      test.partitionFrom(D, 0L);
      test.threeDaysMoved(D);
      test.connect.maxPerPartition = 1;
      assertEquals(List.of(), rewinds(test.start(100))); // from the oldest change: none to read back
      test.pollAndCommit(applied);
      test.connect.crash();
      Task task = test.start(100);
      test.connect.drain(100);
      assertEquals(MOVED, test.dsql.rows.get(DAYS), "after " + applied);
      assertEquals(
          applied == 0 || applied == 12 ? List.of() : List.of("days-0:0"), rewinds(task));
    }
  }

  @Test
  void aPartitionReadBackWritesAndCommitsNothing() throws Exception {
    partitionFrom(D, 0L);
    partitionFrom(P, 0L);
    threeDaysMoved(D);
    connect.maxPerPartition = 5;
    start(100);
    pollAndCommit(1);
    connect.crash();
    dsql.statements.clear();
    connect.maxPerPartition = 3;
    for (long id = 1; id <= 5; id++) {
      produce(P, null, new Row(id, "p" + id));
    }
    start(100);
    connect.poll(); // days 5 to 7: left alone
    assertEquals(
        List.of("insert plain 1 p1", "insert plain 2 p2", "insert plain 3 p3"), dsql.statements);
    // Connect sets the current offsets to the end of the batch, and can commit before it rewinds.
    assertEquals(Map.of(D, 5L, P, 0L), connect.commit(false));
    connect.poll(); // 0 to 2
    assertEquals(List.of("insert plain 4 p4", "insert plain 5 p5"), dsql.statements.subList(3, 5));
    assertEquals(Map.of(D, 5L, P, 0L), connect.commit(false));
    connect.poll(); // 3 to 5
    assertEquals(List.of("insert days 2024-01-06 v5"), dsql.statements.subList(5, 6));
    assertEquals(Map.of(D, 6L, P, 5L), connect.commit(false));
    connect.drain(100);
    assertEquals(MOVED, dsql.rows.get(DAYS));
  }

  @Test
  void aChangeThatWasRefusedIsNotReportedAgain() throws Exception {
    typeOfV = "bytea";
    partitionFrom(D, 0L);
    produce(D, null, new Row(at(1, 0), "\\x0"));
    produce(D, null, new Row("no time", "a"));
    produce(D, null, new Row(at(2, 0), "x".repeat(DsqlSinkTask.DSQL_MAX_VALUE_BYTES + 1)));
    produce(D, null, new Row(at(3, 0), "b"));
    start(100);
    pollAndCommit(1);
    assertEquals(3, dlq.records.size());
    connect.crash();
    produce(D, new Row(at(3, 0), "b"), null);
    assertEquals(List.of("days-0:0"), rewinds(drained(start(100))));
    assertEquals(3, dlq.records.size());
    assertEquals(Map.of(), dsql.rows.get(DAYS));
  }

  private Task drained(Task task) {
    connect.drain(100);
    return task;
  }

  @Test
  void aRedeliveredPutAsksOnce() throws Exception {
    partitionFrom(D, 0L);
    partitionFrom(P, 0L);
    threeDaysMoved(D);
    connect.maxPerPartition = 5;
    start(100);
    pollAndCommit(1);
    connect.crash();
    dsql.statements.clear();
    produce(P, null, new Row(1L, "p1"));
    Task task = start(100);
    dsql.failIn = 0;
    dsql.failure = "08006";
    assertFalse(connect.poll());
    assertEquals(List.of(), rewinds(task)); // the same records come again, before any rewind
    assertTrue(connect.poll());
    assertEquals(List.of("insert plain 1 p1"), dsql.statements);
    connect.drain(100);
    assertEquals(List.of("days-0:0"), rewinds(task));
    assertEquals(MOVED, dsql.rows.get(DAYS));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPartitionThatGoesWhileItIsReadBackIsReadBackAgain(boolean lost) throws Exception {
    partitionFrom(D, 0L);
    partitionFrom(M, 0L);
    threeDaysMoved(D);
    threeDaysMoved(M);
    connect.maxPerPartition = 5;
    start(100);
    pollAndCommit(1);
    connect.crash();
    connect.maxPerPartition = 1;
    Task task = start(100);
    pollAndCommit(2);
    assertEquals(List.of("days-0:0", "more_days-0:0"), sorted(rewinds(task)));
    connect.inConsumerPoll = () -> connect.rebalance(List.of(D), lost);
    connect.drain(100);
    // The other one goes on where it was.
    assertEquals(List.of("days-0:0", "days-0:0", "more_days-0:0"), sorted(rewinds(task)));
    assertEquals(MOVED, dsql.rows.get(DAYS));
    assertEquals(MOVED, dsql.rows.get(MORE_DAYS));
  }

  private static List<String> sorted(List<String> of) {
    return of.stream().sorted().toList();
  }

  @Test
  void aTaskForgetsWhoWroteTheRowsOfAPartitionItLosesAlone() throws Exception {
    // Another task writes them then, and this one can get the partition back.
    partitionFrom(D, 0L);
    partitionFrom(M, 0L);
    threeDaysMoved(D);
    threeDaysMoved(M);
    connect.maxPerPartition = 6;
    Task task = start(100);
    pollAndCommit(1);
    assertEquals(4, task.lastWriters.size()); // two rows of each table so far
    connect.rebalance(List.of(M), false);
    assertEquals(2, task.lastWriters.size());
    connect.drain(100);
    assertEquals(List.of("more_days-0:0"), rewinds(task));
    assertEquals(MOVED, dsql.rows.get(DAYS));
    assertEquals(MOVED, dsql.rows.get(MORE_DAYS));
  }

  @Test
  void aPartitionWithNoOlderChangeStartsAtOnceAfterTheRewind() throws Exception {
    // Kafka has deleted the older ones: the consumer goes on at the oldest that it has.
    partitionFrom(D, 1_000L);
    threeDaysMoved(D);
    Task task = start(100);
    pollAndCommit(1);
    assertEquals(List.of("days-0:0"), rewinds(task));
    assertEquals(List.of(), dsql.statements);
    pollAndCommit(1);
    assertEquals(MOVED, dsql.rows.get(DAYS));
    assertEquals(Map.of(D, 1_012L), connect.committed);
  }

  @Test
  void onlyTheChangesThatTheTaskCanRememberAreReadBack() throws Exception {
    partitionFrom(D, 0L);
    for (int i = 0; i < 20; i++) {
      produce(D, null, new Row(at(1 + i, i), "v"));
    }
    connect.maxPerPartition = 15;
    start(100);
    pollAndCommit(1);
    connect.crash();
    Task task = start(100);
    task.lastWritersKept = 4;
    connect.drain(100);
    assertEquals(List.of("days-0:3"), rewinds(task));
    assertEquals(4, task.lastWriters.size());
  }

  @Test
  void aTableWithAnExactKeyIsNotReadBack() throws Exception {
    partitionFrom(P, 500L);
    produce(P, null, new Row(1L, "p1"));
    Task task = start(100);
    pollAndCommit(1);
    assertEquals(List.of(), task.ctx.calls);
    assertEquals(0, task.lastWriters.size());
    Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(P, new OffsetAndMetadata(501L));
    assertSame(offsets, task.preCommit(offsets));
    assertEquals(Map.of(P, 501L), connect.committed);
  }

  @ParameterizedTest
  @ValueSource(ints = {3, 2})
  void aTimestampKeyWithTheDigitsOfTheSourceIsNotReadBack(int digits) throws Exception {
    typesOfId.put(
        DAYS, ValueFit.TargetType.fromCatalog("timestamp without time zone", null, digits));
    partitionFrom(D, 500L);
    Row row = new Row(Instant.parse("2024-01-05T12:00:00.123Z"), "a");
    produce(D, null, row);
    produce(D, row, null);
    Task task = start(100);
    connect.drain(100);
    assertEquals(digits == 3 ? List.of() : List.of("days-0:0"), rewinds(task));
    assertEquals(Map.of(D, 502L), connect.committed);
    assertEquals(Map.of(), dsql.rows.get(DAYS));
  }

  /** A timestamptz(3) key: a change does not tell how many digits the source keeps. */
  private void daysWithDigits() {
    typesOfId.put(DAYS, ValueFit.TargetType.fromCatalog("timestamp with time zone", null, 3));
  }

  @Test
  void aTableWhoseKeysLoseNothingIsReadBackOnlyForADelete() throws Exception {
    daysWithDigits();
    partitionFrom(D, 0L);
    produce(D, null, new Row(at(5, 0), "a"));
    produce(D, null, new Row("2024-01-05T12:00:00.0001Z", "b")); // the row of a, for a while
    start(100);
    pollAndCommit(1);
    connect.crash();
    produce(D, null, new Row(at(6, 0), "c"));
    produce(D, new Row(at(6, 0), "c"), new Row(at(6, 0), "d"));
    Task task = start(100);
    pollAndCommit(2);
    assertEquals(List.of(), task.ctx.calls);
    assertEquals(0, task.lastWriters.size());
    assertEquals(Map.of(D, 4L), connect.committed);
    produce(D, new Row(at(5, 0), "a"), null);
    connect.drain(100);
    assertEquals(List.of("days-0:0"), rewinds(task));
    assertEquals(
        Map.of("2024-01-05 12:00:00+00", "b", "2024-01-06 12:00:00+00", "d"), dsql.rows.get(DAYS));
  }

  @Test
  void aMoveThatKeepsTheSourceKeyIsReadBackForToo() throws Exception {
    targetKeys = "shop\\.days:lead,id";
    daysWithDigits();
    partitionFrom(D, 0L);
    produce(D, null, new Row(5L, at(7, 0), "a"));
    produce(D, null, new Row(5L, "2024-01-07T12:00:00.0001Z", "b"));
    start(100);
    pollAndCommit(1);
    connect.crash();
    produce(D, new Row(5L, at(7, 0), "a"), new Row(6L, at(7, 0), "a"));
    assertEquals(List.of("days-0:0"), rewinds(drained(start(100))));
    assertEquals(
        Map.of("5,2024-01-07 12:00:00+00", "b", "6,2024-01-07 12:00:00+00", "a"),
        dsql.rows.get(DAYS));
  }

  // --- With a held partition ---------------------------------------------------------------------------

  @Test
  void aPartitionThatIsHeldFirstIsReadBackAfterTheHold() throws Exception {
    dsql.unique.add(DAYS);
    dsql.seed(DAYS, "2024-01-30", "taken");
    partitionFrom(D, 0L);
    produce(D, null, new Row(at(5, 0), "a"));
    produce(D, null, new Row("infinity", "taken")); // such a key does not round
    produce(D, null, new Row(at(5, 1), "b"));
    produce(D, new Row(at(5, 0), "a"), null);
    connect.maxPerPartition = 1;
    start(100);
    pollAndCommit(1);
    connect.crash();
    connect.maxPerPartition = 100;
    Task task = start(100);
    connect.poll();
    assertEquals(Map.of(D, 1L), task.heldOffsets());
    assertEquals(List.of(), rewinds(task));
    dsql.remove(DAYS, "2024-01-30");
    connect.drain(100);
    assertEquals(Map.of("infinity", "taken", "2024-01-05", "b"), dsql.rows.get(DAYS));
    assertTrue(rewinds(task).contains("days-0:0"));
    assertEquals(List.of(), dlq.names());
  }

  @Test
  void aChangeAfterAHoldThatEndsInTheSamePutIsNotLost() throws Exception {
    TopicPartition other = partition(DAYS, 1);
    dsql.unique.add(DAYS);
    dsql.seed(DAYS, "2024-01-30", "taken");
    partitionFrom(D, 0L);
    partitionFrom(other, 0L);
    produce(D, null, new Row(at(5, 0), "a"));
    start(100);
    pollAndCommit(1);
    connect.crash();
    produce(D, null, new Row("infinity", "taken"));
    produce(D, null, new Row("-infinity", "b"));
    produce(D, null, new Row(at(6, 0), "c"));
    produce(other, new Row(at(30, 0), "taken"), null);
    start(100);
    connect.drain(100);
    assertEquals(
        Map.of("2024-01-05", "a", "infinity", "taken", "-infinity", "b", "2024-01-06", "c"),
        dsql.rows.get(DAYS));
  }

  @Test
  void anOlderImageThatADeleteInTheSamePutReplacesIsNotHeld() throws Exception {
    daysWithDigits();
    dsql.unique.add(DAYS);
    partitionFrom(D, 0L);
    produce(D, null, new Row(at(4, 0), "x"));
    produce(D, null, new Row(at(5, 0), "a"));
    produceMove(D, new Row(at(5, 0), "a"), new Row(at(6, 0), "a"));
    connect.maxPerPartition = 1;
    start(100);
    pollAndCommit(1);
    connect.maxPerPartition = 100;
    connect.poll();
    connect.crash(); // all are applied, only the first is committed
    assertEquals(Map.of(D, 1L), connect.committed);
    Task task = start(100);
    connect.drain(100);
    assertEquals(List.of("days-0:0"), rewinds(task));
    assertEquals(List.of(), dlq.names());
    assertEquals(
        Map.of("2024-01-04 12:00:00+00", "x", "2024-01-06 12:00:00+00", "a"), dsql.rows.get(DAYS));
  }

  @Test
  void aChangeWrittenBeforeAHoldIsNotLostInARedelivery() throws Exception {
    // The key's type is known at the second try only, where the change is before the hold.
    dsql.unique.add(DAYS);
    dsql.seed(DAYS, "2024-01-30", "taken");
    partitionFrom(D, 0L);
    partitionFrom(P, 0L);
    produce(D, null, new Row(at(5, 0), "a"));
    produce(D, null, new Row(at(6, 0), "b"));
    produce(D, null, new Row("infinity", "taken"));
    produce(D, null, new Row(at(6, 1), "c"));
    produce(D, new Row(at(6, 0), "b"), null);
    connect.maxPerPartition = 1;
    start(1);
    pollAndCommit(1);
    connect.crash();
    produce(P, null, new Row(1L, "p1"));
    connect.maxPerPartition = 2;
    Task task = start(1);
    typesUnknown = true;
    dsql.failIn = 2; // after b and "taken"
    dsql.failure = "08006";
    assertFalse(connect.poll());
    assertEquals(Map.of(D, 2L), task.heldOffsets());
    typesUnknown = false;
    nanos += ValueFit.UNKNOWN_RETRY_NANOS;
    assertTrue(connect.poll());
    dsql.remove(DAYS, "2024-01-30");
    connect.drain(100);
    dsql.rows.get(DAYS).remove("2024-01-06 12:00:00+00"); // b, whose key was not rounded yet
    assertEquals(
        Map.of("2024-01-05", "a", "infinity", "taken", "2024-01-06", "c"), dsql.rows.get(DAYS));
    assertEquals(List.of(), dlq.names());
  }

  @Test
  void aHeldMoveStillSparesTheRowOfAnotherSourceRowAfterARebalance() throws Exception {
    targetKeys = "shop\\.days:lead,id;shop\\.more_days:lead,id";
    dsql.unique.add(DAYS);
    dsql.seed(DAYS, "9,2024-01-30", "taken");
    partitionFrom(D, 0L);
    partitionFrom(M, 0L);
    produce(M, null, new Row(5L, at(7, 0), "a"));
    produce(D, null, new Row(5L, at(7, 0), "a"));
    produce(D, null, new Row(5L, at(7, 1), "b"));
    produce(D, new Row(5L, at(7, 0), "a"), new Row(6L, at(7, 0), "taken"));
    Task task = start(100);
    pollAndCommit(1);
    assertEquals(Map.of(D, 2L), task.heldOffsets());
    connect.rebalance(List.of(M), false);
    dsql.remove(DAYS, "9,2024-01-30");
    connect.drain(100);
    assertEquals(Map.of("5,2024-01-07", "b", "6,2024-01-07", "taken"), dsql.rows.get(DAYS));
  }

  // --- A run of random changes, restarts and failures ------------------------------------------------

  private int serial;

  private String value() {
    return "v" + serial++;
  }

  /**
   * A source key of {@code day} that no other of {@code rows} has. For a timestamptz(0) column it
   * loses the fraction of a second, or nothing.
   */
  private String on(int day, TreeMap<Integer, Row> rows, boolean wholeSeconds, Random random) {
    serial++;
    if (!wholeSeconds) {
      return at(day, serial);
    }
    boolean taken = rows.values().stream().anyMatch(row -> row.id().equals(at(day, 0)));
    return taken || random.nextBoolean()
        ? at(day, 0).replace("Z", String.format(".%06dZ", serial))
        : at(day, 0);
  }

  /**
   * One statement on a table whose key rounds, whose {@code rows} are by day. After it, as before
   * it, each day has at most one.
   */
  private void changeDays(TopicPartition tp, TreeMap<Integer, Row> rows, Random random) {
    boolean wholeSeconds = typesOfId.containsKey(tp.topic().substring("dsqlcdc.shop.".length()));
    int kind = random.nextInt(8);
    if (kind < 4 && !rows.isEmpty()) {
      // Move every row to the next day or the day before, in any order.
      int by = rows.firstKey() == 1 ? 1 : rows.lastKey() == 31 || random.nextBoolean() ? -1 : 1;
      List<Integer> days = new ArrayList<>(rows.keySet());
      if (random.nextInt(4) == 0) {
        Collections.shuffle(days, random);
      } else if (random.nextBoolean()) {
        Collections.reverse(days);
      }
      Map<Integer, Row> moved = new HashMap<>();
      for (int day : days) {
        Row old = rows.get(day);
        Row now = new Row(on(day + by, rows, wholeSeconds, random), old.v());
        produceMove(tp, old, now);
        moved.put(day + by, now);
      }
      rows.clear();
      rows.putAll(moved);
      return;
    }
    int day = 2 + random.nextInt(29);
    Row old = rows.get(day);
    if (kind < 6) { // a new row comes, and the one that had its day goes
      Row now = new Row(on(day, rows, wholeSeconds, random), value());
      produce(tp, null, now);
      if (old != null) {
        produce(tp, old, null);
      }
      rows.put(day, now);
    } else if (old != null && kind == 6) {
      Row now = new Row(old.id(), value());
      produce(tp, old, now);
      rows.put(day, now);
    } else if (old != null) {
      produce(tp, old, null);
      rows.remove(day);
    }
  }

  /** One statement on a table of two partitions, where a unique value can pass to another row. */
  private void changePlain(TreeMap<Long, Row> rows, Random random) {
    long id = random.nextInt(8);
    Row old = rows.get(id);
    if (old != null && random.nextInt(4) == 0) {
      produce(partition(PLAIN, (int) (id % 2)), old, null);
      rows.remove(id);
      return;
    }
    Row now = new Row(id, value());
    produce(partition(PLAIN, (int) (id % 2)), old, now);
    rows.put(id, now);
    long next = (id + 1) % 8;
    if (old != null && rows.get(next) != null && random.nextBoolean()) {
      Row taking = new Row(next, old.v());
      produce(partition(PLAIN, (int) (next % 2)), rows.get(next), taking);
      rows.put(next, taking);
    }
  }

  /** What differs between the two sides after a run, or {@code null}. */
  private String run(long seed) throws Exception {
    Random random = new Random(seed);
    TreeMap<Integer, Row> days = new TreeMap<>();
    TreeMap<Integer, Row> moreDays = new TreeMap<>();
    TreeMap<Long, Row> plain = new TreeMap<>();
    partitionFrom(D, 0L);
    partitionFrom(M, random.nextInt(2) * 1_000L);
    partitionFrom(partition(PLAIN, 0), 0L);
    partitionFrom(partition(PLAIN, 1), 500L);
    dsql.unique.add(PLAIN);
    if (random.nextBoolean()) {
      dsql.unique.add(MORE_DAYS);
    }
    boolean wholeSeconds = random.nextBoolean();
    if (wholeSeconds) {
      typesOfId.put(
          MORE_DAYS, ValueFit.TargetType.fromCatalog("timestamp with time zone", null, 0));
    }
    String time = wholeSeconds ? " 12:00:00+00" : "";
    int loaded = random.nextInt(12);
    for (int day = 10; day < 10 + loaded; day++) { // by Full Load
      days.put(day, new Row(on(day, days, false, random), value()));
      dsql.seed(DAYS, date(day), days.get(day).v());
      moreDays.put(day, new Row(on(day, moreDays, wholeSeconds, random), value()));
      dsql.seed(MORE_DAYS, date(day) + time, moreDays.get(day).v());
    }
    int batchSize = 1 + random.nextInt(random.nextBoolean() ? 5 : 100);
    start(batchSize).lastWritersKept = 60;
    for (int step = 0; step < 200; step++) {
      int action = random.nextInt(24);
      if (action < 6 && step < 80) {
        if (random.nextBoolean()) {
          changeDays(D, days, random);
        } else {
          changeDays(M, moreDays, random);
        }
      } else if (action < 8 && step < 80) {
        changePlain(plain, random);
      } else if (action == 8) {
        connect.crash();
        start(batchSize).lastWritersKept = 60;
      } else if (action == 9) {
        List<TopicPartition> some = new ArrayList<>(connect.log.keySet());
        Collections.shuffle(some, random);
        some.subList(random.nextBoolean() ? 4 : 1 + random.nextInt(4), 4).clear();
        boolean lost = random.nextInt(4) == 0;
        connect.inConsumerPoll = () -> connect.rebalance(some, lost);
      } else if (action == 10) {
        connect.brokerRefusesNextCommit = true;
      } else if (action == 11) {
        dsql.killIn = random.nextInt(20);
      } else if (action == 12) {
        dsql.failIn = random.nextInt(20);
        dsql.failure = random.nextBoolean() ? "08006" : "40001";
      } else {
        connect.maxPerPartition = 1 + random.nextInt(random.nextBoolean() ? 4 : 50);
        try {
          connect.poll();
          if (random.nextInt(3) > 0) {
            connect.commit(false);
          }
        } catch (Killed e) {
          connect.crash();
          start(batchSize).lastWritersKept = 60;
        }
      }
    }
    dsql.killIn = -1;
    dsql.failIn = -1;
    connect.drain(2_000);
    Map<String, Map<String, String>> expected = new TreeMap<>();
    days.forEach((day, row) -> put(expected, DAYS, date(day), row.v()));
    moreDays.forEach((day, row) -> put(expected, MORE_DAYS, date(day) + time, row.v()));
    plain.forEach((id, row) -> put(expected, PLAIN, id.toString(), row.v()));
    dsql.rows.values().removeIf(Map::isEmpty);
    // A unique index can dead-letter an older image that a restart repeats (holdOrReport).
    boolean reported = dlq.records.stream().anyMatch(record -> record.topic().equals(D.topic()));
    if (!reported && expected.equals(dsql.rows)) {
      return null;
    }
    return "seed " + seed + ": expected " + expected + " but was " + dsql.rows + ", dead letters "
        + dlq.names();
  }

  @Test
  void noRowIsLostWhateverStopsATask() throws Exception {
    List<String> wrong = new ArrayList<>();
    int runs = Integer.getInteger("readback.runs", 300);
    for (int seed = 0; seed < runs; seed++) {
      String difference = new DsqlSinkReadBackTest().run(seed);
      if (difference != null) {
        wrong.add(difference);
      }
    }
    assertTrue(
        wrong.isEmpty(), () -> wrong.size() + " of " + runs + " runs, the first: " + wrong.get(0));
  }
}
