// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * A row Aurora DSQL refuses with 22003 / 22001 is dead-lettered with the column named (plugin
 * v59).
 *
 * Aurora DSQL's "numeric field overflow", "integer out of range" and "value too long for type
 * character varying(n)" never name the column, so a CDC dead letter read like "sqlstate=22003
 * numeric field overflow | pk: id=2 | ..." and the operator could not tell which column to
 * widen. Once the row is refused, the sink reads the table's column types (one catalog read per
 * table, after the row's rollback, in ONE attempt that fails open) and names every column that
 * cannot hold its value, in core/value_range.py's note format, right after the server's message.
 * Nothing changes on the write path.
 *
 * The JDBC double refuses a row the way Aurora DSQL does (its own words, DETAIL included, which
 * the sink strips), answers the catalog read from a per-table column list, and records every
 * Connection call in order. The logged reason is read from the loud no-DLQ failure, which
 * carries the same text as the WARN line.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

class DsqlSinkUnfitColumnNoteTest {

  // --- Records ----------------------------------------------------------------------------------

  private static final Schema KEY =
      SchemaBuilder.struct().name("Key").field("id", Schema.INT64_SCHEMA).build();
  private static final Schema ROW =
      SchemaBuilder.struct()
          .name("Row")
          .field("id", Schema.INT64_SCHEMA)
          .field("amount", Decimal.builder(2).optional().build())
          .field("qty", Schema.OPTIONAL_INT64_SCHEMA)
          .field("code", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();
  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .name("Source")
          .field("connector", Schema.STRING_SCHEMA)
          .field("db", Schema.STRING_SCHEMA)
          .field("table", Schema.STRING_SCHEMA)
          .optional()
          .build();
  private static final Schema ENVELOPE =
      SchemaBuilder.struct()
          .name("Envelope")
          .field("op", Schema.STRING_SCHEMA)
          .field("before", ROW)
          .field("after", ROW)
          .field("source", SOURCE)
          .build();

  /** A change to {@code app.<table>} row {@code id} (op c, u or d). */
  private static SinkRecord change(
      String op, String table, long id, String amount, Long qty, String code) {
    Struct row =
        new Struct(ROW)
            .put("id", id)
            .put("amount", amount == null ? null : new BigDecimal(amount).setScale(2))
            .put("qty", qty)
            .put("code", code);
    Struct envelope =
        new Struct(ENVELOPE)
            .put("op", op)
            .put("source", new Struct(SOURCE).put("connector", "mysql").put("db", "app")
                .put("table", table));
    envelope.put("d".equals(op) ? "before" : "after", row);
    return new SinkRecord(
        "dsqlcdc.app." + table, 0, KEY, new Struct(KEY).put("id", id), ENVELOPE, envelope, id);
  }

  private static SinkRecord insert(long id, String amount, Long qty, String code) {
    return change("c", "prices", id, amount, qty, code);
  }

  // information_schema.columns rows of app.prices: column_name, data_type,
  // character_maximum_length, numeric_precision, numeric_scale. amount is a bare numeric.
  private static final List<Object[]> PRICES =
      List.of(
          new Object[] {"id", "bigint", null, 64, 0},
          new Object[] {"amount", "numeric", null, null, null},
          new Object[] {"qty", "integer", null, 32, 0},
          new Object[] {"code", "character varying", 5, null, null});

  /** Aurora DSQL's refusal: its PRIMARY message, and the DETAIL the sink must strip. */
  private static SQLException refusal(String state, String message) {
    return new PSQLException(
        new ServerErrorMessage(
            "SERROR\0C" + state + "\0M" + message
                + "\0DA field with precision 18, scale 6 must round to an absolute value "
                + "less than 10^12.\0"));
  }

  /** What Aurora DSQL refuses in app.prices (bound in column order id, amount, qty, code). */
  private static SQLException auroraDsql(List<Object> row) {
    if (row.size() < 4) {
      return null; // a delete binds its key only
    }
    if (row.get(1) instanceof BigDecimal amount
        && amount.abs().compareTo(new BigDecimal("1e12")) >= 0) {
      return refusal("22003", "numeric field overflow");
    }
    if (row.get(2) instanceof Long qty && (qty > Integer.MAX_VALUE || qty < Integer.MIN_VALUE)) {
      return refusal("22003", "integer out of range");
    }
    if (row.get(3) instanceof String code) {
      String kept = code.replaceAll(" +$", ""); // spaces beyond the length are cut silently
      if (kept.codePointCount(0, kept.length()) > 5) {
        return refusal("22001", "value too long for type character varying(5)");
      }
    }
    return null;
  }

  // --- The JDBC double --------------------------------------------------------------------------

  private static final class FakeDsql {
    final Map<String, List<Object[]>> catalog = new HashMap<>(); // schema.table -> rows
    final List<String> calls = new ArrayList<>(); // ranges / write / commit / rollback
    final List<List<Object>> committed = new ArrayList<>();
    private final List<List<Object>> pending = new ArrayList<>();
    Function<List<Object>, SQLException> refuse = DsqlSinkUnfitColumnNoteTest::auroraDsql;
    SQLException catalogFailure;

    FakeDsql() {
      catalog.put("app.prices", PRICES);
      catalog.put("app.other", PRICES);
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
      return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private static Object objectMethod(Object self, String name, Object[] args) {
      return switch (name) {
        case "toString" -> "FakeDsql";
        case "hashCode" -> System.identityHashCode(self);
        case "equals" -> self == args[0];
        default -> throw new UnsupportedOperationException(name);
      };
    }

    private void execute(List<List<Object>> rows) throws SQLException {
      for (List<Object> row : rows) {
        SQLException refused = refuse.apply(row);
        if (refused != null) {
          throw refused;
        }
      }
      pending.addAll(rows);
    }

    private ResultSet rows(List<Object[]> rows) {
      Iterator<Object[]> it = rows.iterator();
      Object[][] current = new Object[1][];
      boolean[] lastNull = new boolean[1];
      return proxy(
          ResultSet.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "next" -> {
                  current[0] = it.hasNext() ? it.next() : null;
                  yield current[0] != null;
                }
                case "getString" -> (String) current[0][(int) a[0] - 1];
                case "getInt" -> {
                  Object v = current[0][(int) a[0] - 1];
                  lastNull[0] = v == null;
                  yield v == null ? 0 : (Integer) v;
                }
                case "wasNull" -> lastNull[0];
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }

    private PreparedStatement catalogStatement() {
      Map<Integer, String> params = new HashMap<>();
      return proxy(
          PreparedStatement.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "setString" -> {
                  params.put((Integer) a[0], (String) a[1]);
                  yield null;
                }
                case "executeQuery" -> {
                  if (catalogFailure != null) {
                    throw catalogFailure;
                  }
                  String table = params.get(1) + "." + params.get(2);
                  yield rows(catalog.getOrDefault(table, List.of()));
                }
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }

    private PreparedStatement writeStatement() {
      List<Object> current = new ArrayList<>();
      List<List<Object>> batch = new ArrayList<>();
      return proxy(
          PreparedStatement.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "getParameterMetaData", "close" -> null;
                case "setObject" -> {
                  current.add(a[1]);
                  yield null;
                }
                case "addBatch" -> {
                  batch.add(new ArrayList<>(current));
                  current.clear();
                  yield null;
                }
                case "executeUpdate" -> {
                  execute(batch.isEmpty() ? List.of(current) : batch);
                  yield 1;
                }
                case "executeBatch" -> {
                  execute(batch);
                  yield new int[batch.size()];
                }
                default -> objectMethod(self, m.getName(), a);
              });
    }

    Connection connection() {
      return proxy(
          Connection.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "isClosed" -> false;
                case "isValid" -> true;
                case "prepareStatement" -> {
                  if (ValueRange.CATALOG_SQL.equals(a[0])) {
                    calls.add("ranges");
                    yield catalogStatement();
                  }
                  calls.add("write");
                  yield writeStatement();
                }
                case "commit" -> {
                  calls.add("commit");
                  committed.addAll(pending);
                  pending.clear();
                  yield null;
                }
                case "rollback" -> {
                  calls.add("rollback");
                  pending.clear();
                  yield null;
                }
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }

    List<Object> committedIds() {
      List<Object> ids = new ArrayList<>();
      for (List<Object> row : committed) {
        ids.add(row.get(0));
      }
      return ids;
    }

    long rangeReads() {
      return calls.stream().filter("ranges"::equals).count();
    }
  }

  /** A task over the double: no value-fit read (not under test), the real column-range read. */
  private static final class Task extends DsqlSinkTask {
    final Map<String, Integer> reads = new HashMap<>();
    long now = 1_000L;

    @Override
    Map<String, ValueFit.TargetType> loadTargetTypes(String schema, String table) {
      return Map.of();
    }

    @Override
    Map<String, ValueRange.ColumnRange> loadColumnRanges(String schema, String table)
        throws SQLException {
      reads.merge(schema + "." + table, 1, Integer::sum);
      return super.loadColumnRanges(schema, table);
    }

    @Override
    long nanoTime() {
      return now;
    }

    @Override
    void emitMetrics() {
      // never CloudWatch in a unit test
    }
  }

  private static final class Reporter implements ErrantRecordReporter {
    final List<Long> offsets = new ArrayList<>();
    final List<Throwable> causes = new ArrayList<>();

    @Override
    public java.util.concurrent.Future<Void> report(SinkRecord record, Throwable error) {
      offsets.add(record.kafkaOffset());
      causes.add(error);
      return CompletableFuture.completedFuture(null);
    }
  }

  private static void setField(DsqlSinkTask task, String name, Object value) throws Exception {
    java.lang.reflect.Field field = DsqlSinkTask.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(task, value);
  }

  /** A started task on {@code dsql}, with {@code reporter} as its DLQ (null: none, loud). */
  private static Task task(FakeDsql dsql, Reporter reporter) throws Exception {
    Task task = new Task();
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
    task.startMetrics(props);
    setField(task, "connection", dsql.connection());
    if (reporter != null) {
      setField(task, "dlqReporter", reporter);
    }
    return task;
  }

  /** The reason the sink logs for {@code record}: the loud no-DLQ failure carries it. */
  private static String loggedReason(FakeDsql dsql, SinkRecord record) throws Exception {
    Task loud = task(dsql, null);
    ConnectException e = assertThrows(ConnectException.class, () -> loud.put(List.of(record)));
    String message = e.getMessage();
    return message.substring(message.indexOf("): ") + 3);
  }

  // --- The column is named --------------------------------------------------------------------

  @Test
  void aRowAuroraDsqlRefusesWith22003IsDeadLetteredWithItsColumnNamed() throws Exception {
    // FAILS WITHOUT THE FIX: the reason was "sqlstate=22003 numeric field overflow | pk: id=2
    // | op: c/r | sql: ...", naming no column.
    FakeDsql dsql = new FakeDsql();
    Reporter dlq = new Reporter();
    Task task = task(dsql, dlq);
    List<SinkRecord> records =
        List.of(
            insert(1, "12.50", 1L, "ab"), insert(2, "1E+20", 2L, "ab"), insert(3, "7", 3L, "ab"));

    task.put(records);

    assertEquals(List.of(1L, 3L), dsql.committedIds());
    assertEquals(List.of(2L), dlq.offsets);
    // The Kafka dead letter keeps Aurora DSQL's own error.
    assertEquals("22003", ((SQLException) dlq.causes.get(0)).getSQLState());
    // One read, after the refused row's rollback and committed at once: never inside a write.
    assertEquals(Map.of("app.prices", 1), task.reads);
    int at = dsql.calls.indexOf("ranges");
    assertEquals(dsql.calls.lastIndexOf("ranges"), at);
    assertEquals("rollback", dsql.calls.get(at - 1), dsql.calls.toString());
    assertEquals("commit", dsql.calls.get(at + 1), dsql.calls.toString());

    String reason = loggedReason(dsql, records.get(1));
    assertTrue(
        reason.startsWith(
            "sqlstate=22003 numeric field overflow [column: \"amount\" numeric(18,6)] | pk: id=2 "
                + "| op: c/r | sql: INSERT INTO \"app\".\"prices\""),
        reason);
    // Names and types only: no value, and no DETAIL.
    assertFalse(reason.contains("1E+20") || reason.contains("100000000000000000000"), reason);
    assertFalse(reason.contains("precision 18"), reason);
  }

  @Test
  void everyColumnThatCannotHoldItsValueIsNamedAndA22001NamesItsStringColumn() throws Exception {
    FakeDsql dsql = new FakeDsql();
    // Aurora DSQL names only the first (measured live): the note names both, in column order.
    assertTrue(
        loggedReason(dsql, insert(4, "1E+20", 3_000_000_000L, "ab"))
            .startsWith(
                "sqlstate=22003 numeric field overflow [columns: \"amount\" numeric(18,6), "
                    + "\"qty\" integer] | pk: id=4 | op: c/r"));
    assertTrue(
        loggedReason(dsql, insert(5, "1", 3_000_000_000L, "ab"))
            .startsWith(
                "sqlstate=22003 integer out of range [column: \"qty\" integer] | pk: id=5 "));
    assertTrue(
        loggedReason(dsql, insert(6, "1", 1L, "abcdefgh"))
            .startsWith(
                "sqlstate=22001 value too long for type character varying(5) [column: \"code\" "
                    + "character varying(5)] | pk: id=6 "));
    // A number and a string in one row: both are named, whichever Aurora DSQL reported.
    assertTrue(
        loggedReason(dsql, insert(8, "1E+20", 1L, "abcdefgh"))
            .startsWith(
                "sqlstate=22003 numeric field overflow [columns: \"amount\" numeric(18,6), "
                    + "\"code\" character varying(5)] | pk: id=8 "));
    // An update gets the same note.
    assertTrue(
        loggedReason(dsql, change("u", "prices", 7, "1E+20", 1L, "ab"))
            .contains("[column: \"amount\" numeric(18,6)] | pk: id=7 | op: u | sql: "));
  }

  @Test
  void valuesAuroraDsqlStoresAreApplied() throws Exception {
    // Trailing spaces beyond the length are cut silently, and five emoji are five characters.
    FakeDsql dsql = new FakeDsql();
    Reporter dlq = new Reporter();
    Task task = task(dsql, dlq);
    task.put(List.of(insert(1, "999999999999.99", 1L, "abcde   "),
        insert(2, "1", 2147483647L, "\uD83D\uDE00".repeat(5))));
    assertEquals(List.of(1L, 2L), dsql.committedIds());
    assertEquals(List.of(), dlq.offsets);
    assertEquals(0, dsql.rangeReads()); // a healthy put reads nothing
  }

  @Test
  void theCatalogIsReadOncePerTable() throws Exception {
    FakeDsql dsql = new FakeDsql();
    Reporter dlq = new Reporter();
    Task task = task(dsql, dlq);
    task.put(
        List.of(
            insert(1, "1E+20", 1L, "ab"),
            insert(2, "1", 3_000_000_000L, "ab"),
            insert(3, "1", 1L, "abcdefgh"),
            change("c", "other", 4, "1E+20", 1L, "ab"),
            insert(5, "1E+15", 1L, "ab")));
    task.put(List.of(insert(6, "1E+16", 1L, "ab")));
    List<Long> deadLettered = new ArrayList<>(dlq.offsets);
    java.util.Collections.sort(deadLettered);
    assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), deadLettered);
    assertEquals(Map.of("app.prices", 1, "app.other", 1), task.reads);
    // Read again once its entry is older than ValueFit.RECHECK_BEFORE_REFUSE_NANOS, not
    // before: every use of it names a refused row.
    task.now += ValueFit.RECHECK_BEFORE_REFUSE_NANOS - 1;
    task.put(List.of(insert(7, "1E+16", 1L, "ab")));
    assertEquals(1, task.reads.get("app.prices"));
    task.now += 1;
    task.put(List.of(insert(8, "1E+16", 1L, "ab")));
    assertEquals(2, task.reads.get("app.prices"));
  }

  @Test
  void aTableRecreatedWiderIsReadAgainBeforeItsNextNote() throws Exception {
    // FAILS WITHOUT THE FIX: the types read for the first dead letter were kept 10 minutes,
    // so after the runbook's remedy (recreate the table wider, rename it into place) the
    // next note still named "amount" numeric(10,2), a type the column no longer has.
    FakeDsql dsql = new FakeDsql();
    List<Object[]> narrow =
        List.of(
            new Object[] {"id", "bigint", null, 64, 0},
            new Object[] {"amount", "numeric", null, 10, 2},
            new Object[] {"qty", "integer", null, 32, 0});
    List<Object[]> wide =
        List.of(
            new Object[] {"id", "bigint", null, 64, 0},
            new Object[] {"amount", "numeric", null, 20, 2},
            new Object[] {"qty", "integer", null, 32, 0});
    dsql.catalog.put("app.prices", narrow);
    Task task = task(dsql, new Reporter());
    List<String> cols = List.of("id", "amount", "qty");
    BigDecimal billion = new BigDecimal("1000000000.00");
    ChangeEvent first =
        ChangeEvent.insert(
            "app.prices", cols, Arrays.asList(1L, billion, 3L), List.of("id"), List.of(1L), 0L);
    assertEquals(" [column: \"amount\" numeric(10,2)]", task.unfitColumnNote(first, "22003"));

    dsql.catalog.put("app.prices", wide);
    task.now += java.util.concurrent.TimeUnit.MINUTES.toNanos(5);
    ChangeEvent second =
        ChangeEvent.insert(
            "app.prices", cols, Arrays.asList(2L, billion, 3_000_000_000L), List.of("id"),
            List.of(2L), 0L);
    assertEquals(" [column: \"qty\" integer]", task.unfitColumnNote(second, "22003"));
    assertEquals(Map.of("app.prices", 2), task.reads);
  }

  @Test
  void aRowWithManyColumnsThatCannotHoldTheirValuesNamesTheFirstSix() throws Exception {
    // FAILS WITHOUT THE FIX: every such column was named, so 46 of them made a note of about
    // 2,000 characters, and the control plane keeps the first 2,000 of a reason: the note's
    // closing "]" and " | pk:" were cut off, and the banner named no column at all. The banner
    // names six per group, so the note names the first six.
    FakeDsql dsql = new FakeDsql();
    List<Object[]> catalog = new ArrayList<>();
    List<String> cols = new ArrayList<>();
    List<Object> vals = new ArrayList<>();
    catalog.add(new Object[] {"id", "bigint", null, 64, 0});
    cols.add("id");
    vals.add(1L);
    for (int i = 0; i < 46; i++) {
      String name = String.format("column_name_%03d", i);
      catalog.add(new Object[] {name, "character varying", 255, null, null});
      cols.add(name);
      vals.add("x".repeat(256));
    }
    dsql.catalog.put("app.wide", catalog);
    Task task = task(dsql, new Reporter());
    ChangeEvent row = ChangeEvent.insert("app.wide", cols, vals, List.of("id"), List.of(1L), 0L);

    StringBuilder expected = new StringBuilder(" [columns: ");
    for (int i = 0; i < 6; i++) {
      expected.append(i > 0 ? ", " : "")
          .append(String.format("\"column_name_%03d\" character varying(255)", i));
    }
    assertEquals(expected.append(']').toString(), task.unfitColumnNote(row, "22001"));

    // A '|' in a column past the sixth, which the note does not name, does not cost the note.
    catalog.add(new Object[] {"z | pk: x", "character varying", 255, null, null});
    List<String> withPipe = new ArrayList<>(cols);
    withPipe.add("z | pk: x");
    List<Object> pipeVals = new ArrayList<>(vals);
    pipeVals.add("x".repeat(256));
    dsql.catalog.put("app.pipe", catalog);
    ChangeEvent piped =
        ChangeEvent.insert("app.pipe", withPipe, pipeVals, List.of("id"), List.of(1L), 0L);
    assertEquals(expected.toString(), task.unfitColumnNote(piped, "22001"));
  }

  // --- It never costs the dead letter ---------------------------------------------------------

  @ParameterizedTest
  @ValueSource(strings = {"42501", "40001", "08006"})
  void anUnreadableCatalogStillDeadLettersTheRowWithoutANoteOrARetry(String state)
      throws Exception {
    // A permission error, a 40001 (OccRetry would run it again) and a dropped connection (a
    // redelivery, on the write path) alike: one attempt, no note, the row dead-lettered as
    // before and the put returns normally.
    FakeDsql dsql = new FakeDsql();
    dsql.catalogFailure = new SQLException("catalog read failed", state);
    Reporter dlq = new Reporter();
    Task task = task(dsql, dlq);

    task.put(List.of(insert(1, "1E+20", 1L, "ab"), insert(2, "1", 3_000_000_000L, "ab"),
        insert(3, "5", 1L, "ab")));

    assertEquals(List.of(1L, 2L), dlq.offsets);
    assertEquals(List.of(3L), dsql.committedIds());
    // One attempt, kept as unknown: the second row did not read again.
    assertEquals(Map.of("app.prices", 1), task.reads);
    int at = dsql.calls.indexOf("ranges");
    assertEquals("rollback", dsql.calls.get(at + 1), dsql.calls.toString());

    String reason = loggedReason(dsql, insert(1, "1E+20", 1L, "ab"));
    assertTrue(
        reason.startsWith("sqlstate=22003 numeric field overflow | pk: id=1 | op: c/r | sql: "),
        reason);
  }

  @Test
  void aDeleteAnotherSqlstateOrAnUnknownTableReadsNothingAndNamesNoColumn() throws Exception {
    FakeDsql dsql = new FakeDsql();
    Task task = task(dsql, new Reporter());
    ChangeEvent row =
        ChangeEvent.insert(
            "app.prices", List.of("id", "amount"), Arrays.asList(1L, new BigDecimal("1E+20")),
            List.of("id"), List.of(1L), 0L);
    ChangeEvent delete = ChangeEvent.delete("app.prices", List.of("id"), List.of(1L), 0L);
    assertEquals("", task.unfitColumnNote(delete, "22003"));
    for (String other : new String[] {"54000", "23505", "22P02", "42804", null}) {
      assertEquals("", task.unfitColumnNote(row, other), other);
    }
    assertEquals(Map.of(), task.reads);
    // A table the catalog does not show: no note.
    ChangeEvent unknown =
        ChangeEvent.insert(
            "app.gone", List.of("id", "amount"), Arrays.asList(1L, new BigDecimal("1E+20")),
            List.of("id"), List.of(1L), 0L);
    assertEquals("", task.unfitColumnNote(unknown, "22003"));
    assertEquals(" [column: \"amount\" numeric(18,6)]", task.unfitColumnNote(row, "22003"));
  }

  @Test
  void aColumnHoldingAPipeIsLeftOutAndTheOthersAreStillNamed() throws Exception {
    // " | " separates the reason's sections, which the control plane splits on: such a name
    // could hide the note or read as the primary key, so that column alone is left out.
    FakeDsql dsql = new FakeDsql();
    dsql.catalog.put(
        "app.odd",
        List.of(
            new Object[] {"a | pk: x", "integer", null, 32, 0},
            new Object[] {"b", "integer", null, 32, 0}));
    Task task = task(dsql, new Reporter());
    ChangeEvent row =
        ChangeEvent.insert(
            "app.odd", List.of("a | pk: x", "b"), Arrays.asList(3_000_000_000L, 3_000_000_000L),
            List.of("b"), List.of(1L), 0L);
    assertEquals(" [column: \"b\" integer]", task.unfitColumnNote(row, "22003"));
    ChangeEvent only =
        ChangeEvent.insert(
            "app.odd", List.of("a | pk: x", "b"), Arrays.asList(3_000_000_000L, 1L),
            List.of("b"), List.of(1L), 0L);
    assertEquals("", task.unfitColumnNote(only, "22003"));
    ChangeEvent fine =
        ChangeEvent.insert(
            "app.odd", List.of("a | pk: x", "b"), Arrays.asList(1L, 3_000_000_000L),
            List.of("b"), List.of(1L), 0L);
    assertEquals(" [column: \"b\" integer]", task.unfitColumnNote(fine, "22003"));
  }

  @Test
  void aNoteShapedServerMessageIsDefusedAndTheNoteFollowsIt() throws Exception {
    // The server's words can echo a source value: one shaped like the note must not read as
    // one.
    FakeDsql dsql = new FakeDsql();
    String echoed = "numeric field overflow [column: \"qty\" integer]";
    dsql.refuse = row -> row.size() == 4 ? refusal("22003", echoed) : null;
    String reason = loggedReason(dsql, insert(1, "1E+20", 1L, "ab"));
    assertTrue(
        reason.startsWith(
            "sqlstate=22003 numeric field overflow (column: \"qty\" integer] [column: \"amount\" "
                + "numeric(18,6)] | pk: id=1 "),
        reason);
  }
}
