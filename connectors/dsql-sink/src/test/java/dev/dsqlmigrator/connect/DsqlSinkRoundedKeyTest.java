// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Key columns whose Aurora DSQL type keeps less than the source sends, through put().
 *
 * A DATETIME(6) key made date or timestamp(0), or a DOUBLE key made numeric(10,2) or real: an
 * insert stores the rounded value, with no error, but a compare does not round. Bound as the source
 * sends it, a delete matches no row and the row stays.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Bind;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Executed;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.FakeDsql;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.RecordingReporter;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DsqlSinkRoundedKeyTest {

  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .field("connector", Schema.STRING_SCHEMA)
          .field("db", Schema.OPTIONAL_STRING_SCHEMA)
          .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
          .field("table", Schema.STRING_SCHEMA)
          .build();

  private static final Schema NUMBER =
      SchemaBuilder.struct()
          .name(DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL)
          .field("scale", Schema.INT32_SCHEMA)
          .field("value", Schema.BYTES_SCHEMA)
          .build();

  private static final String DATETIME6 = DebeziumTypeConverter.MICRO_TIMESTAMP;
  private static final String ZONED = DebeziumTypeConverter.ZONED_TIMESTAMP;

  private final FakeDsql dsql = new FakeDsql();
  private final RecordingReporter dlq = new RecordingReporter();
  private long offset;

  private DsqlSinkNetworkTypeBindTest.Task task(String targetKeys) throws Exception {
    DsqlSinkNetworkTypeBindTest.Task task = new DsqlSinkNetworkTypeBindTest.Task();
    task.initialize(task.ctx);
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
    if (targetKeys != null) {
      props.put(DsqlSinkConnectorConfig.TARGET_KEY_COLUMNS, targetKeys);
    }
    task.startMetrics(props);
    setField(task, "connection", dsql.connection());
    setField(task, "dlqReporter", dlq);
    return task;
  }

  private static void setField(DsqlSinkTask task, String name, Object value) throws Exception {
    java.lang.reflect.Field field = DsqlSinkTask.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(task, value);
  }

  /** A column's name, schema and value in an event. */
  private record Col(String name, Schema schema, Object value) {}

  /** A column as Debezium sends {@code text}, a value of the semantic type {@code type}. */
  private static Col col(String name, String type, String text) {
    return switch (type) {
      case "int" -> new Col(name, Schema.INT32_SCHEMA, Integer.valueOf(text));
      case "bigint" -> new Col(name, Schema.INT64_SCHEMA, Long.valueOf(text));
      case "text" -> new Col(name, Schema.OPTIONAL_STRING_SCHEMA, text);
      case "float" -> new Col(name, Schema.FLOAT32_SCHEMA, Float.valueOf(text));
      case "double" -> new Col(name, Schema.FLOAT64_SCHEMA, Double.valueOf(text));
      case "decimal" -> {
        BigDecimal number = new BigDecimal(text);
        yield new Col(name, Decimal.schema(number.scale()), number);
      }
      case "number" -> {
        BigDecimal number = new BigDecimal(text);
        yield new Col(
            name,
            NUMBER,
            new Struct(NUMBER)
                .put("scale", number.scale())
                .put("value", number.unscaledValue().toByteArray()));
      }
      case "zoned" -> new Col(name, SchemaBuilder.string().name(ZONED).build(), text);
      case "time" -> new Col(
          name,
          SchemaBuilder.int64().name(DebeziumTypeConverter.MICRO_TIME).build(),
          Long.valueOf(text));
      default -> new Col(name, SchemaBuilder.int64().name(DATETIME6).build(), Long.valueOf(text));
    };
  }

  private static Struct struct(String name, List<Col> cols) {
    SchemaBuilder schema = SchemaBuilder.struct().name(name);
    cols.forEach(c -> schema.field(c.name(), c.schema()));
    Struct struct = new Struct(schema.optional().build());
    cols.forEach(c -> struct.put(c.name(), c.value()));
    return struct;
  }

  /** A change of shop.items; {@code before} may be null, and {@code after} is, for a delete. */
  private SinkRecord change(
      String connector, String op, List<Col> key, List<Col> before, List<Col> after) {
    Struct image = struct("Row", after == null ? before : after);
    Schema envelope =
        SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA)
            .field("before", image.schema())
            .field("after", image.schema())
            .field("source", SOURCE)
            .build();
    Struct source = new Struct(SOURCE).put("connector", connector).put("table", "items");
    source.put("mysql".equals(connector) ? "db" : "schema", "shop");
    Struct change = new Struct(envelope).put("op", op).put("source", source);
    if (before != null) {
      Struct old = new Struct(image.schema());
      before.forEach(c -> old.put(c.name(), c.value()));
      change.put("before", old);
    }
    if (after != null) {
      change.put("after", image);
    }
    Struct keyStruct = struct("Key", key);
    return new SinkRecord(
        "dsqlcdc.shop.items", 0, keyStruct.schema(), keyStruct, envelope, change, offset++);
  }

  private SinkRecord insert(String connector, Col key, String value) {
    return change(connector, "c", List.of(key), null, List.of(key, col("v", "text", value)));
  }

  private SinkRecord delete(String connector, Col key) {
    return change(connector, "d", List.of(key), List.of(key, col("v", "text", "x")), null);
  }

  private void items(String... columnsAndTypes) {
    Map<String, String> cols = new LinkedHashMap<>();
    for (int i = 0; i < columnsAndTypes.length; i += 2) {
      cols.put(columnsAndTypes[i], columnsAndTypes[i + 1]);
    }
    dsql.columns.put("shop.items", cols);
  }

  /** The statements written since the last call, each as {@code INSERT v1, v2}. */
  private List<String> written() {
    assertTrue(dlq.causes.isEmpty(), dlq.causes::toString);
    List<String> out = new ArrayList<>();
    for (Executed e : dsql.committed) {
      List<String> binds = new ArrayList<>();
      for (Bind bind : e.binds()) {
        String text = DebeziumTypeConverter.keyText(bind.value());
        binds.add(text == null ? String.valueOf(bind.value()) : text);
      }
      out.add(e.sql().substring(0, 6) + " " + String.join(", ", binds));
    }
    dsql.committed.clear();
    return out;
  }

  // --- A delete finds the row that the insert wrote --------------------------------------------------

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        // MySQL DATETIME(6) / PostgreSQL timestamp: 2024-01-07 13:45:07.654321
        "datetime|1704635107654321|date|2024-01-07",
        "datetime|1704635107654321|timestamp without time zone(0)|2024-01-07 13:45:08",
        "datetime|1704635107654321|timestamp without time zone(3)|2024-01-07 13:45:07.654",
        "datetime|1704635107654321|timestamp with time zone(1)|2024-01-07 13:45:07.7",
        // Half a second before 2000 goes down, and after it up, as in PostgreSQL.
        "datetime|946684799500000|timestamp without time zone(0)|1999-12-31 23:59:59",
        "datetime|946684800500000|timestamp without time zone(0)|2000-01-01 00:00:01",
        "zoned|2024-01-07T23:45:07.654321Z|date|2024-01-07",
        "zoned|2024-01-08T01:45:07.654321+09:00|date|2024-01-07",
        "zoned|2024-01-07T13:45:07.654321Z|timestamp with time zone(0)|2024-01-07 13:45:08+00",
        "zoned|2024-01-07T13:45:07.654321Z|timestamp without time zone(0)|2024-01-07 13:45:08+00",
        "time|27907654321|time without time zone(0)|07:45:08",
        "time|86399600000|time without time zone(0)|24:00:00",
        "time|86400000000|time without time zone(0)|24:00:00",
        "double|1.005|numeric(10,2)|1.01",
        "double|-1.005|numeric(10,2)|-1.01",
        "float|123456.7|numeric(10,0)|123457",
        "double|0.1|real|0.1",
        "decimal|0.10|real|0.1",
        "bigint|16777217|real|1.6777216e+07",
        "number|0.10|real|0.1",
      })
  void aKeyIsTheValueItsColumnStores(String type, String sent, String target, String stored)
      throws Exception {
    items("id", target, "v", "text");
    for (String connector : List.of("mysql", "postgresql")) {
      if (connector.equals("mysql") && type.equals("number")) {
        continue; // PostgreSQL's alone
      }
      Col key = col("id", type, sent);
      task(null).put(List.of(insert(connector, key, "x"), delete(connector, key)));
      assertEquals(List.of("INSERT " + stored + ", x", "DELETE " + stored), written(), connector);
      // As a part of a key.
      items("w", "integer", "id", target, "v", "text");
      Col w = col("w", "int", "7");
      List<Col> row = List.of(w, key, col("v", "text", "x"));
      task(null)
          .put(
              List.of(
                  change(connector, "c", List.of(w, key), null, row),
                  change(connector, "d", List.of(w, key), row, null)));
      assertEquals(List.of("INSERT 7, " + stored + ", x", "DELETE 7, " + stored), written());
      items("id", target, "v", "text");
    }
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "datetime|1704635107654321|timestamp without time zone|2024-01-07 13:45:07.654321",
        "datetime|1704635107654321|timestamp without time zone(6)|2024-01-07 13:45:07.654321",
        "datetime|1704635107654321|text|2024-01-07 13:45:07.654321",
        "time|27907654321|time without time zone|07:45:07.654321",
        "double|1.005|double precision|1.005",
        "double|1.0E300|real|1e+300",
        "double|1.0E-300|real|1e-300",
        "decimal|1.005|numeric(10,2)|1.005",
        "number|1.2345675|numeric|1.2345675", // rounded too, but as any other column's value
        "zoned|infinity|timestamp with time zone(0)|infinity",
        "zoned|infinity|date|infinity",
        "decimal|1.5|integer|1.5",
        "double|1.5|bigint|1.5",
      })
  void aKeyThatItsColumnKeepsOrRefusesIsAsItWasSent(
      String type, String sent, String target, String bound) throws Exception {
    items("id", target, "v", "text");
    task(null).put(List.of(delete("postgresql", col("id", type, sent))));
    assertEquals(List.of("DELETE " + bound), written());
  }

  @Test
  void aNumericTooLargeForARealIsAsItWasSent() {
    // Aurora DSQL refuses the number, but would store Infinity.
    ValueFit.TargetType real = ValueFit.TargetType.fromCatalog("real", null, null);
    for (String number : List.of("1E+39", "-1E+39", "1E+400", "-1E+400")) {
      BigDecimal value = new BigDecimal(number);
      assertEquals(value, ValueFit.stored(value, real));
    }
    assertEquals(
        Float.POSITIVE_INFINITY, ValueFit.stored(Double.POSITIVE_INFINITY, real));
  }

  @Test
  void aColumnOutsideTheKeyIsAsItWasSent() throws Exception {
    items("id", "bigint", "v", "timestamp without time zone(0)");
    List<Col> key = List.of(col("id", "bigint", "1"));
    List<Col> row = List.of(key.get(0), col("v", "datetime", "1704635107654321"));
    task(null).put(List.of(change("mysql", "c", key, null, row)));
    assertEquals(List.of("INSERT 1, 2024-01-07 13:45:07.654321"), written());
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "datetime|1704635107654321|1704635107999999|date",
        "double|1.5|1.501|numeric(10,2)",
        "double|0.1|0.10000000000000002|real",
      })
  void twoSourceKeysOfOneStoredKeyAreOneRowOfABatch(
      String type, String first, String second, String target) throws Exception {
    // One INSERT with the same key twice is refused.
    items("id", target, "v", "text");
    task(null)
        .put(
            List.of(
                insert("postgresql", col("id", type, first), "old"),
                insert("postgresql", col("id", type, second), "new")));
    List<String> written = written();
    assertEquals(1, written.size(), written::toString);
    assertTrue(written.get(0).endsWith(", new"), written::toString);
  }

  // --- Source rows that have one stored key for a while -------------------------------------------------

  private static final long DAY = 86_400_000_000L;
  private static final long SUNDAY = 1704635107654321L; // 2024-01-07

  private static Col day(String name, long micros) {
    return col(name, "datetime", String.valueOf(micros));
  }

  /** An UPDATE that moves a row to the next day, as Debezium sends it: a delete and an insert. */
  private List<SinkRecord> toTheNextDay(List<Col> lead, long at, String v) {
    Col old = day("id", at);
    Col now = day("id", at + DAY);
    List<Col> before = new ArrayList<>(lead);
    before.addAll(List.of(old, col("v", "text", v)));
    List<Col> after = new ArrayList<>(lead);
    after.addAll(List.of(now, col("v", "text", v)));
    return List.of(
        change("postgresql", "d", List.of(old), before, null),
        change("postgresql", "c", List.of(now), null, after));
  }

  /** Three days' rows, a second apart from day to day, each moved to the next day in one UPDATE. */
  private List<SinkRecord> threeDaysMoved(List<Col> lead) {
    List<SinkRecord> records = new ArrayList<>(toTheNextDay(lead, SUNDAY, "a"));
    records.addAll(toTheNextDay(lead, SUNDAY + DAY + 1_000_000, "b"));
    records.addAll(toTheNextDay(lead, SUNDAY + 2 * DAY + 2_000_000, "c"));
    return records;
  }

  /** Has the target refuse each insert whose last value is {@code v}. */
  private void refuse(String v, SQLException reason) {
    dsql.reject = e -> v.equals(e.binds().get(e.binds().size() - 1).value()) ? reason : null;
  }

  @Test
  void aRowThatAnotherSourceRowHasWrittenStays() throws Exception {
    // The second delete is of the row that the first insert has just replaced.
    items("id", "date", "v", "text");
    List<String> moved =
        List.of(
            "DELETE 2024-01-07", "INSERT 2024-01-08, a", "INSERT 2024-01-09, b",
            "INSERT 2024-01-10, c");
    task(null).put(threeDaysMoved(List.of()));
    assertEquals(moved, written());
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    for (SinkRecord record : threeDaysMoved(List.of())) {
      task.put(List.of(record));
    }
    assertEquals(moved, written());
    // The day's new row comes first, then the old one goes, and later the new one.
    task = task(null);
    task.put(List.of(insert("mysql", day("id", SUNDAY + 5), "new")));
    task.put(List.of(delete("mysql", day("id", SUNDAY))));
    assertEquals(List.of("INSERT 2024-01-07, new"), written());
    task.put(List.of(delete("mysql", day("id", SUNDAY + 5))));
    assertEquals(List.of("DELETE 2024-01-07"), written());
  }

  @Test
  void aRowThatAnotherSourceRowHasWrittenStaysWhenRowsAreWrittenOneByOne() throws Exception {
    // A refused row makes the task write the batch row by row.
    items("id", "date", "v", "text");
    refuse("refused", new SQLException("violates a check constraint", "23514"));
    List<SinkRecord> records = new ArrayList<>(threeDaysMoved(List.of()));
    records.add(insert("postgresql", day("id", SUNDAY + 9 * DAY), "refused"));
    task(null).put(records);
    assertEquals(1, dlq.causes.size());
    dlq.causes.clear();
    assertEquals(
        List.of(
            "DELETE 2024-01-07", "INSERT 2024-01-08, a", "INSERT 2024-01-09, b",
            "INSERT 2024-01-10, c"),
        written());
  }

  @Test
  void aRowThatAnotherSourceRowCouldNotWriteIsDeleted() throws Exception {
    items("id", "date", "v", "text");
    refuse("refused", new SQLException("violates a check constraint", "23514"));
    task(null)
        .put(
            List.of(
                insert("mysql", day("id", SUNDAY + 5), "refused"),
                delete("mysql", day("id", SUNDAY)),
                insert("mysql", day("id", SUNDAY + DAY + 5), "new"),
                delete("mysql", day("id", SUNDAY + DAY))));
    assertEquals(1, dlq.causes.size());
    dlq.causes.clear();
    assertEquals(List.of("DELETE 2024-01-07", "INSERT 2024-01-08, new"), written());
  }

  @Test
  void aConflictingChangeIsReplacedByItsOwnRowsLaterChangeAlone() throws Exception {
    // A change that a unique index refuses waits, unless a later one replaces it.
    items("id", "date", "v", "text");
    refuse("a", HoldHarness.uniqueViolation("uk_v"));
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    List<SinkRecord> moved = threeDaysMoved(List.of());
    task.put(moved); // the row that had the day before is deleted next
    assertEquals(List.of("DELETE 2024-01-07"), written());
    assertEquals(Map.of(new TopicPartition("dsqlcdc.shop.items", 0), 1L), task.heldOffsets());
    task = task(null);
    List<SinkRecord> twice = new ArrayList<>(moved.subList(0, 2));
    twice.addAll(toTheNextDay(List.of(), SUNDAY + DAY, "later"));
    task.put(twice);
    assertEquals(
        List.of("DELETE 2024-01-07", "DELETE 2024-01-08", "INSERT 2024-01-09, later"), written());
    assertTrue(task.heldOffsets().isEmpty());
    // So it is when the later change comes while it waits.
    task = task(null);
    task.put(twice.subList(0, 2));
    assertEquals(Map.of(new TopicPartition("dsqlcdc.shop.items", 0), 1L), task.heldOffsets());
    task.put(twice.subList(1, 4));
    assertTrue(task.heldOffsets().isEmpty());
    task.put(twice.subList(2, 4));
    assertEquals(
        List.of("DELETE 2024-01-07", "DELETE 2024-01-08", "INSERT 2024-01-09, later"), written());
  }

  @ParameterizedTest
  @CsvSource({"false,'DELETE 5, 2024-01-07'", "true,DELETE 2024-01-07"})
  void aRowOfARekeyedTableThatAnotherSourceRowHasWrittenStays(boolean index, String first)
      throws Exception {
    items("lead", "bigint", "id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task("shop\\.items:lead,id");
    task.sourceKeyIndexValid = index; // valid: a delete is by the source key alone
    task.put(threeDaysMoved(List.of(col("lead", "bigint", "5"))));
    assertEquals(
        List.of(
            first, "INSERT 5, 2024-01-08, a", "INSERT 5, 2024-01-09, b",
            "INSERT 5, 2024-01-10, c"),
        written());
    // By the source key alone, a late delete would match the row with another lead.
    Col six = col("lead", "bigint", "6");
    Col at = day("id", SUNDAY + 5);
    task.put(
        List.of(
            change("postgresql", "c", List.of(at), null, List.of(six, at, col("v", "text", "d")))));
    Col old = day("id", SUNDAY);
    task.put(
        List.of(
            change(
                "postgresql", "d", List.of(old),
                List.of(col("lead", "bigint", "5"), old, col("v", "text", "a")), null)));
    assertEquals(
        index
            ? List.of("INSERT 6, 2024-01-07, d")
            : List.of("INSERT 6, 2024-01-07, d", "DELETE 5, 2024-01-07"),
        written());
  }

  /** An UPDATE of the leading column of shop.items (lead, id date, v). */
  private SinkRecord newLead(Col id, String oldLead, String lead, String v) {
    return change(
        "postgresql", "u", List.of(id),
        List.of(col("lead", "bigint", oldLead), id, col("v", "text", v)),
        List.of(col("lead", "bigint", lead), id, col("v", "text", v)));
  }

  private SinkRecord insertWithLead(Col id, String lead, String v) {
    return change(
        "postgresql", "c", List.of(id), null,
        List.of(col("lead", "bigint", lead), id, col("v", "text", v)));
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false"})
  void aRowThatMovesAwayLeavesTheRowThatHasReplacedIt(boolean each, boolean refused)
      throws Exception {
    items("lead", "bigint", "id", "date", "v", "text");
    refuse("refused", new SQLException("violates a check constraint", "23514"));
    DsqlSinkNetworkTypeBindTest.Task task = task("shop\\.items:lead,id");
    Col old = day("id", SUNDAY);
    List<SinkRecord> records = new ArrayList<>();
    records.add(insertWithLead(old, "5", "a"));
    records.add(insertWithLead(day("id", SUNDAY + 5), "5", "b"));
    records.add(newLead(old, "5", "6", "a"));
    records.add(newLead(old, "6", "7", "a")); // no other row there: its own old row goes
    if (refused) { // the batch is then written row by row
      records.add(insertWithLead(day("id", SUNDAY + DAY), "5", "refused"));
    }
    if (each) {
      records.forEach(record -> task.put(List.of(record)));
    } else {
      task.put(records);
    }
    assertEquals(refused ? 1 : 0, dlq.causes.size());
    dlq.causes.clear();
    List<String> written = written();
    assertEquals(
        List.of(
            "INSERT 5, 2024-01-07, b", "INSERT 6, 2024-01-07, a", "DELETE 6, 2024-01-07",
            "INSERT 7, 2024-01-07, a"),
        written.subList(written.size() - 4, written.size()));
    assertTrue(written.stream().noneMatch("DELETE 5, 2024-01-07"::equals), written::toString);
  }

  @Test
  void aMoveByTheSourceKeyReplacesTheOneRowItsUniqueIndexAllows() throws Exception {
    items("lead", "bigint", "id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task("shop\\.items:lead,id");
    task.sourceKeyIndexValid = true;
    task.put(List.of(insertWithLead(day("id", SUNDAY + 5), "5", "b")));
    task.put(List.of(newLead(day("id", SUNDAY), "5", "6", "a")));
    assertEquals(
        List.of("INSERT 5, 2024-01-07, b", "DELETE 2024-01-07", "INSERT 6, 2024-01-07, a"),
        written());
  }

  @Test
  void aRowThatIsGoneHasNoWriter() throws Exception {
    // A dead-lettered row that someone inserts by hand is deleted with its source row.
    refuse("refused", new SQLException("violates a check constraint", "23514"));
    items("id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(List.of(insert("mysql", day("id", SUNDAY), "x")));
    task.put(List.of(delete("mysql", day("id", SUNDAY))));
    assertEquals(0, task.lastWriters.size());
    task.put(List.of(insert("mysql", day("id", SUNDAY + 5), "refused")));
    task.put(List.of(delete("mysql", day("id", SUNDAY + 5))));
    assertEquals(1, dlq.causes.size());
    dlq.causes.clear();
    assertEquals(
        List.of("INSERT 2024-01-07, x", "DELETE 2024-01-07", "DELETE 2024-01-07"), written());
    // So it is for a row that has moved away.
    items("lead", "bigint", "id", "date", "v", "text");
    task = task("shop\\.items:lead,id");
    task.put(List.of(insertWithLead(day("id", SUNDAY), "5", "x")));
    task.put(List.of(newLead(day("id", SUNDAY), "5", "6", "x")));
    Col by = day("id", SUNDAY + 5);
    task.put(List.of(insertWithLead(by, "5", "refused")));
    dsql.committed.clear();
    task.put(
        List.of(
            change(
                "postgresql", "d", List.of(by),
                List.of(col("lead", "bigint", "5"), by, col("v", "text", "refused")), null)));
    assertEquals(1, dlq.causes.size());
    dlq.causes.clear();
    assertEquals(List.of("DELETE 5, 2024-01-07"), written());
  }

  @Test
  void theEndOfADayIsRememberedAsTheTimesThatRoundToIt() throws Exception {
    items("id", "time without time zone(0)", "v", "text");
    Col late = col("id", "time", "86399900000");
    Col end = col("id", "time", "86400000000");
    for (List<Col> times : List.of(List.of(late, end), List.of(end, late))) {
      task(null)
          .put(
              List.of(
                  insert("postgresql", times.get(0), "new"), delete("postgresql", times.get(1))));
      assertEquals(List.of("INSERT 24:00:00, new"), written());
    }
  }

  @Test
  void aTaskForgetsWhoWroteARowOfAPartitionItLoses() throws Exception {
    // Another task writes the rows then, and this one may get the partition back.
    items("id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(List.of(insert("mysql", day("id", SUNDAY + 5), "new")));
    task.close(List.of(new TopicPartition("dsqlcdc.shop.items", 0)));
    task.put(List.of(delete("mysql", day("id", SUNDAY))));
    assertEquals(List.of("INSERT 2024-01-07, new", "DELETE 2024-01-07"), written());
  }

  @Test
  void onlyRoundedKeysAreRememberedAndNotWithoutALimit() throws Exception {
    DsqlSinkNetworkTypeBindTest.Task task;
    for (Map.Entry<Col, String> exact :
        List.of(
            Map.entry(day("id", SUNDAY), "timestamp without time zone"),
            Map.entry(col("id", "time", "27907654321"), "time without time zone"),
            Map.entry(col("id", "time", "86400000000"), "time without time zone"),
            Map.entry(col("id", "float", "1.1"), "real"),
            Map.entry(col("id", "number", "1.1"), "numeric"),
            Map.entry(col("id", "bigint", "1"), "bigint"))) {
      items("id", exact.getValue(), "v", "text");
      task = task(null);
      task.put(List.of(insert("postgresql", exact.getKey(), "x")));
      assertEquals(0, task.lastWriters.size(), exact.getValue());
    }
    items("id", "timestamp without time zone(3)", "v", "text");
    task = task(null);
    task.lastWritersKept = 1_000;
    List<SinkRecord> inserts = new ArrayList<>();
    for (int i = 0; i < 1_001; i++) {
      inserts.add(insert("mysql", day("id", SUNDAY + i * 1_000L), "x"));
    }
    task.put(inserts.subList(0, 1));
    task.put(inserts.subList(1, 1_001));
    assertEquals(1_000, task.lastWriters.size());
    dsql.committed.clear();
    // The deletes of the source rows that had the first and the last key before.
    task.put(
        List.of(
            delete("mysql", day("id", SUNDAY + 1)), delete("mysql", day("id", SUNDAY + 1_000_001))));
    assertEquals(List.of("DELETE 2024-01-07 13:45:07.654"), written());
  }

  @Test
  void theRowsWrittenLastAreTheOnesRemembered() throws Exception {
    items("id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.lastWritersKept = 2;
    for (int day : new int[] {0, 1, 0, 2}) {
      task.put(List.of(insert("mysql", day("id", SUNDAY + day * DAY), "x")));
    }
    dsql.committed.clear();
    task.put(
        List.of(
            delete("mysql", day("id", SUNDAY + 1)), delete("mysql", day("id", SUNDAY + DAY + 1))));
    assertEquals(List.of("DELETE 2024-01-08"), written());
    task.lastWritersKept = 3;
    task.put(List.of(delete("mysql", day("id", SUNDAY + 5 * DAY))));
    assertEquals(2, task.lastWriters.size()); // a delete writes no row
  }

  @Test
  void aHashTellsRowsApart() {
    List<Object> bytes = List.of(new byte[] {1, 2});
    List<List<Object>> keys =
        List.of(
            List.of("ab", "c"), List.of("a", "bc"), List.of("abc"), List.of("abc", ""),
            List.of("c", "ab"), bytes, List.of(new byte[] {2, 1}), List.of(1L), List.of(-1L));
    assertEquals(
        keys.size(), keys.stream().map(key -> DsqlSinkTask.rowHash("t", key)).distinct().count());
    assertNotEquals(DsqlSinkTask.rowHash("t", bytes), DsqlSinkTask.rowHash("u", bytes));
    assertEquals(
        DsqlSinkTask.rowHash("t", bytes), DsqlSinkTask.rowHash("t", List.of(new byte[] {1, 2})));
  }

  // --- Re-keyed tables ------------------------------------------------------------------------------

  private SinkRecord leadChange(Col oldLead, Col newLead) {
    Col id = col("id", "bigint", "2");
    return change(
        "postgresql", "u", List.of(id), List.of(oldLead, id, col("v", "text", "a")),
        List.of(newLead, id, col("v", "text", DebeziumEvents.TOAST_UNAVAILABLE_PLACEHOLDER)));
  }

  @Test
  void anUpdateWithinOneStoredLeadingValueKeepsItsRow() throws Exception {
    // As a delete and an insert it would lose the large value that the change does not carry.
    items("lead", "date", "id", "bigint", "v", "text");
    Col old = col("lead", "datetime", "1704635107654321");
    task("shop\\.items:lead,id")
        .put(List.of(leadChange(old, col("lead", "datetime", "1704635107999999"))));
    assertEquals(List.of("INSERT 2024-01-07, 2"), written());
    task("shop\\.items:lead,id")
        .put(List.of(leadChange(old, col("lead", "datetime", "1704807907654321"))));
    assertEquals(List.of("DELETE 2024-01-07, 2", "INSERT 2024-01-09, 2"), written());
  }
}
