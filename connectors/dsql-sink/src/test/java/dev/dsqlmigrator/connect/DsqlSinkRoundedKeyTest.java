// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Key columns whose Aurora DSQL type keeps less than the source sends, through put().
 *
 * A DATETIME(6) key made date or timestamp(0), a DOUBLE key made numeric(10,2) or real, or a
 * PostgreSQL numeric key without a precision in Aurora DSQL's default numeric(18,6): an insert
 * stores the rounded value, with no error, but a compare does not round. Bound as the source sends
 * it, a delete matched no row and the row stayed.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.RetriableException;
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
      case "boolean" -> new Col(name, Schema.BOOLEAN_SCHEMA, Boolean.valueOf(text));
      case "bytes" ->
          new Col(name, Schema.BYTES_SCHEMA, java.util.HexFormat.of().parseHex(text));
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
        "double|1.005|numeric(10,2)|1.01",
        "double|-1.005|numeric(10,2)|-1.01",
        "float|123456.7|numeric(10,0)|123457",
        "double|0.1|real|0.1",
        "decimal|0.10|real|0.1",
        "bigint|16777217|real|1.6777216e+07",
        "number|1.2345675|numeric|1.234568",
        "number|1.2345675|numeric(18,6)|1.234568",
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
        "zoned|infinity|timestamp with time zone(0)|infinity",
        "zoned|infinity|date|infinity",
        "decimal|1.5|integer|1.5",
        "double|1.5|bigint|1.5",
      })
  void aKeyThatItsColumnKeepsOrRefusesIsAsItWasSent(
      String type, String sent, String target, String bound) throws Exception {
    items("id", target, "v", "text");
    task(null).put(List.of(delete("mysql", col("id", type, sent))));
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
        "number|1.5|1.5000001|numeric",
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

  // --- A key change within one stored key ------------------------------------------------------------

  /** The two events of a primary-key change whose large value {@code v} did not change. */
  private List<SinkRecord> keyChange(List<Col> oldKey, List<Col> newKey) {
    List<Col> old = new ArrayList<>(oldKey);
    old.add(col("v", "text", null));
    List<Col> now = new ArrayList<>(newKey);
    now.add(col("v", "text", DebeziumEvents.TOAST_UNAVAILABLE_PLACEHOLDER));
    return List.of(
        KeyChangeTest.named(
            change("postgresql", "d", oldKey, old, null), KeyChange.NEW_KEY,
            struct("Key", newKey)),
        KeyChangeTest.named(
            change("postgresql", "c", newKey, null, now), KeyChange.OLD_KEY,
            struct("Key", oldKey)));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "datetime|1704635107654321|1704635107999999|date|2024-01-07",
        "zoned|2024-01-07T13:45:07.654321Z|2024-01-07T13:45:07.7Z|timestamp with time zone(0)"
            + "|2024-01-07 13:45:08+00",
        "time|27907654321|27907999999|time without time zone(0)|07:45:08",
        "number|1.2345671|1.2345672|numeric|1.234567",
        "double|1.501|1.502|numeric(10,2)|1.50", // Connect cuts both to a float
      })
  void theRowOfAnUnchangedStoredKeyStays(
      String type, String first, String second, String target, String stored) throws Exception {
    // Deleted, it lost the large value that the insert does not carry; and the row itself, when
    // the insert was applied first.
    items("id", target, "v", "text");
    task(null)
        .put(keyChange(List.of(col("id", type, first)), List.of(col("id", type, second))));
    assertEquals(List.of("INSERT " + stored), written());
    items("w", "integer", "id", target, "v", "text");
    Col w = col("w", "int", "7");
    task(null)
        .put(keyChange(List.of(w, col("id", type, first)), List.of(w, col("id", type, second))));
    assertEquals(List.of("INSERT 7, " + stored), written());
    // Another part of the key changed.
    task(null)
        .put(
            keyChange(
                List.of(w, col("id", type, first)),
                List.of(col("w", "int", "8"), col("id", type, second))));
    assertEquals(List.of("DELETE 7, " + stored, "INSERT 8, " + stored), written());
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "boolean|boolean|true",
        "bytes|bytea|ab01",
        "decimal|numeric(10,2)|12.00",
        "decimal|numeric(10,2)|12.50", // Connect cuts the timestamp too, to about two minutes
        "text|text|urn:sensor:1",
      })
  void anyColumnBesideTheRoundedOneLeavesTheRow(String type, String target, String value)
      throws Exception {
    Col w = col("w", type, value);
    Col morning = col("id", "datetime", "1704621600000000");
    items("w", target, "id", "date", "v", "text");
    task(null)
        .put(
            keyChange(
                List.of(w, morning), List.of(w, col("id", "datetime", "1704625200000000"))));
    assertEquals(1, dsql.committed.size(), dsql.committed::toString);
    assertTrue(dsql.committed.get(0).sql().startsWith("INSERT"));
  }

  @Test
  void theRowOfAChangedStoredKeyIsDeleted() throws Exception {
    items("id", "date", "v", "text");
    Col sunday = col("id", "datetime", "1704635107654321");
    task(null).put(keyChange(List.of(sunday), List.of(col("id", "datetime", "1704807907654321"))));
    assertEquals(List.of("DELETE 2024-01-07", "INSERT 2024-01-09"), written());
    items("id", "numeric(10,2)", "v", "text");
    task(null)
        .put(keyChange(List.of(col("id", "double", "1.5")), List.of(col("id", "double", "2.5"))));
    assertEquals(List.of("DELETE 1.50", "INSERT 2.50"), written());
    // Between 1.5049999 and 1.5050001 in the header: 1.50 or 1.51.
    task(null)
        .put(keyChange(List.of(col("id", "double", "1.501")), List.of(col("id", "double", "1.505"))));
    assertEquals(List.of("DELETE 1.50", "INSERT 1.51"), written());
    items("id", "text", "v", "text"); // rounds nothing
    task(null).put(keyChange(List.of(sunday), List.of(col("id", "datetime", "1704635107999999"))));
    assertEquals(
        List.of("DELETE 2024-01-07 13:45:07.654321", "INSERT 2024-01-07 13:45:07.999999"),
        written());
  }

  @Test
  void aDefaultNumericsDeleteIsByTheNumberThatWasSentWhenTheNewKeyIsNotKnown() throws Exception {
    // The insert may have written the same row before, from another partition.
    Col before = col("id", "number", "1.2345671");
    Col after = col("id", "number", "1.2345672");
    items("w", "numeric(10,2)", "id", "numeric", "v", "text");
    Col cut = col("w", "decimal", "12345678.91"); // known only between two floats
    task(null).put(keyChange(List.of(cut, before), List.of(cut, after)));
    assertEquals(
        List.of("DELETE 12345678.91, 1.2345671", "INSERT 12345678.91, 1.234567"), written());
    items("w", "text", "id", "numeric", "v", "text");
    Col w = col("w", "text", "a\"b"); // does not come through the header
    task(null).put(keyChange(List.of(w, before), List.of(w, after)));
    assertEquals(List.of("DELETE a\"b, 1.2345671", "INSERT a\"b, 1.234567"), written());
    // A re-keyed table's old row would keep the insert out, by the unique index on its source key.
    items("lead", "bigint", "w", "text", "id", "numeric", "v", "text");
    task("shop\\.items:lead,w,id")
        .put(
            List.of(
                KeyChangeTest.named(
                    change(
                        "postgresql", "d", List.of(w, before),
                        List.of(col("lead", "bigint", "5"), w, before, col("v", "text", "x")),
                        null),
                    KeyChange.NEW_KEY, struct("Key", List.of(w, after)))));
    assertEquals(List.of("DELETE 5, a\"b, 1.234567"), written());
    // An edited type has one partition: the delete comes first and takes its own row.
    items("w", "text", "id", "date", "v", "text");
    List<SinkRecord> change =
        keyChange(
            List.of(w, col("id", "datetime", "1704635107654321")),
            List.of(w, col("id", "datetime", "1704635107999999")));
    task(null).put(change);
    assertEquals(List.of("DELETE a\"b, 2024-01-07", "INSERT a\"b, 2024-01-07"), written());
  }

  @Test
  void aSparedRowsDeleteReplacesNoHeldChange() throws Exception {
    // A change that a unique index refuses waits for one that replaces it. This delete is not
    // applied, so it replaces nothing: the change keeps waiting.
    items("id", "date", "v", "text");
    dsql.reject = e -> e.binds().size() == 2 ? HoldHarness.uniqueViolation("uk_v") : null;
    Col key = col("id", "datetime", "1704635107654321");
    List<SinkRecord> change =
        keyChange(List.of(key), List.of(col("id", "datetime", "1704635107999999")));
    SinkRecord held = insert("postgresql", key, "taken");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(List.of(at(0, held)));
    task.put(List.of(at(0, change.get(0)), at(0, change.get(1))));
    assertEquals(1, task.ctx.paused.size(), task.ctx.calls::toString);
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
  }

  @Test
  void aSparedRowsDeleteReplacesNoRedeliveredChange() throws Exception {
    // The put that held another row's change is delivered again, and now the unique index refuses
    // the first change. Taken as replaced by this delete, it would be left out with no report.
    items("id", "date", "v", "text");
    Col key = col("id", "datetime", "1704635107654321");
    List<SinkRecord> change =
        keyChange(List.of(key), List.of(col("id", "datetime", "1704635107999999")));
    Col other = col("id", "datetime", "1704807907654321");
    List<SinkRecord> put =
        List.of(
            at(0, insert("postgresql", key, "first")),
            at(0, insert("postgresql", other, "held")),
            at(0, change.get(0)),
            at(0, change.get(1)),
            at(1, insert("postgresql", other, "lost connection")));
    boolean[] again = {false};
    dsql.reject =
        e ->
            switch (String.valueOf(e.binds().get(e.binds().size() - 1).value())) {
              case "first" -> again[0] ? HoldHarness.uniqueViolation("uk_v") : null;
              case "held" -> HoldHarness.uniqueViolation("uk_v");
              case "lost connection" -> again[0] ? null : new SQLException("closed", "08006");
              default -> null;
            };
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    assertThrows(RetriableException.class, () -> task.put(put));
    again[0] = true;
    setField(task, "connection", dsql.connection());
    task.put(put);
    assertEquals(List.of(put.get(0).kafkaOffset()), dlq.offsets);
  }

  /** {@code record} on {@code partition}, at an offset after every one made so far. */
  private SinkRecord at(int partition, SinkRecord r) {
    return new SinkRecord(
        r.topic(), partition, r.keySchema(), r.key(), r.valueSchema(), r.value(), offset++, null,
        TimestampType.NO_TIMESTAMP_TYPE, r.headers());
  }

  // --- Source rows that have one stored key for a while -------------------------------------------------

  private static final long DAY = 86_400_000_000L;
  private static final long SUNDAY = 1704635107654321L; // 2024-01-07

  private static Col day(String name, long micros) {
    return col(name, "datetime", String.valueOf(micros));
  }

  /** An UPDATE that moves a row to the next day and sends {@code v}: a delete and an insert. */
  private List<SinkRecord> toTheNextDay(List<Col> lead, long at, String v) {
    Col old = day("id", at);
    Col now = day("id", at + DAY);
    List<Col> before = new ArrayList<>(lead);
    before.addAll(List.of(old, col("v", "text", v)));
    List<Col> after = new ArrayList<>(lead);
    after.addAll(List.of(now, col("v", "text", v)));
    return List.of(
        KeyChangeTest.named(
            change("postgresql", "d", List.of(old), before, null), KeyChange.NEW_KEY,
            struct("Key", List.of(now))),
        KeyChangeTest.named(
            change("postgresql", "c", List.of(now), null, after), KeyChange.OLD_KEY,
            struct("Key", List.of(old))));
  }

  /** Three days' rows, a second apart from day to day, each moved to the next day in one UPDATE. */
  private List<SinkRecord> threeDaysMoved(List<Col> lead, String a, String b, String c) {
    List<SinkRecord> records = new ArrayList<>(toTheNextDay(lead, SUNDAY, a));
    records.addAll(toTheNextDay(lead, SUNDAY + DAY + 1_000_000, b));
    records.addAll(toTheNextDay(lead, SUNDAY + 2 * DAY + 2_000_000, c));
    return records;
  }

  private List<SinkRecord> threeDaysMoved(List<Col> lead) {
    return threeDaysMoved(lead, "a", "b", "c");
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

  private static final String LEFT_OUT = DebeziumEvents.TOAST_UNAVAILABLE_PLACEHOLDER;

  /** An UPDATE of the row at {@code at} that sends {@code v}. */
  private SinkRecord update(long at, String v) {
    Col id = day("id", at);
    return change("postgresql", "u", List.of(id), null, List.of(id, col("v", "text", v)));
  }

  @Test
  void aLargeValueThatAnotherSourceRowLeftIsReset() throws Exception {
    // Each insert updates the row of the next day, which has that day's large value until then.
    items("id", "date", "v", "text");
    List<SinkRecord> moved = threeDaysMoved(List.of(), LEFT_OUT, LEFT_OUT, "c");
    List<String> reset =
        List.of(
            "DELETE 2024-01-07", "INSERT 2024-01-08", "UPDATE 2024-01-08", "INSERT 2024-01-09",
            "UPDATE 2024-01-09", "INSERT 2024-01-10, c");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(moved);
    assertEquals(
        "UPDATE \"shop\".\"items\" SET \"v\" = DEFAULT WHERE \"id\" = ?",
        dsql.committed.get(2).sql());
    assertEquals(reset, written());
    // Applied again, it does not take the value that the row was given since.
    task.put(List.of(update(SUNDAY + DAY, "new")));
    task.put(moved);
    assertEquals(
        List.of(
            "INSERT 2024-01-08, new", "INSERT 2024-01-08", "INSERT 2024-01-09",
            "UPDATE 2024-01-09", "INSERT 2024-01-10, c"),
        written().stream().filter(s -> !s.startsWith("DELETE")).toList());
    task = task(null);
    for (SinkRecord record : moved) {
      task.put(List.of(record));
    }
    assertEquals(reset, written());
  }

  @Test
  void aLargeValueOfItsOwnStays() throws Exception {
    items("id", "date", "v", "text");
    List<SinkRecord> toMonday = toTheNextDay(List.of(), SUNDAY, LEFT_OUT);
    SinkRecord mondaysDelete = toTheNextDay(List.of(), SUNDAY + DAY + 1, "b").get(0);
    // To a day with no row, or with the row itself, loaded after the change: nothing tells which.
    task(null).put(toMonday);
    assertEquals(List.of("DELETE 2024-01-07", "INSERT 2024-01-08"), written());
    // The row is given its value before the other source row goes.
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(toMonday);
    task.put(List.of(update(SUNDAY + DAY, "own"), update(SUNDAY + DAY, LEFT_OUT), mondaysDelete));
    assertEquals(
        List.of(
            "DELETE 2024-01-07", "INSERT 2024-01-08", "INSERT 2024-01-08, own",
            "INSERT 2024-01-08"),
        written());
    // An update that does not send it leaves the other row's value there.
    task = task(null);
    task.put(toMonday);
    task.put(List.of(update(SUNDAY + DAY, LEFT_OUT), mondaysDelete));
    assertEquals(
        List.of(
            "DELETE 2024-01-07", "INSERT 2024-01-08", "INSERT 2024-01-08", "UPDATE 2024-01-08"),
        written());
  }

  @Test
  void aDefaultNumericsOwnLargeValueStaysWhenItsNewKeyComesFirst() throws Exception {
    // From another partition, with a header that does not tell the other key.
    items("w", "text", "id", "numeric", "v", "text");
    Col w = col("w", "text", "a\"b");
    List<SinkRecord> change =
        keyChange(
            List.of(w, col("id", "number", "1.5")), List.of(w, col("id", "number", "1.5000001")));
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(change.subList(1, 2));
    task.put(change.subList(0, 1));
    assertEquals(List.of("INSERT a\"b, 1.500000"), written());
  }

  @Test
  void aRowWhoseKeyChangedTwiceIsAppliedAgainWithoutAWait() throws Exception {
    // Its first new key conflicts with its last one on a unique index, and the next record of the
    // row replaces it.
    items("id", "date", "u", "integer", "v", "text");
    Col u = col("u", "int", "7");
    List<SinkRecord> twice = new ArrayList<>();
    for (long at : List.of(SUNDAY, SUNDAY + DAY)) {
      List<SinkRecord> change = toTheNextDay(List.of(u), at, LEFT_OUT);
      twice.addAll(change);
    }
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(twice);
    assertEquals(
        List.of(
            "DELETE 2024-01-07", "INSERT 7, 2024-01-08", "DELETE 2024-01-08",
            "INSERT 7, 2024-01-09"),
        written());
    dsql.reject =
        e ->
            e.sql().startsWith("INSERT")
                    && java.time.LocalDate.parse("2024-01-08").equals(e.binds().get(1).value())
                ? HoldHarness.uniqueViolation("uk_u")
                : null;
    task.put(twice);
    assertEquals(
        List.of("DELETE 2024-01-07", "DELETE 2024-01-08", "INSERT 7, 2024-01-09"), written());
    assertTrue(task.ctx.paused.isEmpty(), task.ctx.calls::toString);
    assertTrue(task.heldOffsets().isEmpty());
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
    task.put(toTheNextDay(List.of(col("lead", "bigint", "5")), SUNDAY + 7 * DAY, LEFT_OUT));
    task.put(toTheNextDay(List.of(col("lead", "bigint", "5")), SUNDAY + 8 * DAY + 1, "e"));
    assertEquals(
        index
            ? List.of(
                "DELETE 2024-01-14", "INSERT 5, 2024-01-15", "UPDATE 2024-01-15",
                "INSERT 5, 2024-01-16, e")
            : List.of(
                "DELETE 5, 2024-01-14", "INSERT 5, 2024-01-15", "UPDATE 5, 2024-01-15",
                "INSERT 5, 2024-01-16, e"),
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

  @Test
  void aRowThatAnotherSourceRowCouldNotWriteIsDeleted() throws Exception {
    // The refused row makes the task write the batch row by row.
    items("id", "date", "v", "text");
    dsql.reject =
        e ->
            "refused".equals(e.binds().get(e.binds().size() - 1).value())
                ? new SQLException("violates a check constraint", "23514")
                : null;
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
  void aTaskForgetsWhoWroteARowOfAPartitionItLoses() throws Exception {
    // Another task writes the rows then, and this one may get the partition back.
    items("id", "date", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(List.of(insert("mysql", day("id", SUNDAY + 5), "new")));
    task.close(List.of(new org.apache.kafka.common.TopicPartition("dsqlcdc.shop.items", 0)));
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
            Map.entry(col("id", "float", "1.1"), "real"),
            Map.entry(col("id", "bigint", "1"), "bigint"))) {
      items("id", exact.getValue(), "v", "text");
      task = task(null);
      task.put(List.of(insert("mysql", exact.getKey(), "x")));
      assertEquals(0, task.writes.size(), exact.getValue());
    }
    items("id", "timestamp without time zone(3)", "v", "text");
    task = task(null);
    task.writesKept = 1_000;
    List<SinkRecord> inserts = millisecondsAfterSunday(1_001);
    task.put(inserts.subList(0, 1));
    task.put(inserts.subList(1, 1_001));
    assertEquals(1_000, task.writes.size());
    dsql.committed.clear();
    // The deletes of the source rows that had the first and the last key before.
    task.put(
        List.of(
            delete("mysql", day("id", SUNDAY + 1)), delete("mysql", day("id", SUNDAY + 1_000_001))));
    assertEquals(List.of("DELETE 2024-01-07 13:45:07.654"), written());
  }

  @Test
  void aRowIsStillKnownAfterMoreThanAHundredThousandOthers() throws Exception {
    // One UPDATE of a row a day for each of many devices, in the order in which they were inserted.
    items("id", "timestamp without time zone(3)", "v", "text");
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.put(millisecondsAfterSunday(110_000));
    dsql.committed.clear();
    task.put(List.of(delete("mysql", day("id", SUNDAY + 1))));
    assertEquals(List.of(), written());
  }

  /** {@code rows} inserts, each a millisecond after the one before. */
  private List<SinkRecord> millisecondsAfterSunday(int rows) {
    List<SinkRecord> inserts = new ArrayList<>();
    for (int i = 0; i < rows; i++) {
      inserts.add(insert("mysql", day("id", SUNDAY + i * 1_000L), "x"));
    }
    return inserts;
  }

  @Test
  void aTransactionThatChangesMoreKeysThanAreRememberedIsLoggedOnce() throws Exception {
    DsqlSinkNetworkTypeBindTest.Task task = task(null);
    task.writesKept = 3;
    List<Boolean> logged = new ArrayList<>();
    for (long at : new long[] {10, 10, 11, 11, 11, 11, 11, 12}) {
      ChangeEvent change =
          ChangeEvent.insert("shop.items", List.of("id"), List.of(1), List.of("id"), List.of(1), at);
      logged.add(task.countKeyChange(change));
    }
    assertEquals(List.of(false, false, false, false, false, true, false, false), logged);
  }

  @Test
  void aHashTellsKeysApart() {
    java.util.function.Function<byte[], Object> bytes = java.nio.ByteBuffer::wrap;
    List<List<Object>> keys =
        List.of(
            List.of("ab", "c"), List.of("a", "bc"), List.of("abc"), List.of("abc", ""),
            List.of("c", "ab"), List.of(bytes.apply(new byte[] {1, 2})),
            List.of(bytes.apply(new byte[] {2, 1})), List.of(1L), List.of(-1L));
    assertEquals(keys.size(), keys.stream().map(DsqlSinkTask::hash).distinct().count());
    assertEquals(
        DsqlSinkTask.hash(List.of(bytes.apply(new byte[] {1, 2}))),
        DsqlSinkTask.hash(List.of(bytes.apply(new byte[] {1, 2}))));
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
    // As a delete and an insert it lost the large value that the change did not carry.
    items("lead", "date", "id", "bigint", "v", "text");
    Col old = col("lead", "datetime", "1704635107654321");
    task("shop\\.items:lead,id")
        .put(List.of(leadChange(old, col("lead", "datetime", "1704635107999999"))));
    assertEquals(List.of("INSERT 2024-01-07, 2"), written());
    task("shop\\.items:lead,id")
        .put(List.of(leadChange(old, col("lead", "datetime", "1704807907654321"))));
    assertEquals(List.of("DELETE 2024-01-07, 2", "INSERT 2024-01-09, 2"), written());
  }

  @Test
  void theDeleteOfASourceKeyChangeIsApplied() throws Exception {
    // The leading column can change with it, and the header names the source key alone.
    items("lead", "bigint", "id", "date", "v", "text");
    Col lead = col("lead", "bigint", "5");
    Col id = col("id", "datetime", "1704635107654321");
    SinkRecord delete =
        change("postgresql", "d", List.of(id), List.of(lead, id, col("v", "text", "a")), null);
    Struct newKey = struct("Key", List.of(col("id", "datetime", "1704635107999999")));
    task("shop\\.items:lead,id")
        .put(List.of(KeyChangeTest.named(delete, KeyChange.NEW_KEY, newKey)));
    assertEquals(List.of("DELETE 5, 2024-01-07"), written());
  }
}
