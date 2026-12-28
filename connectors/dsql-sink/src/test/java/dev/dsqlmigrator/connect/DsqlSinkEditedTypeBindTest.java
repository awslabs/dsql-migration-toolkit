// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Columns whose Aurora DSQL type was changed in Schema Conversion, through put() (plugin v61).
 *
 * A source string column can be given another type there -- a CHAR(36) key as uuid, text as
 * jsonb, date or numeric -- and Full Load writes it, because its driver sends a string untyped.
 * The sink bound a string as varchar, which Aurora DSQL rejects for every type but text, varchar
 * and char, so each streamed change of such a table was dead-lettered. The other way round, a
 * key given a character type (a TIME or INT key as text) took inserts, but each delete compared
 * text with a time or an int, which has no operator.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Bind;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.FakeDsql;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.RecordingReporter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DsqlSinkEditedTypeBindTest {

  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .name("Source")
          .field("connector", Schema.OPTIONAL_STRING_SCHEMA)
          .field("db", Schema.OPTIONAL_STRING_SCHEMA)
          .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
          .field("table", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();

  private static final Schema GEOMETRY =
      SchemaBuilder.struct()
          .name(DebeziumTypeConverter.GEOMETRY_TYPE)
          .field("wkb", Schema.BYTES_SCHEMA)
          .field("srid", Schema.OPTIONAL_INT32_SCHEMA)
          .optional()
          .build();

  // POINT(1 2) with SRID 4326, as PostGIS stores it (EWKB).
  private static final String EWKB = "0101000020E6100000000000000000F03F0000000000000040";

  private final FakeDsql dsql = new FakeDsql();
  private final RecordingReporter dlq = new RecordingReporter();

  private DsqlSinkTask task() throws Exception {
    DsqlSinkNetworkTypeBindTest.Task task = new DsqlSinkNetworkTypeBindTest.Task();
    task.initialize(task.ctx);
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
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

  /** The Aurora DSQL table shop.items: a key {@code id} and a column {@code v}. */
  private void items(String idType, String valueType) {
    Map<String, String> cols = new LinkedHashMap<>();
    cols.put("id", idType);
    cols.put("v", valueType);
    dsql.columns.put("shop.items", cols);
  }

  private static SinkRecord change(
      String connector, String op, Schema idSchema, Object id, Schema valueSchema, Object value) {
    Schema key = SchemaBuilder.struct().name("Key").field("id", idSchema).build();
    Schema row =
        SchemaBuilder.struct()
            .name("Row")
            .field("id", idSchema)
            .field("v", valueSchema)
            .optional()
            .build();
    Schema envelope =
        SchemaBuilder.struct()
            .name("Envelope")
            .field("op", Schema.STRING_SCHEMA)
            .field("before", row)
            .field("after", row)
            .field("source", SOURCE)
            .build();
    Struct source = new Struct(SOURCE).put("connector", connector).put("table", "items");
    source.put("mysql".equals(connector) ? "db" : "schema", "shop");
    Struct image = new Struct(row).put("id", id).put("v", value);
    Struct change = new Struct(envelope).put("op", op).put("source", source);
    change.put("d".equals(op) ? "before" : "after", image);
    return new SinkRecord(
        "dsqlcdc.shop.items", 0, key, new Struct(key).put("id", id), envelope, change, 0L);
  }

  private static SinkRecord insertText(String value) {
    return change(
        "mysql", "c", Schema.INT64_SCHEMA, 1L, Schema.OPTIONAL_STRING_SCHEMA, value);
  }

  private List<Bind> onlyCommittedBinds() {
    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(1, dsql.committed.size(), dsql.committed::toString);
    return dsql.committed.get(0).binds();
  }

  // --- A string into a column of another type -----------------------------------------------------

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "uuid|0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f",
        "jsonb|{\"a\": 1}",
        "json|{\"a\": 1}",
        "date|2024-01-02",
        "timestamp without time zone|2024-01-02 03:04:05",
        "timestamp with time zone|2024-01-02 03:04:05+00",
        "time without time zone|08:30:00",
        "interval|838:59:59",
        "numeric(10,2)|12.34",
        "double precision|1.5",
        "integer|7",
        "boolean|1",
        "bytea|\\x00ff",
      })
  void aStringForAColumnOfAnotherTypeIsBoundUntyped(String type, String value) throws Exception {
    // FAILS WITHOUT THE FIX (plugin v60): bound as varchar, refused with 42804.
    items("bigint", type);
    task().put(List.of(insertText(value)));
    assertEquals(List.of(Bind.plain(1L), Bind.untyped(value)), onlyCommittedBinds());
  }

  @ParameterizedTest
  @CsvSource({"text", "character varying", "character"})
  void aStringForACharacterColumnBindsAsBefore(String type) throws Exception {
    items("bigint", type);
    task().put(List.of(insertText("x")));
    assertEquals(List.of(Bind.plain(1L), Bind.plain("x")), onlyCommittedBinds());
  }

  @Test
  void aDeleteByAStringKeyMadeUuidIsBoundUntyped() throws Exception {
    // FAILS WITHOUT THE FIX (plugin v60): uuid = character varying has no operator (42883), so
    // the row stayed on the target.
    items("uuid", "text");
    String id = "0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f";
    task()
        .put(
            List.of(
                change(
                    "mysql", "d", Schema.STRING_SCHEMA, id, Schema.OPTIONAL_STRING_SCHEMA, "x")));
    assertEquals(List.of(Bind.untyped(id)), onlyCommittedBinds());
  }

  @Test
  void textWithMoreDecimalsThanTheNumericColumnKeepsIsRefusedByName() throws Exception {
    // Sent untyped, '12.345' would be stored in numeric(10,2) as 12.35 with no error. Full Load
    // refuses the same value.
    items("bigint", "numeric(10,2)");
    task().put(List.of(insertText("12.345")));
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    assertEquals(List.of(0L), dlq.offsets);
    String reason = dlq.causes.get(0).getMessage();
    assertTrue(
        reason.startsWith(ValueFit.REASON_PREFIX + "v' of type numeric(10,2): "), reason);
    assertTrue(!reason.contains("12.3"), reason); // value-free
  }

  @Test
  void aTableWhoseColumnTypesCannotBeReadBindsAsBefore() throws Exception {
    items("bigint", "uuid");
    dsql.catalogFailure = new SQLException("permission denied", "42501");
    task().put(List.of(insertText("0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f")));
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    assertEquals("42804", ((SQLException) dlq.causes.get(0)).getSQLState());
  }

  // --- A key of another type made a character column ----------------------------------------------

  private static SinkRecord deleteTimeKey(long micros) {
    Schema time = SchemaBuilder.int64().name(DebeziumTypeConverter.MICRO_TIME).build();
    return change("mysql", "d", time, micros, Schema.OPTIONAL_STRING_SCHEMA, "x");
  }

  @ParameterizedTest
  @CsvSource({
    "30600500000,08:30:00.5",
    "30600000000,08:30:00",
    "86400000000,24:00:00",
    "3020399000000,838:59:59",
    "-500000,-00:00:00.5",
    "108000100000,30:00:00.1",
  })
  void aDeleteByATimeKeyMadeTextComparesItsText(long micros, String text) throws Exception {
    // The text Full Load and the inserts store. FAILS WITHOUT THE FIX (plugin v60):
    // text = time without time zone has no operator (42883).
    items("text", "text");
    task().put(List.of(deleteTimeKey(micros)));
    assertEquals(List.of(Bind.plain(text)), onlyCommittedBinds());
  }

  @Test
  void aDeleteByAnIntegerKeyMadeTextComparesItsText() throws Exception {
    items("character varying", "text");
    task()
        .put(
            List.of(
                change(
                    "mysql", "d", Schema.INT64_SCHEMA, 7L, Schema.OPTIONAL_STRING_SCHEMA, "x")));
    assertEquals(List.of(Bind.plain("7")), onlyCommittedBinds());
  }

  @Test
  void anInsertIntoACharacterColumnKeepsItsBind() throws Exception {
    // Aurora DSQL's own cast stores the text on an insert, so only a compare needs it.
    items("text", "text");
    task()
        .put(
            List.of(
                change(
                    "mysql", "c", Schema.INT64_SCHEMA, 7L, Schema.OPTIONAL_STRING_SCHEMA, "x")));
    assertEquals(List.of(Bind.plain(7L), Bind.plain("x")), onlyCommittedBinds());
  }

  @Test
  void keyTextIsAuroraDsqlsOwn() {
    Map<Object, String> cases = new LinkedHashMap<>();
    cases.put((short) 7, "7");
    cases.put(-8, "-8");
    cases.put(9L, "9");
    cases.put(new BigInteger("18446744073709551615"), "18446744073709551615");
    cases.put(new BigDecimal("1E+3"), "1000");
    cases.put(new BigDecimal("1.50"), "1.50");
    cases.put(true, "true");
    cases.put(1.5e20d, "1.5e+20");
    cases.put(UUID.fromString("0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f"),
        "0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f");
    cases.put(LocalDate.of(2024, 1, 2), "2024-01-02");
    cases.put(LocalDate.of(12024, 1, 2), "12024-01-02");
    cases.put(LocalDate.of(-43, 3, 15), "0044-03-15 BC");
    cases.put(LocalDateTime.of(2024, 1, 2, 3, 4, 5, 120_000_000), "2024-01-02 03:04:05.12");
    cases.put(LocalDateTime.of(-43, 3, 15, 0, 0), "0044-03-15 00:00:00 BC");
    cases.put(OffsetDateTime.parse("2024-01-02T03:04:05Z"), "2024-01-02 03:04:05+00");
    cases.put(OffsetDateTime.parse("2024-01-02T04:04:05.5+01:00"), "2024-01-02 03:04:05.5+00");
    cases.put(new byte[] {0, (byte) 0xAB}, "\\x00ab");
    cases.forEach((v, text) -> assertEquals(text, DebeziumTypeConverter.keyText(v), text));
    // Nothing is guessed: these keep their own type, and Aurora DSQL's answer.
    assertNull(DebeziumTypeConverter.keyText(OffsetTime.parse("12:15:00Z")));
    assertNull(DebeziumTypeConverter.keyText(1.5f));
    assertNull(DebeziumTypeConverter.keyText(
        DebeziumTypeConverter.convert(DebeziumTypeConverter.INTERVAL_TYPE, "P1M")));
    assertEquals("infinity", DebeziumTypeConverter.keyText(
        DebeziumTypeConverter.convert(DebeziumTypeConverter.ZONED_TIMESTAMP, "infinity")));
  }

  // --- PostGIS into a character column ------------------------------------------------------------

  private static SinkRecord place(String connector) {
    Struct point =
        new Struct(GEOMETRY)
            .put("wkb", java.util.HexFormat.of().parseHex(EWKB))
            .put("srid", 4326);
    return change(connector, "c", Schema.INT64_SCHEMA, 1L, GEOMETRY, point);
  }

  @Test
  void aPostgisValueInACharacterColumnIsItsUpperCaseHex() throws Exception {
    // PostGIS's own text, which Full Load writes. FAILS WITHOUT THE FIX (plugin v60): the bytes
    // became '\x0101000020e61000...', so every changed row failed Validation.
    items("bigint", "text");
    task().put(List.of(place("postgresql")));
    assertEquals(List.of(Bind.plain(1L), Bind.plain(EWKB)), onlyCommittedBinds());
  }

  @Test
  void aSpatialValueInAByteaColumnAndAMysqlOneKeepTheirBytes() throws Exception {
    items("bigint", "bytea");
    task().put(List.of(place("postgresql")));
    assertTrue(
        Arrays.equals(
            java.util.HexFormat.of().parseHex(EWKB),
            (byte[]) onlyCommittedBinds().get(1).value()));
    dsql.committed.clear();
    items("bigint", "text");
    task().put(List.of(place("mysql")));
    assertTrue(onlyCommittedBinds().get(1).value() instanceof byte[]);
  }

  @Test
  void aByteaColumnMadeTextKeepsItsBytes() throws Exception {
    // Only a PostGIS value is rewritten: a bytea's own text on Aurora DSQL is '\x...'.
    items("bigint", "text");
    task()
        .put(
            List.of(
                change(
                    "postgresql", "c", Schema.INT64_SCHEMA, 1L, Schema.OPTIONAL_BYTES_SCHEMA,
                    new byte[] {1, 2})));
    assertTrue(onlyCommittedBinds().get(1).value() instanceof byte[]);
  }
}
