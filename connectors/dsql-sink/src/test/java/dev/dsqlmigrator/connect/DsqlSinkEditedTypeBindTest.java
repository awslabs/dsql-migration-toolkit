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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Bind;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.FakeDsql;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.RecordingReporter;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PGobject;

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
    return change(connector, op, idSchema, id, valueSchema, value, "v");
  }

  private static SinkRecord change(
      String connector, String op, Schema idSchema, Object id, Schema valueSchema, Object value,
      String column) {
    Schema key = SchemaBuilder.struct().name("Key").field("id", idSchema).build();
    Schema row =
        SchemaBuilder.struct()
            .name("Row")
            .field("id", idSchema)
            .field(column, valueSchema)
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
    Struct image = new Struct(row).put("id", id).put(column, value);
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

  /** Each row of the contract shared with Full Load: a MySQL key value and its text. */
  static List<Arguments> mysqlTextKeys() throws Exception {
    List<Arguments> rows = new ArrayList<>();
    try (InputStream in =
        DsqlSinkEditedTypeBindTest.class.getResourceAsStream("/text_key_contract.tsv")) {
      assertNotNull(in, "text_key_contract.tsv missing from src/test/resources");
      for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
        if (!line.startsWith("#")) {
          rows.add(Arguments.of((Object[]) line.split("\t", -1)));
        }
      }
    }
    assertEquals("mysql_type", rows.remove(0).get()[0]);
    assertTrue(rows.size() >= 20, "rows: " + rows.size());
    return rows;
  }

  private static SinkRecord textKey(String op, String type, String sent) {
    Schema schema;
    Object value;
    switch (type) {
      case "int16" -> {
        schema = Schema.INT16_SCHEMA;
        value = Short.valueOf(sent);
      }
      case "int32" -> {
        schema = Schema.INT32_SCHEMA;
        value = Integer.valueOf(sent);
      }
      case "int64" -> {
        schema = Schema.INT64_SCHEMA;
        value = Long.valueOf(sent);
      }
      case "float32" -> {
        schema = Schema.FLOAT32_SCHEMA;
        value = Float.valueOf(sent);
      }
      case "boolean" -> {
        schema = Schema.BOOLEAN_SCHEMA;
        value = Boolean.valueOf(sent);
      }
      case "decimal" -> {
        value = new BigDecimal(sent);
        schema = Decimal.schema(((BigDecimal) value).scale());
      }
      case "bytes" -> {
        schema = Schema.BYTES_SCHEMA;
        value = HexFormat.of().parseHex(sent);
      }
      case "string" -> {
        schema = Schema.STRING_SCHEMA;
        value = sent;
      }
      case DebeziumTypeConverter.BITS_TYPE -> {
        schema = SchemaBuilder.bytes().name(type).build();
        value = HexFormat.of().parseHex(sent);
      }
      case DebeziumTypeConverter.DATE -> {
        schema = SchemaBuilder.int32().name(type).build();
        value = Integer.valueOf(sent);
      }
      case DebeziumTypeConverter.ZONED_TIMESTAMP -> {
        schema = SchemaBuilder.string().name(type).build();
        value = sent;
      }
      default -> {
        schema = SchemaBuilder.int64().name(type).build();
        value = Long.valueOf(sent);
      }
    }
    return change("mysql", op, schema, value, Schema.OPTIONAL_STRING_SCHEMA, "x");
  }

  @ParameterizedTest
  @MethodSource("mysqlTextKeys")
  void aMysqlKeyMadeTextIsTheTextFullLoadWrote(
      String mysqlType, String type, String sent, String driverType, String driverValue,
      String text) throws Exception {
    // FAILS WITHOUT THE FIX for a TIMESTAMP ('... 03:04:05+00') and a BIT(1) ('true'): the delete
    // matched no row of Full Load's, with no error, and an update added a second row.
    items("text", "text");
    task().put(List.of(textKey("d", type, sent)));
    assertEquals(List.of(Bind.plain(text)), onlyCommittedBinds());
    dsql.committed.clear();
    task().put(List.of(textKey("u", type, sent)));
    Object written = onlyCommittedBinds().get(0).value(); // Aurora DSQL's cast makes it text
    assertEquals(text, written instanceof String s ? s : DebeziumTypeConverter.keyText(written));
  }

  @Test
  void aLaterChangeOfAHeldRowIsFoundByItsTextKey() throws Exception {
    // A unique violation holds the change for one more poll, which brings the row's delete: the
    // held change is skipped, not paused on.
    items("text", "text");
    dsql.reject = e -> e.sql().startsWith("INSERT") ? HoldHarness.uniqueViolation("uk_v") : null;
    DsqlSinkNetworkTypeBindTest.Task task = (DsqlSinkNetworkTypeBindTest.Task) task();
    String type = DebeziumTypeConverter.ZONED_TIMESTAMP;
    task.put(List.of(textKey("c", type, "2024-01-02T03:04:05Z")));
    SinkRecord delete = textKey("d", type, "2024-01-02T03:04:05Z");
    task.put(
        List.of(
            new SinkRecord(
                delete.topic(), 0, delete.keySchema(), delete.key(), delete.valueSchema(),
                delete.value(), 1L)));
    assertEquals(Map.of(new TopicPartition(delete.topic(), 0), 1L), task.ctx.rewinds);
    assertTrue(task.ctx.paused.isEmpty(), task.ctx.calls::toString);
  }

  @Test
  void aTimestampOrBitColumnThatStaysOneKeepsItsBind() throws Exception {
    items("timestamp with time zone", "boolean");
    Schema zoned = SchemaBuilder.string().name(DebeziumTypeConverter.ZONED_TIMESTAMP).build();
    task()
        .put(
            List.of(
                change(
                    "mysql", "c", zoned, "2024-01-02T03:04:05Z", Schema.OPTIONAL_BOOLEAN_SCHEMA,
                    true)));
    assertEquals(
        List.of(Bind.plain(OffsetDateTime.parse("2024-01-02T03:04:05Z")), Bind.plain(true)),
        onlyCommittedBinds());
  }

  @Test
  void aPostgresTimestamptzOrBooleanMadeTextKeepsPostgresText() throws Exception {
    // Full Load reads these from PostgreSQL as that text ('...+00', 'true').
    items("text", "text");
    Schema zoned = SchemaBuilder.string().name(DebeziumTypeConverter.ZONED_TIMESTAMP).build();
    task()
        .put(
            List.of(
                change(
                    "postgresql", "d", zoned, "2024-01-02T03:04:05Z",
                    Schema.OPTIONAL_STRING_SCHEMA, "x")));
    assertEquals(List.of(Bind.plain("2024-01-02 03:04:05+00")), onlyCommittedBinds());
    dsql.committed.clear();
    task()
        .put(
            List.of(
                change(
                    "postgresql", "d", Schema.BOOLEAN_SCHEMA, true, Schema.OPTIONAL_STRING_SCHEMA,
                    "x")));
    assertEquals(List.of(Bind.plain("true")), onlyCommittedBinds());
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
    cases.put(0.1f, "0.1");
    cases.put(-0f, "-0");
    cases.put(1.0e-5f, "1e-05");
    cases.put(0.0001f, "0.0001");
    cases.put(123456f, "123456");
    cases.put(-1234567f, "-1.234567e+06");
    cases.put(16777216f, "1.6777216e+07");
    cases.put(Float.MIN_VALUE, "1e-45");
    cases.put(Float.MAX_VALUE, "3.4028235e+38");
    cases.put(Float.NaN, "NaN");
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

  // --- Text into a bytea column --------------------------------------------------------------------

  private static void assertBytes(String hex, Bind bind) {
    assertNull(bind.sqlType());
    assertEquals(hex, HexFormat.of().formatHex((byte[]) bind.value()));
  }

  @ParameterizedTest
  @CsvSource({"\\x00ff,00ff", "\\x41 0a,410a", "a\\\\b,615c62", "\\001,01", "abc,616263"})
  void textForAByteaColumnIsSentAsTheBytesItMeans(String text, String hex) throws Exception {
    // Sent as text, pgjdbc throws an unchecked exception when Aurora DSQL refuses the row for any
    // reason, and the task died.
    items("bigint", "bytea");
    task().put(List.of(insertText(text)));
    assertBytes(hex, onlyCommittedBinds().get(1));
    dsql.committed.clear();
    items("bytea", "text");
    task()
        .put(
            List.of(
                change(
                    "postgresql", "d", Schema.STRING_SCHEMA, text, Schema.OPTIONAL_STRING_SCHEMA,
                    "x")));
    assertBytes(hex, onlyCommittedBinds().get(0));
  }

  @Test
  void twoChangesOfOneByteaKeyAreOneRowOfABatch() throws Exception {
    // Two rows with one key in the statement pgjdbc makes of a batch: Aurora DSQL refuses it.
    items("bytea", "text");
    List<SinkRecord> changes = new ArrayList<>();
    for (String text : List.of("old", "new")) {
      changes.add(
          change("mysql", "c", Schema.STRING_SCHEMA, "k", Schema.OPTIONAL_STRING_SCHEMA, text));
    }
    task().put(changes);
    assertEquals(Bind.plain("new"), onlyCommittedBinds().get(1));
  }

  @Test
  void textThatIsNoByteaIsDeadLetteredByNameAndTheOthersAreWritten() throws Exception {
    items("bigint", "bytea");
    SinkRecord bad = insertText("\\xsecret");
    task().put(List.of(insertText("a"), bad, insertText("b")));
    assertEquals(1, dlq.causes.size());
    String reason = dlq.causes.get(0).getMessage();
    assertTrue(reason.startsWith(ValueFit.REASON_PREFIX + "v' of type bytea: "), reason);
    assertTrue(!reason.contains("secret"), reason);
    assertEquals(1, dsql.committed.size()); // both have key 1: the later one is written
    assertBytes("62", dsql.committed.get(0).binds().get(1));
  }

  @Test
  void aDeleteByAKeyThatIsNoByteaIsDeadLetteredAndNeverSent() throws Exception {
    items("bytea", "text");
    task()
        .put(
            List.of(
                change(
                    "mysql", "d", Schema.STRING_SCHEMA, "\\xsecret", Schema.OPTIONAL_STRING_SCHEMA,
                    "x")));
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    SQLException cause = (SQLException) dlq.causes.get(0);
    assertEquals("22P02", cause.getSQLState());
    assertTrue(cause.getMessage().startsWith("Column id: "), cause::getMessage);
    assertTrue(!cause.getMessage().contains("secret"), cause::getMessage);
  }

  // --- A MySQL BINARY(16) held as a uuid -----------------------------------------------------------

  private static SinkRecord bytesKey(String connector, String op, String hex, String value) {
    return change(
        connector, op, Schema.BYTES_SCHEMA, HexFormat.of().parseHex(hex),
        Schema.OPTIONAL_STRING_SCHEMA, value);
  }

  @ParameterizedTest
  @CsvSource({
    "00112233445566778899aabbccddeeff,00112233-4455-6677-8899-aabbccddeeff",
    "00000000000000000000000000000000,00000000-0000-0000-0000-000000000000",
    "ffffffffffffffffffffffffffffffff,ffffffff-ffff-ffff-ffff-ffffffffffff",
    "20616161616161616161616161616100,20616161-6161-6161-6161-616161616100",
    "00000000000000000000000000000020,00000000-0000-0000-0000-000000000020",
  })
  void sixteenBytesForAUuidColumnAreThatUuid(String hex, String uuid) throws Exception {
    items("bigint", "uuid");
    byte[] bytes = HexFormat.of().parseHex(hex);
    task()
        .put(
            List.of(
                change(
                    "mysql", "c", Schema.INT64_SCHEMA, 1L, Schema.OPTIONAL_BYTES_SCHEMA, bytes)));
    assertEquals(Bind.plain(UUID.fromString(uuid)), onlyCommittedBinds().get(1));
    items("uuid", "text");
    for (String op : List.of("c", "u", "d")) { // a delete's key is that of the row it left
      dsql.committed.clear();
      task().put(List.of(bytesKey("mysql", op, hex, "x")));
      assertEquals(Bind.plain(UUID.fromString(uuid)), onlyCommittedBinds().get(0), op);
    }
  }

  @Test
  void aNullForAUuidColumnStaysNull() throws Exception {
    items("bigint", "uuid");
    task()
        .put(
            List.of(
                change(
                    "mysql", "c", Schema.INT64_SCHEMA, 1L, Schema.OPTIONAL_BYTES_SCHEMA, null)));
    assertNull(onlyCommittedBinds().get(1).value());
  }

  @Test
  void twoChangesOfOneSuchKeyAreOneRowOfABatch() throws Exception {
    items("uuid", "text");
    String hex = "00112233445566778899aabbccddeeff";
    task().put(List.of(bytesKey("mysql", "c", hex, "old"), bytesKey("mysql", "u", hex, "new")));
    assertEquals(Bind.plain("new"), onlyCommittedBinds().get(1));
  }

  @Test
  void bytesOfAnotherLengthAreDeadLetteredByNameAndTheOthersAreWritten() throws Exception {
    items("uuid", "text");
    String good = "00112233445566778899aabbccddeeff";
    task().put(List.of(bytesKey("mysql", "c", "736563726574", "x"), bytesKey("mysql", "c", good, "y")));
    assertEquals(1, dlq.causes.size());
    String reason = dlq.causes.get(0).getMessage();
    assertTrue(
        reason.startsWith(
            ValueFit.REASON_PREFIX + "id' of type uuid: a uuid holds exactly 16 bytes"),
        reason);
    assertTrue(!reason.contains("736563") && !reason.contains("secret"), reason);
    assertEquals(1, dsql.committed.size(), dsql.committed::toString);
    // Its row never reached the target: the delete is reported the same way, not sent as bytea.
    dlq.causes.clear();
    dsql.committed.clear();
    task().put(List.of(bytesKey("mysql", "d", "736563726574", "x")));
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    SQLException cause = (SQLException) dlq.causes.get(0);
    assertEquals("22P02", cause.getSQLState());
    assertTrue(cause.getMessage().startsWith("Column id: a uuid holds"), cause::getMessage);
  }

  @Test
  void bytesForAByteaColumnStayBytes() throws Exception {
    items("bytea", "text");
    task().put(List.of(bytesKey("mysql", "c", "00112233445566778899aabbccddeeff", "x")));
    assertBytes("00112233445566778899aabbccddeeff", onlyCommittedBinds().get(0));
  }

  // --- Numbers -------------------------------------------------------------------------------------

  private static SinkRecord insert(String connector, Schema schema, Object value) {
    return change(connector, "c", Schema.INT64_SCHEMA, 1L, schema, value);
  }

  @ParameterizedTest
  @CsvSource({
    "true, 123456.7, 123456.7", "true, 16777216, 16777216", "true, 1.0E-7, 0.0000001",
    "true, -0.1, -0.1", "false, 123456.7, 123456.7", "false, 0.1, 0.1", "false, 0, 0",
    "false, 1234567890123.456, 1234567890123.456", "false, 1.0E20, 100000000000000000000",
  })
  void aFloatForANumericColumnIsItsShortestDecimal(boolean single, String value, String text)
      throws Exception {
    // Bound as a float, 123456.7 became 123457: PostgreSQL's cast keeps 6 digits of a real.
    items("bigint", "numeric(38,8)");
    for (String connector : List.of("mysql", "postgresql")) {
      task()
          .put(
              List.of(
                  single
                      ? insert(connector, Schema.OPTIONAL_FLOAT32_SCHEMA, Float.valueOf(value))
                      : insert(connector, Schema.OPTIONAL_FLOAT64_SCHEMA, Double.valueOf(value))));
      assertEquals(Bind.untyped(text), onlyCommittedBinds().get(1));
      dsql.committed.clear();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"numeric(10,2)", "real", "double precision", "text", "character varying"})
  void aBitIsOneOrZeroInANumberOrTextColumn(String type) throws Exception {
    items("bigint", type);
    for (boolean bit : new boolean[] {true, false}) {
      task().put(List.of(insert("mysql", Schema.OPTIONAL_BOOLEAN_SCHEMA, bit)));
      task().put(List.of(insert("postgresql", typed(SchemaBuilder.bool(), "BIT"), bit)));
      assertTrue(dlq.causes.isEmpty(), dlq.causes::toString);
      for (DsqlSinkNetworkTypeBindTest.Executed row : dsql.committed) {
        assertEquals(Bind.plain(bit ? 1 : 0), row.binds().get(1));
      }
      assertEquals(2, dsql.committed.size());
      dsql.committed.clear();
    }
  }

  @Test
  void aPostgresBooleanIsOneOrZeroInANumericColumnAndAWordInText() throws Exception {
    items("bigint", "numeric(10,2)");
    task().put(List.of(insert("postgresql", typed(SchemaBuilder.bool(), "BOOL"), true)));
    assertEquals(Bind.plain(1), onlyCommittedBinds().get(1));
    for (Schema schema :
        List.of(Schema.OPTIONAL_BOOLEAN_SCHEMA, typed(SchemaBuilder.bool(), "BOOL"))) {
      dsql.committed.clear();
      items("bigint", "text");
      task().put(List.of(insert("postgresql", schema, true)));
      assertEquals(Bind.plain(true), onlyCommittedBinds().get(1)); // stored as 'true'
    }
  }

  private static Schema bits(int length) {
    return SchemaBuilder.bytes()
        .name(DebeziumTypeConverter.BITS_TYPE)
        .parameter("length", String.valueOf(length))
        .optional()
        .build();
  }

  @Test
  void aBitStringIsTheNumberItsBitsMeanInAnIntegerColumn() throws Exception {
    // Its digits were read as a decimal number: B'10101010' became 10101010.
    items("bigint", "bigint");
    byte[] bits = {(byte) 0xAA, 0x01}; // B'0000000110101010', the lowest byte first
    task().put(List.of(insert("postgresql", bits(16), bits)));
    assertEquals(Bind.plain(new BigDecimal(426)), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    items("bigint", "text"); // a bit string everywhere else
    task().put(List.of(insert("postgresql", bits(16), bits)));
    assertEquals(Bind.plain("0000000110101010"), onlyCommittedBinds().get(1));
  }

  // --- PostgreSQL types that the event names --------------------------------------------------------

  private static Schema typed(SchemaBuilder schema, String sourceType) {
    return schema.optional().parameter("__debezium.source.column.type", sourceType).build();
  }

  private static Schema hstore(String sourceType) {
    return typed(SchemaBuilder.string().name(DebeziumTypeConverter.JSON_TYPE), sourceType);
  }

  @ParameterizedTest
  @CsvSource({"text,HSTORE", "character varying,HSTORE", "text,\"EXT\".\"HSTORE\""})
  void anHstoreInACharacterColumnIsPostgresText(String type, String sourceType) throws Exception {
    items("bigint", type);
    task().put(List.of(insert("postgresql", hstore(sourceType), "{\"b\":null,\"a\":\"1\"}")));
    assertEquals(Bind.plain("\"a\"=>\"1\", \"b\"=>NULL"), onlyCommittedBinds().get(1));
  }

  @Test
  void anHstoreElsewhereAndAnUnnamedOneKeepTheirJson() throws Exception {
    String json = "{\"a\":\"1\"}";
    for (Map.Entry<String, Schema> column :
        Map.of(
                "jsonb", hstore("HSTORE"),
                "json", hstore("HSTORE"),
                "text", SchemaBuilder.string().name(DebeziumTypeConverter.JSON_TYPE).build(),
                "character varying", hstore("DHSTORE")) // a domain over it
            .entrySet()) {
      items("bigint", column.getKey());
      task().put(List.of(insert("postgresql", column.getValue(), json)));
      Object value = onlyCommittedBinds().get(1).value();
      assertEquals(json, ((org.postgresql.util.PGobject) value).getValue(), column.getKey());
      dsql.committed.clear();
    }
  }

  @Test
  void anHstoreThatCannotBeReadIsDeadLetteredWithNoValue() throws Exception {
    items("bigint", "text");
    task().put(List.of(insert("postgresql", hstore("HSTORE"), "{\"a\":\"\\u00zz secret")));
    assertTrue(dsql.committed.isEmpty());
    String reason = dlq.causes.get(0).getMessage();
    assertTrue(reason.contains("column 'v' (hstore)"), reason);
    assertTrue(!reason.contains("secret") && !reason.contains("00zz"), reason);
  }

  /** A change of a row keyed on a PostgreSQL column whose key schema does not name its type. */
  private static SinkRecord keyedOn(Schema type, String op, Object key) {
    Schema plain = new SchemaBuilder(type.type()).build();
    SinkRecord typed = change("postgresql", op, type, key, Schema.OPTIONAL_STRING_SCHEMA, "x");
    Schema schema = SchemaBuilder.struct().name("Key").field("id", plain).build();
    return new SinkRecord(
        typed.topic(), 0, schema, new Struct(schema).put("id", key), typed.valueSchema(),
        typed.value(), 0L);
  }

  @ParameterizedTest
  @CsvSource({"text", "character varying", "character"})
  void aJsonbKeyMadeTextIsItsText(String type) throws Exception {
    // FAILS WITHOUT THE FIX: the delete sent json, which has no comparison with text (42883).
    items(type, "text");
    Schema json = SchemaBuilder.string().name(DebeziumTypeConverter.JSON_TYPE).build();
    task().put(List.of(change("postgresql", "d", json, "{\"a\": 1.50}", json, "{}")));
    assertEquals(List.of(Bind.plain("{\"a\": 1.50}")), onlyCommittedBinds());
  }

  @ParameterizedTest
  @CsvSource({"text", "character varying"})
  void aCharKeyMadeTextHasNoPadding(String type) throws Exception {
    // Full Load reads a char(n) without its padding, so an update added a second row and a delete
    // matched none.
    items(type, "text");
    Schema bpchar = typed(SchemaBuilder.string(), "BPCHAR");
    for (String op : List.of("c", "u", "d")) {
      task().put(List.of(keyedOn(bpchar, op, "ab c      ")));
      assertEquals(Bind.plain("ab c"), onlyCommittedBinds().get(0), op);
      dsql.committed.clear();
    }
  }

  @Test
  void aCharOrVarcharColumnKeepsItsSpaces() throws Exception {
    items("bigint", "character");
    task()
        .put(List.of(insert("postgresql", typed(SchemaBuilder.string(), "BPCHAR"), "ab   ")));
    assertEquals(Bind.plain("ab   "), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    items("bigint", "bytea"); // its padding is bytes, which Full Load writes too
    task().put(List.of(insert("postgresql", typed(SchemaBuilder.string(), "BPCHAR"), "ab ")));
    assertBytes("616220", onlyCommittedBinds().get(1));
    items("bigint", "text");
    for (Schema other :
        List.of(Schema.OPTIONAL_STRING_SCHEMA, typed(SchemaBuilder.string(), "VARCHAR"))) {
      dsql.committed.clear();
      task().put(List.of(insert("postgresql", other, "ab   ")));
      assertEquals(Bind.plain("ab   "), onlyCommittedBinds().get(1));
    }
  }

  @Test
  void theTypeOfAColumnNamedOutsideAsciiIsFound() throws Exception {
    Map<String, String> cols = new LinkedHashMap<>();
    cols.put("id", "bigint");
    cols.put("é", "text");
    dsql.columns.put("shop.items", cols);
    Schema bpchar = typed(SchemaBuilder.string(), "BPCHAR");
    // "é" as Debezium reads it from a pgoutput message.
    SinkRecord sent =
        change("postgresql", "c", Schema.INT64_SCHEMA, 1L, bpchar, "ab   ", "\uFFC3\uFFA9");
    task().put(List.of(sent));
    assertEquals(Bind.plain("ab"), onlyCommittedBinds().get(1));
  }

  @Test
  void aBitKeyMadeTextIsItsDigit() throws Exception {
    items("text", "text");
    for (String op : List.of("u", "d")) {
      task().put(List.of(keyedOn(typed(SchemaBuilder.bool(), "BIT"), op, true)));
      Object key = onlyCommittedBinds().get(0).value();
      assertEquals("1", String.valueOf(key), op);
      dsql.committed.clear();
    }
  }

  // --- PostgreSQL values in the source plugin's own form --------------------------------------------

  private static final Schema DIGITS =
      SchemaBuilder.string().name(DebeziumTypeConverter.BITS_TYPE).optional().build();

  private static final Schema OWN_SCALE =
      SchemaBuilder.struct()
          .name(DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL)
          .field("scale", Schema.INT32_SCHEMA)
          .field("value", Schema.OPTIONAL_BYTES_SCHEMA)
          .field("text", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();

  private static final String PLACEHOLDER = DebeziumEvents.TOAST_UNAVAILABLE_PLACEHOLDER;

  private static Struct number(String digits) {
    BigDecimal number = new BigDecimal(digits);
    return new Struct(OWN_SCALE)
        .put("scale", number.scale())
        .put("value", number.unscaledValue().toByteArray());
  }

  private static Struct noNumber(String text) {
    return new Struct(OWN_SCALE).put("scale", 0).put("text", text);
  }

  @ParameterizedTest
  @CsvSource({"text,''", "text,00101", "character varying,0", "text,1"})
  void aBitVaryingSentAsDigitsIsThoseDigits(String type, String digits) throws Exception {
    items("bigint", type);
    task().put(List.of(insert("postgresql", DIGITS, digits)));
    assertEquals(Bind.plain(digits), onlyCommittedBinds().get(1));
  }

  @Test
  void aBitVaryingKeySentAsDigitsIsFound() throws Exception {
    items("text", "text");
    for (String op : List.of("c", "u", "d")) {
      task()
          .put(List.of(change("postgresql", op, DIGITS, "00101", Schema.STRING_SCHEMA, "x")));
      assertEquals(Bind.plain("00101"), onlyCommittedBinds().get(0), op);
      dsql.committed.clear();
    }
  }

  @Test
  void aBitVaryingSentAsDigitsIsItsNumberInAnIntegerColumn() throws Exception {
    items("bigint", "bigint");
    task().put(List.of(insert("postgresql", DIGITS, "0110")));
    assertEquals(Bind.plain(new BigDecimal(6)), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    // B'' is no number. The task goes on, and Aurora DSQL refuses the text, as Full Load's.
    task().put(List.of(insert("postgresql", DIGITS, "")));
    assertEquals(Bind.untyped(""), onlyCommittedBinds().get(1));
  }

  @Test
  void aValueTheSourcePluginCouldNotReadIsDeadLetteredWithNoValue() throws Exception {
    items("bigint", "text");
    for (SinkRecord bad :
        List.of(
            insert("postgresql", DIGITS, "secret"),
            insert("postgresql", OWN_SCALE, noNumber("secret")))) {
      dlq.causes.clear();
      task().put(List.of(bad));
      assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
      String reason = dlq.causes.get(0).getMessage();
      assertTrue(reason.contains("'v'") && reason.contains("could not read"), reason);
      assertTrue(!reason.contains("secret"), reason);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"1.50", "0.000", "-12", "100", "123456789012345678901234567890.10"})
  void aNumericKeepsItsOwnScaleInAText(String digits) throws Exception {
    items("text", "text");
    for (String op : List.of("c", "u", "d")) {
      task()
          .put(
              List.of(
                  change("postgresql", op, OWN_SCALE, number(digits), OWN_SCALE, number(digits))));
      for (Bind bind : onlyCommittedBinds()) {
        Object value = bind.value();
        assertEquals(
            digits, value instanceof String s ? s : DebeziumTypeConverter.keyText(value), op);
      }
      dsql.committed.clear();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"NaN", "Infinity", "-Infinity"})
  void aNumericThatIsNoNumberIsItsWord(String word) throws Exception {
    items("text", "text");
    for (String op : List.of("c", "u", "d")) {
      task()
          .put(
              List.of(
                  change("postgresql", op, OWN_SCALE, noNumber(word), OWN_SCALE, noNumber(word))));
      for (Bind bind : onlyCommittedBinds()) {
        Object value = bind.value();
        assertEquals(
            word, value instanceof String s ? s : DebeziumTypeConverter.keyText(value), op);
      }
      dsql.committed.clear();
    }
    items("bigint", "numeric"); // Aurora DSQL parses it, or refuses it by name
    task().put(List.of(insert("postgresql", OWN_SCALE, noNumber(word))));
    assertEquals(
        word,
        ((org.postgresql.util.PGobject) onlyCommittedBinds().get(1).value()).getValue());
  }

  @Test
  void anUnchangedLargeValueInTheSourcePluginsFormIsLeftAsItIs() throws Exception {
    items("bigint", "text");
    String object = "{\"" + PLACEHOLDER + "\":\"" + PLACEHOLDER + "\"}";
    for (SinkRecord unchanged :
        List.of(
            change("postgresql", "u", Schema.INT64_SCHEMA, 1L, DIGITS, object),
            change(
                "postgresql", "u", Schema.INT64_SCHEMA, 1L, OWN_SCALE, noNumber(PLACEHOLDER)))) {
      task().put(List.of(unchanged));
      assertEquals(List.of(Bind.plain(1L)), onlyCommittedBinds());
      dsql.committed.clear();
    }
  }

  @Test
  void aDomainNamedByItsBaseTypeIsWrittenAsThatType() throws Exception {
    items("bigint", "text");
    task().put(List.of(insert("postgresql", typed(SchemaBuilder.bool(), "BIT"), true)));
    assertEquals(Bind.plain(1), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    task().put(List.of(insert("postgresql", typed(SchemaBuilder.string(), "BPCHAR"), "ab  ")));
    assertEquals(Bind.plain("ab"), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    task()
        .put(List.of(insert("postgresql", typed(SchemaBuilder.string(), "INET"), "10.0.0.1")));
    assertEquals(Bind.plain("10.0.0.1/32"), onlyCommittedBinds().get(1));
  }

  // --- MySQL's own text ----------------------------------------------------------------------------

  @Test
  void aMysqlLabelAndDocumentAreMysqlsOwnText() throws Exception {
    items("text", "text");
    Schema label = SchemaBuilder.string().name("io.debezium.data.Enum").build();
    for (String op : List.of("c", "u", "d")) {
      task().put(List.of(change("mysql", op, label, "a\\,b", label, "c\\\\d")));
      List<Bind> binds = onlyCommittedBinds();
      assertEquals(Bind.plain("a,b"), binds.get(0), op);
      if (binds.size() > 1) {
        assertEquals(Bind.plain("c\\d"), binds.get(1), op);
      }
      dsql.committed.clear();
    }
    Schema set = SchemaBuilder.string().name("io.debezium.data.EnumSet").build();
    task().put(List.of(change("mysql", "c", label, "k", set, "a\\\\b,c")));
    assertEquals(Bind.plain("a\\b,c"), onlyCommittedBinds().get(1));
    dsql.committed.clear();
    Schema json = SchemaBuilder.string().name(DebeziumTypeConverter.JSON_TYPE).build();
    String exact = new BigDecimal(0.0005).toPlainString();
    task().put(List.of(change("mysql", "c", label, "k", json, "{\"a\":" + exact + ",\"b\":[1,2]}")));
    assertEquals(
        "{\"a\": 0.0005, \"b\": [1, 2]}",
        ((org.postgresql.util.PGobject) onlyCommittedBinds().get(1).value()).getValue());
  }

  @Test
  void aPostgresLabelOrDocumentAndASnapshotRowAreAsTheyArrive() throws Exception {
    items("text", "text");
    Schema label = SchemaBuilder.string().name("io.debezium.data.Enum").build();
    task().put(List.of(change("postgresql", "c", label, "a\\,b", label, "c\\\\d")));
    assertEquals(List.of(Bind.plain("a\\,b"), Bind.plain("c\\\\d")), onlyCommittedBinds());
    dsql.committed.clear();
    // A row Debezium reads with a query holds the label itself.
    task().put(List.of(change("mysql", "r", label, "a\\b", label, "c")));
    assertEquals(List.of(Bind.plain("a\\b"), Bind.plain("c")), onlyCommittedBinds());
    dsql.committed.clear();
    Schema json = SchemaBuilder.string().name(DebeziumTypeConverter.JSON_TYPE).build();
    task().put(List.of(change("postgresql", "c", label, "k", json, "{\"a\":0.10}")));
    assertEquals(
        "{\"a\":0.10}",
        ((org.postgresql.util.PGobject) onlyCommittedBinds().get(1).value()).getValue());
  }

  // --- A PostgreSQL interval in a time column -----------------------------------------------------

  private static SinkRecord interval(String connector, String iso) {
    return insert(
        connector,
        SchemaBuilder.string().name(DebeziumTypeConverter.INTERVAL_TYPE).optional().build(),
        iso);
  }

  @ParameterizedTest
  @CsvSource({
    "P0Y0M0DT2H3M4.5S,02:03:04.5",
    "P0Y0M0DT0H0M0S,00:00:00",
    "P0Y0M0DT23H59M59.999999S,23:59:59.999999",
    "P0Y0M0DT24H0M0S,24:00:00",
  })
  void anIntervalWithinADayIsThatTimeInATimeColumn(String iso, String text) throws Exception {
    // As Full Load stores it: PostgreSQL's time input reads the interval's text.
    items("bigint", "time without time zone");
    task().put(List.of(interval("postgresql", iso)));
    assertEquals(text, DebeziumTypeConverter.keyText(onlyCommittedBinds().get(1).value()));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "P0Y0M1DT2H3M4S", "P0Y1M0DT0H0M0S", "P1Y0M0DT0H0M0S", "P0Y0M0DT-1H0M0S",
        "P0Y0M0DT0H0M-0.4S", "P0Y0M0DT24H0M0.000001S", "P0Y0M0DT2562047788H0M54.775807S",
      })
  void anyOtherIntervalIsDeadLetteredByName(String iso) throws Exception {
    // PostgreSQL's time input refuses its text, so Full Load quarantines the row too.
    items("bigint", "time without time zone");
    task().put(List.of(interval("postgresql", iso)));
    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    String reason = dlq.causes.get(0).getMessage();
    assertTrue(reason.contains("'v' of type time: a time outside 00:00:00..24:00:00"), reason);
  }

  @Test
  void anIntervalInAnIntervalColumnStaysOne() throws Exception {
    items("bigint", "interval");
    task().put(List.of(interval("postgresql", "P0Y0M0DT2H3M4.5S")));
    PGobject bound = (PGobject) onlyCommittedBinds().get(1).value();
    assertEquals("interval P0Y0M0DT2H3M4.5S", bound.getType() + " " + bound.getValue());
  }
}
