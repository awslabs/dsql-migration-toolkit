// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * PostgreSQL column names with a character outside ASCII (plugin v62).
 *
 * Debezium 2.7.4 reads a column name of a pgoutput message byte by byte into chars, each with its
 * sign (0xEC becomes U+FFEC), so every statement for such a table named a column that Aurora DSQL
 * does not have.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DebeziumEventsColumnNameTest {

  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .field("connector", Schema.STRING_SCHEMA)
          .field("db", Schema.STRING_SCHEMA)
          .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
          .field("table", Schema.STRING_SCHEMA)
          .build();
  private static final Schema KEY =
      SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();

  /** {@code name} as Debezium's pgoutput decoder reads it. */
  private static String received(String name) {
    StringBuilder out = new StringBuilder();
    for (byte b : name.getBytes(StandardCharsets.UTF_8)) {
      out.append((char) b);
    }
    return out.toString();
  }

  private static SinkRecord record(String connector, String op, String column, String value) {
    Schema row =
        SchemaBuilder.struct()
            .field("id", Schema.INT32_SCHEMA)
            .field(column, Schema.OPTIONAL_STRING_SCHEMA)
            .optional()
            .build();
    Schema envelope =
        SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA)
            .field("before", row)
            .field("after", row)
            .field("source", SOURCE)
            .build();
    Struct source =
        new Struct(SOURCE)
            .put("connector", connector)
            .put("db", "app")
            .put("schema", "app")
            .put("table", "items");
    Struct change =
        new Struct(envelope)
            .put("op", op)
            .put(op.equals("d") ? "before" : "after", new Struct(row).put("id", 7).put(column, value))
            .put("source", source);
    return new SinkRecord(
        "dsqlcdc.app.items", 0, KEY, new Struct(KEY).put("id", 7), envelope, change, 0L);
  }

  private static List<String> columns(String connector, String column) {
    return DebeziumEvents.parse(record(connector, "c", column, "x")).columns();
  }

  @ParameterizedTest
  @ValueSource(strings = {"이름", "日付", "ré_1", "ｱﾀ", "x😀", "Größe"})
  void aPostgresNameIsReadFromItsBytes(String name) {
    ChangeEvent event = DebeziumEvents.parse(record("postgresql", "u", received(name), "x"));
    assertEquals(List.of("id", name), event.columns());
    assertEquals(List.of(7, "x"), event.values());
    Schema row = SchemaBuilder.struct().field(received(name), Schema.STRING_SCHEMA).build();
    assertEquals(received(name), DebeziumEvents.fieldOf(row, name).name());
  }

  @Test
  void everyOtherNameStaysAsItArrives() {
    assertEquals(List.of("id", "plain"), columns("postgresql", "plain"));
    assertEquals(List.of("id", "이름"), columns("postgresql", "이름")); // read as it should be
    String notUtf8 = "a" + (char) (byte) 0xEC; // half a character
    assertEquals(List.of("id", notUtf8), columns("postgresql", notUtf8));
    assertEquals(List.of("id", received("이름")), columns("mysql", received("이름")));
    Schema row = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
    assertNull(DebeziumEvents.fieldOf(row, "이름"));
    assertNull(DebeziumEvents.fieldOf(row, "v"));
  }

  @Test
  void aRekeyedTableFindsItsLeadingColumn() {
    Map<String, List<String>> keys = Map.of("app.items", List.of("지역", "id"));
    ChangeEvent insert =
        DebeziumEvents.parse(record("postgresql", "c", received("지역"), "x"), keys);
    assertEquals(List.of("x", 7), insert.pkValues());
    ChangeEvent delete =
        DebeziumEvents.parse(record("postgresql", "d", received("지역"), "x"), keys);
    assertEquals(List.of("지역", "id"), delete.pkColumns());
    assertEquals(List.of("x", 7), delete.pkValues());
  }
}
