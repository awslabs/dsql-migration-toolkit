// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * A PostgreSQL inet value held as text (plugin v60).
 *
 * Full Load writes an inet column into a text column with PostgreSQL's cast, which spells a
 * single host with its netmask (192.0.2.1/32). Debezium sends the type's output form, without
 * it (192.0.2.1), so with such a primary key an update inserted a second row and a delete
 * removed none. The CDC stack's PostgreSQL source now sends the column's source type
 * (datatype.propagate.source.type), as a parameter of the row schema and not of the key
 * schema, and the sink adds the netmask to that column's values, the key's included.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DebeziumEventsInetTest {

  private static final Schema INET = typed("INET");

  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .name("Source")
          .field("connector", Schema.STRING_SCHEMA)
          .field("db", Schema.STRING_SCHEMA)
          .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
          .field("table", Schema.STRING_SCHEMA)
          .build();
  private static final Schema KEY =
      SchemaBuilder.struct().name("Key").field("ip", Schema.STRING_SCHEMA).build();

  /** An optional string column with the source type parameter Debezium adds. */
  private static Schema typed(String sourceType) {
    return SchemaBuilder.string()
        .optional()
        .parameter("__debezium.source.column.type", sourceType)
        .build();
  }

  private static Schema row(Schema ip) {
    return SchemaBuilder.struct()
        .name("Row")
        .field("ip", ip)
        .field("note", Schema.OPTIONAL_STRING_SCHEMA)
        .optional()
        .build();
  }

  private static Schema envelope(Schema row) {
    return SchemaBuilder.struct()
        .name("Envelope")
        .field("op", Schema.STRING_SCHEMA)
        .field("before", row)
        .field("after", row)
        .field("source", SOURCE)
        .build();
  }

  private static SinkRecord record(String connector, Schema ipType, String op, String ip) {
    Schema row = row(ipType);
    Struct image = new Struct(row).put("ip", ip).put("note", "n");
    Struct value =
        new Struct(envelope(row))
            .put("op", op)
            .put(op.equals("d") ? "before" : "after", image)
            .put(
                "source",
                new Struct(SOURCE)
                    .put("connector", connector)
                    .put("db", "app")
                    .put("schema", "app")
                    .put("table", "hosts"));
    return new SinkRecord(
        "dsqlcdc.app.hosts", 0, KEY, new Struct(KEY).put("ip", ip), value.schema(), value, 0L);
  }

  @ParameterizedTest
  @CsvSource({
    "192.0.2.1, 192.0.2.1/32", // one IPv4 host
    "2001:db8::1, 2001:db8::1/128", // one IPv6 host
    "::ffff:192.0.2.1, ::ffff:192.0.2.1/128", // an IPv4-mapped one is IPv6
    "10.1.2.3/24, 10.1.2.3/24", // a netmask Debezium sends is kept
    "10.0.0.0/8, 10.0.0.0/8",
    "2001:db8::/32, 2001:db8::/32",
  })
  void anInetValueAndKeyGetTheNetmaskFullLoadWrites(String sent, String written) {
    ChangeEvent upsert = DebeziumEvents.parse(record("postgresql", INET, "u", sent));
    assertEquals(List.of(written, "n"), upsert.values());
    assertEquals(List.of(written), upsert.pkValues());
    // A delete's only value is its key, whose schema carries no source type.
    ChangeEvent delete = DebeziumEvents.parse(record("postgresql", INET, "d", sent));
    assertTrue(delete.isDelete());
    assertEquals(List.of(written), delete.pkValues());
  }

  @Test
  void aRowStoredWithoutItsNetmaskIsNotFound() {
    // The documented limit: a row an older plugin's CDC, or another tool, wrote as 192.0.2.1
    // is addressed as 192.0.2.1/32, so its table is reloaded before CDC runs on this plugin.
    ChangeEvent delete = DebeziumEvents.parse(record("postgresql", INET, "d", "192.0.2.1"));
    assertEquals(List.of("192.0.2.1/32"), delete.pkValues());
  }

  @Test
  void everyOtherColumnIsBoundAsItArrives() {
    // No source type: infrastructure deployed before this plugin, or any other column type.
    // Another type's name (a domain over inet, an array) is not inet either.
    for (Schema type : List.of(
        Schema.OPTIONAL_STRING_SCHEMA, typed("CIDR"), typed("\"APP\".\"IPDOM\""), typed("_INET"))) {
      ChangeEvent event = DebeziumEvents.parse(record("postgresql", type, "u", "192.0.2.1"));
      assertEquals(List.of("192.0.2.1", "n"), event.values());
      assertEquals(List.of("192.0.2.1"), event.pkValues());
    }
    // MySQL has no inet: nothing is added there, whatever the schema says.
    ChangeEvent mysql = DebeziumEvents.parse(record("mysql", INET, "u", "192.0.2.1"));
    assertEquals(List.of("192.0.2.1", "n"), mysql.values());
    assertEquals(List.of("192.0.2.1"), mysql.pkValues());
  }

  @Test
  void aNullInetColumnStaysNull() {
    Schema row =
        SchemaBuilder.struct()
            .name("Row")
            .field("id", Schema.INT64_SCHEMA)
            .field("seen", INET)
            .optional()
            .build();
    Schema key = SchemaBuilder.struct().name("Key").field("id", Schema.INT64_SCHEMA).build();
    Struct value =
        new Struct(envelope(row))
            .put("op", "c")
            .put("after", new Struct(row).put("id", 1L))
            .put(
                "source",
                new Struct(SOURCE)
                    .put("connector", "postgresql")
                    .put("db", "app")
                    .put("schema", "app")
                    .put("table", "hosts"));
    ChangeEvent event =
        DebeziumEvents.parse(
            new SinkRecord(
                "dsqlcdc.app.hosts", 0, key, new Struct(key).put("id", 1L), value.schema(), value,
                0L));
    assertEquals(Arrays.asList(1L, null), event.values());
  }

  @Test
  void aReKeyedTableSpellsBothItsKeysTheSameWay() {
    // Aurora DSQL primary key (note, ip), source key (ip): the statement's key and the source
    // key it looks a moved row up by both carry the netmask.
    ChangeEvent event =
        DebeziumEvents.parse(
            record("postgresql", INET, "u", "192.0.2.1"),
            Map.of("app.hosts", List.of("note", "ip")));
    assertEquals(List.of("n", "192.0.2.1/32"), event.pkValues());
    assertEquals(List.of("192.0.2.1/32"), event.sourceKeyValues());
  }
}
