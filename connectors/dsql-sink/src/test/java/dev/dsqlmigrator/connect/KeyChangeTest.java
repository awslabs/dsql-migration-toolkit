// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * The other key of a primary-key change, read from the header that Debezium writes and that
 * Connect's own header converter hands over.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Random;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.storage.SimpleHeaderConverter;
import org.junit.jupiter.api.Test;

class KeyChangeTest {

  private static final SimpleHeaderConverter CONNECT = new SimpleHeaderConverter();

  private static final Schema MICROS =
      SchemaBuilder.int64().name(DebeziumTypeConverter.MICRO_TIMESTAMP).build();
  private static final Schema ZONED =
      SchemaBuilder.string().name(DebeziumTypeConverter.ZONED_TIMESTAMP).build();
  private static final Schema NUMBER =
      SchemaBuilder.struct()
          .name(DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL)
          .field("scale", Schema.INT32_SCHEMA)
          .field("value", Schema.BYTES_SCHEMA)
          .build();
  private static final Schema OWN_SCALE =
      SchemaBuilder.struct()
          .name(DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL)
          .field("scale", Schema.INT32_SCHEMA)
          .field("value", Schema.OPTIONAL_BYTES_SCHEMA)
          .field("text", Schema.OPTIONAL_STRING_SCHEMA)
          .build();

  /** {@code record} with {@code other} in the header {@code name}, as the sink receives it. */
  static SinkRecord named(SinkRecord record, String name, Struct other) {
    byte[] sent = CONNECT.fromConnectHeader(record.topic(), name, other.schema(), other);
    SchemaAndValue received = CONNECT.toConnectHeader(record.topic(), name, sent);
    return record.newRecord(
        record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
        record.valueSchema(), record.value(), record.timestamp(),
        new ConnectHeaders().add(name, received));
  }

  /** What is read of {@code key}, the same from either header. */
  private static List<Struct> read(Struct key) {
    SinkRecord change = new SinkRecord("t", 0, key.schema(), key, null, null, 0L);
    List<Struct> read = KeyChange.otherKey(named(change, KeyChange.NEW_KEY, key));
    assertEquals(read, KeyChange.otherKey(named(change, KeyChange.OLD_KEY, key)));
    return read;
  }

  private static Struct key(Object... schemasAndValues) {
    SchemaBuilder schema = SchemaBuilder.struct().name("Key");
    for (int i = 0; i < schemasAndValues.length; i += 2) {
      schema.field("c" + i, (Schema) schemasAndValues[i]);
    }
    Struct key = new Struct(schema.build());
    for (int i = 0; i < schemasAndValues.length; i += 2) {
      key.put("c" + i, schemasAndValues[i + 1]);
    }
    return key;
  }

  private static Struct number(Schema schema, String unscaled, int scale) {
    return new Struct(schema)
        .put("scale", scale)
        .put("value", new BigInteger(unscaled).toByteArray());
  }

  @Test
  void aKeyThatComesThroughIsRead() {
    for (Struct key :
        List.of(
            key(MICROS, 1704635107654321L),
            key(MICROS, -1L),
            key(MICROS, 5L), // Connect reads a small number as a byte
            key(Schema.INT32_SCHEMA, 1, MICROS, 1704635107654321L),
            key(Schema.INT16_SCHEMA, (short) 1, Schema.INT8_SCHEMA, (byte) 2, MICROS, 3L),
            key(ZONED, "2024-01-07T13:45:07.654321Z"),
            key(ZONED, "2024-01-07T13:45:07.654Z"), // Connect reads this one as a date
            key(ZONED, "2024-01-07T13:45:07Z"),
            key(ZONED, "infinity"),
            key(Schema.INT32_SCHEMA, 1, ZONED, "2024-01-07T13:45:07.654321Z"),
            key(Schema.STRING_SCHEMA, "a b ", MICROS, 1704635107654321L),
            key(Schema.STRING_SCHEMA, "0189f7ea-ae2c-7809-8aeb-b819cf5e9e7f", MICROS, 1L),
            key(NUMBER, number(NUMBER, "1234567890123456789", 7)),
            key(Schema.INT32_SCHEMA, 1, NUMBER, number(NUMBER, "-15", -2)),
            key(OWN_SCALE, number(OWN_SCALE, "150", 2)),
            key(Schema.BOOLEAN_SCHEMA, true, MICROS, 1L),
            key(Schema.BYTES_SCHEMA, new byte[] {1, (byte) 0xab, 3, 4}, MICROS, 1L),
            key(Schema.BYTES_SCHEMA, new byte[] {}, MICROS, 1L),
            key(Decimal.schema(0), new BigDecimal("12345678901234567890"), MICROS, 1L),
            key(Decimal.schema(2), new BigDecimal("12.00"), MICROS, 1704635107654321L),
            key(Schema.STRING_SCHEMA, "urn:sensor:1", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "Doe, Jane {b}c ", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "10:11:12", MICROS, 1L),
            key(Schema.FLOAT64_SCHEMA, 3.0, MICROS, 1704635107654321L),
            key(Schema.FLOAT32_SCHEMA, 1.1f),
            // Cut to a float, but only one number of the column is as near as that.
            key(Decimal.schema(2), new BigDecimal("12.50"), Schema.INT32_SCHEMA, -7),
            key(Decimal.schema(2), new BigDecimal("-0.10"), NUMBER, number(NUMBER, "15", 1)))) {
      assertEquals(List.of(key, key), read(key));
    }
  }

  @Test
  void aNumberThatIsCutToAFloatLiesBetweenTwo() {
    for (Struct key :
        List.of(
            key(Schema.FLOAT64_SCHEMA, 1.23456789d),
            key(Schema.FLOAT64_SCHEMA, -0.10000000000000002d),
            key(Schema.FLOAT64_SCHEMA, 1.0E-20d),
            key(Schema.FLOAT64_SCHEMA, 1.0E20d),
            key(Decimal.schema(2), new BigDecimal("12345678.91")),
            key(Decimal.schema(2), new BigDecimal("12.50"), MICROS, 1704635107654321L),
            key(Decimal.schema(2), new BigDecimal("12.50"), MICROS, -1704635107654321L))) {
      List<Struct> read = read(key);
      boolean exact = true;
      for (Field field : key.schema().fields()) {
        BigDecimal sent = new BigDecimal(key.get(field).toString());
        BigDecimal least = new BigDecimal(read.get(0).get(field).toString());
        BigDecimal greatest = new BigDecimal(read.get(1).get(field).toString());
        assertTrue(least.compareTo(sent) <= 0 && sent.compareTo(greatest) <= 0, read::toString);
        exact &= least.compareTo(greatest) == 0;
      }
      assertTrue(!exact, read::toString);
    }
  }

  @Test
  void aKeyThatDoesNotComeThroughIsNotRead() {
    for (Struct key :
        List.of(
            key(Schema.FLOAT64_SCHEMA, 1.0E300d),
            key(Schema.FLOAT64_SCHEMA, Double.NaN),
            key(Schema.STRING_SCHEMA, "a:: b", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "a: :b", MICROS, 1L), // arrives as a::b
            key(Schema.STRING_SCHEMA, "[1] ", MICROS, 1L), // arrives as [1]
            key(Schema.STRING_SCHEMA, "1965-03-07T21:36:39.748Z", MICROS, 1704635107654321L),
            key(ZONED, "1547-03-07T21:36:39.748Z"),
            key(Schema.STRING_SCHEMA, "", MICROS, 1L),
            key(Schema.STRING_SCHEMA, " ", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "2024-01-07", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "a\"b", MICROS, 1L),
            key(Schema.STRING_SCHEMA, "a\\b", MICROS, 1L),
            key(OWN_SCALE, new Struct(OWN_SCALE).put("scale", 0).put("text", "NaN")))) {
      assertNull(read(key), key::toString);
    }
    Struct key = key(MICROS, 1L);
    assertNull(KeyChange.otherKey(new SinkRecord("t", 0, key.schema(), key, null, null, 0L)));
    assertNull(KeyChange.otherKey(new SinkRecord("t", 0, null, null, null, null, 0L)));
  }

  @Test
  void whatIsReadIsWhatWasSent() {
    Random random = new Random(1);
    String characters = "ab 0129-+.:,{}[]\"\\TZ\u00e9\t";
    int read = 0;
    for (int i = 0; i < 20_000; i++) {
      StringBuilder text = new StringBuilder();
      for (int n = random.nextInt(6); n > 0; n--) {
        text.append(characters.charAt(random.nextInt(characters.length())));
      }
      long number = random.nextLong() >> random.nextInt(64);
      Struct sent =
          random.nextBoolean()
              ? key(Schema.STRING_SCHEMA, text.toString(), MICROS, number)
              : key(
                  Schema.INT64_SCHEMA, number, Schema.STRING_SCHEMA, text.toString(), NUMBER,
                  number(NUMBER, String.valueOf(number), random.nextInt(9)));
      List<Struct> received = read(sent);
      if (received != null) {
        read++;
        assertEquals(List.of(sent, sent), received);
      }
    }
    assertTrue(read > 1_000, "read: " + read);
  }
}
