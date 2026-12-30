// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 * Reads the new key that Debezium names on the delete of a primary-key change: pure, unit-tested.
 */
package dev.dsqlmigrator.connect;

import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Values;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;

/**
 * The new key of a primary-key change. Debezium sends such a change as a delete of the old key and
 * an insert of the new one, and names the new key in a header of the delete.
 *
 * <p>Connect hands the header over without the key's schema, and not every value comes through as
 * it was sent: a decimal is cut to a float, text that looks like a date becomes one. So a key is
 * read only when each of its columns is one that comes through: a whole number, a date or time, a
 * numeric without a precision, or text without a quote, backslash, comma, colon or bracket.
 */
final class NewKey {

  static final String HEADER = "__debezium.newkey";

  private static final String WHOLE_NUMBER = "\"?(-?\\d+)\"?";
  private static final String INSTANT = "\"?([^\"\\\\,{}\\[\\]]+)\"?";
  private static final String TEXT = "\"([^\"\\\\:,{}\\[\\]]+)\"";
  private static final String NUMERIC =
      "\\{\"scale\":(-?\\d+),\"value\":\"([^\"]+)\"(?:,\"text\":null)?\\}";

  private NewKey() {}

  /** The key that {@code record}'s header names, or {@code null} for none that can be read. */
  static Struct of(SinkRecord record) {
    Header header = record.headers().lastWithName(HEADER);
    Schema schema = record.keySchema();
    if (header == null || schema == null || schema.type() != Schema.Type.STRUCT) {
      return null;
    }
    StringBuilder pattern = new StringBuilder();
    for (Field field : schema.fields()) {
      String value = pattern(field.schema());
      if (value == null) {
        return null;
      }
      pattern
          .append(pattern.isEmpty() ? "\\{\"" : ",\"")
          .append(Pattern.quote(field.name()))
          .append("\":")
          .append(value);
    }
    try {
      Matcher sent =
          Pattern.compile(pattern.append("\\}").toString())
              .matcher(Values.convertToString(header.schema(), header.value()));
      if (!sent.matches()) {
        return null;
      }
      Struct key = new Struct(schema);
      int group = 1;
      for (Field field : schema.fields()) {
        key.put(field, value(field.schema(), sent, group));
        group += isNumeric(field.schema()) ? 2 : 1;
      }
      return key;
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static boolean isNumeric(Schema schema) {
    return DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL.equals(schema.name());
  }

  private static String pattern(Schema schema) {
    return switch (schema.type()) {
      case INT8, INT16, INT32, INT64 -> WHOLE_NUMBER;
      case STRING ->
          DebeziumTypeConverter.ZONED_TIMESTAMP.equals(schema.name()) ? INSTANT : TEXT;
      case STRUCT -> isNumeric(schema) ? NUMERIC : null;
      default -> null;
    };
  }

  private static Object value(Schema schema, Matcher sent, int group) {
    String text = sent.group(group);
    return switch (schema.type()) {
      case INT8 -> Byte.valueOf(text);
      case INT16 -> Short.valueOf(text);
      case INT32 -> Integer.valueOf(text);
      case INT64 -> Long.valueOf(text);
      case STRUCT ->
          new Struct(schema)
              .put("scale", Integer.valueOf(text))
              .put("value", Base64.getDecoder().decode(sent.group(group + 1)));
      default -> text;
    };
  }
}
