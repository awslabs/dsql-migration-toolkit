// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 * Reads the other key that Debezium names on each event of a primary-key change: pure, unit-tested.
 */
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Base64;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Values;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;

/**
 * A primary-key change. Debezium sends it as a delete of the old key, with the new one in a header,
 * and an insert of the new key, with the old one in a header.
 *
 * <p>Connect hands the header over without the key's schema, and not every value comes through as
 * it was sent. A decimal with a fraction is cut to a float, and so is every number beside it: such
 * a number is known only to lie between two. Text loses the spaces that stand alone between two
 * delimiters, such as colons, commas, brackets and its own quotes: a key with text that can have
 * lost some is not read.
 */
final class KeyChange {

  static final String NEW_KEY = "__debezium.newkey";
  static final String OLD_KEY = "__debezium.oldkey";

  private static final String NUMBER = "\"?(-?\\d+(?:\\.\\d+(?:E-?\\d+)?)?)\"?";
  private static final String BOOLEAN = "(true|false)";
  private static final String BASE64 = "\"([A-Za-z0-9+/]*={0,2})\"";
  // With its date: Connect drops it from some.
  private static final String INSTANT =
      "\"?([^\"\\\\,{}\\[\\]T]+T[^\"\\\\,{}\\[\\]]+|-?infinity)\"?";
  private static final String DELIMITERS = ":,{}\\[\\]";
  // Not with two delimiters side by side, its quotes included, where Connect drops spaces, and not
  // with a Z at the end behind a colon, which can be a time that Connect writes in another form.
  private static final String TEXT =
      "\"(?![" + DELIMITERS + "]|[^\"]*(?:[" + DELIMITERS + "][" + DELIMITERS + "\"]"
          + "|:[^:\"]*Z\\s*\"))([^\"\\\\]+)\"";
  private static final String VARIABLE_SCALE =
      "\\{\"scale\":(-?\\d+),\"value\":\"([^\"]+)\"(?:,\"text\":null)?\\}";

  private KeyChange() {}

  /** Whether {@code record} is an event of a primary-key change. */
  static boolean isOne(SinkRecord record) {
    return header(record) != null;
  }

  /**
   * The other key of {@code record}'s primary-key change, or {@code null} when it has none that can
   * be read: the key with the least and the one with the greatest numbers that it can be, which are
   * equal for a key that came through as it was sent.
   */
  static List<Struct> otherKey(SinkRecord record) {
    Header header = header(record);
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
      return sent.matches() ? List.of(key(schema, sent, true), key(schema, sent, false)) : null;
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static Header header(SinkRecord record) {
    Header header = record.headers().lastWithName(NEW_KEY);
    return header == null ? record.headers().lastWithName(OLD_KEY) : header;
  }

  private static boolean isVariableScale(Schema schema) {
    return DebeziumTypeConverter.VARIABLE_SCALE_DECIMAL.equals(schema.name());
  }

  private static String pattern(Schema schema) {
    return switch (schema.type()) {
      case INT8, INT16, INT32, INT64, FLOAT32, FLOAT64 -> NUMBER;
      case BOOLEAN -> BOOLEAN;
      case BYTES -> Decimal.LOGICAL_NAME.equals(schema.name()) ? NUMBER : BASE64;
      case STRING ->
          DebeziumTypeConverter.ZONED_TIMESTAMP.equals(schema.name()) ? INSTANT : TEXT;
      case STRUCT -> isVariableScale(schema) ? VARIABLE_SCALE : null;
      default -> null;
    };
  }

  private static Struct key(Schema schema, Matcher sent, boolean least) {
    Struct key = new Struct(schema);
    int group = 1;
    for (Field field : schema.fields()) {
      key.put(field, value(field.schema(), sent, group, least));
      group += isVariableScale(field.schema()) ? 2 : 1;
    }
    return key;
  }

  private static Object value(Schema schema, Matcher sent, int group, boolean least) {
    String text = sent.group(group);
    return switch (schema.type()) {
      case INT8 -> number(text, 0, least).byteValueExact();
      case INT16 -> number(text, 0, least).shortValueExact();
      case INT32 -> number(text, 0, least).intValueExact();
      case INT64 -> number(text, 0, least).longValueExact();
      case FLOAT32 -> Float.valueOf(text);
      case FLOAT64 -> bound(text, least).doubleValue();
      case BOOLEAN -> Boolean.valueOf(text);
      case BYTES ->
          Decimal.LOGICAL_NAME.equals(schema.name())
              ? number(
                  text, Integer.parseInt(schema.parameters().get(Decimal.SCALE_FIELD)), least)
              : Base64.getDecoder().decode(text);
      case STRUCT ->
          new Struct(schema)
              .put("scale", Integer.valueOf(text))
              .put("value", Base64.getDecoder().decode(sent.group(group + 1)));
      default -> text;
    };
  }

  /** The least or greatest number with {@code scale} decimal places that {@code text} can be. */
  private static BigDecimal number(String text, int scale, boolean least) {
    return bound(text, least).setScale(scale, least ? RoundingMode.CEILING : RoundingMode.FLOOR);
  }

  /** {@code text}'s number, or a bound of the numbers that it can be cut from: it has a point. */
  private static BigDecimal bound(String text, boolean least) {
    if (text.indexOf('.') < 0) {
      return new BigDecimal(text);
    }
    float cut = Float.parseFloat(text);
    return new BigDecimal(least ? Math.nextDown(cut) : Math.nextUp(cut));
  }
}
