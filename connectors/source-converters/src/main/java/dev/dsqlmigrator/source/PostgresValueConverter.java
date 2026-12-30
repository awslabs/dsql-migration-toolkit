// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import io.debezium.data.SpecialValueDecimal;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

/**
 * Sends what Debezium's own conversion of a PostgreSQL value drops and Full Load writes: the
 * length of a {@code bit varying}, the zeros at the end of a {@code numeric} without a precision,
 * and the base type of a domain over {@code bit(1)}, {@code char(n)} or {@code inet}. A domain is
 * judged by its base type, which Debezium gives as the native type.
 *
 * <p>Setting {@code text.columns}: a regular expression of {@code schema.table.column} for the
 * {@code bit varying} and {@code numeric} columns that Aurora DSQL holds as text, varchar or char.
 * Every other one stays as Debezium sends it: as a key, B'010' and B'10' are one integer, but two
 * record keys here, so a DELETE of one and an INSERT of the other would go to two partitions and
 * could be applied in the wrong order.
 *
 * <p>No conversion throws: Debezium would write NULL, or stop the task for a key or a NOT NULL
 * column. A value that is not expected is sent as text, which the sink refuses.
 */
public final class PostgresValueConverter
    implements CustomConverter<SchemaBuilder, RelationalColumn> {

  // pg_type.oid of the built-in types, the same in every PostgreSQL.
  private static final int INET = 869;
  private static final int BPCHAR = 1042;
  private static final int BIT = 1560;
  private static final int VARBIT = 1562;
  private static final int NUMERIC = 1700;
  // The length of a numeric without a precision in a change of the table's definition
  // (https://github.com/pgjdbc/pgjdbc/issues/2275). It is 0 when the task starts.
  private static final int NO_PRECISION = 131089;

  private static final String BITS = "io.debezium.data.Bits";
  private static final String VARIABLE_SCALE_DECIMAL = "io.debezium.data.VariableScaleDecimal";
  private static final String SOURCE_TYPE = "__debezium.source.column.type";
  private static final String UNAVAILABLE = "__debezium_unavailable_value";
  // Debezium's placeholder in an hstore. For a bit varying the plain one would make
  // ReselectColumnsPostProcessor read the value again and convert it with Debezium's own
  // converter, whose bytes this column's schema refuses: the task stops.
  private static final String UNAVAILABLE_JSON =
      "{\"" + UNAVAILABLE + "\":\"" + UNAVAILABLE + "\"}";

  private Pattern textColumns;

  @Override
  public void configure(Properties settings) {
    textColumns = Pattern.compile(settings.getProperty("text.columns", ""));
  }

  @Override
  public void converterFor(
      RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
    switch (column.nativeType()) {
      case VARBIT -> {
        if (isListed(column)) {
          SchemaBuilder schema = SchemaBuilder.string().name(BITS).version(1);
          registration.register(schema, value -> digits(column, schema, value));
        }
      }
      case NUMERIC -> {
        if (hasNoPrecision(column) && isListed(column)) {
          // Debezium's schema of such a column, and "text" for what is no number.
          SchemaBuilder builder = SchemaBuilder.struct().name(VARIABLE_SCALE_DECIMAL).version(1)
              .field("scale", Schema.INT32_SCHEMA)
              .field("value", Schema.OPTIONAL_BYTES_SCHEMA)
              .field("text", Schema.OPTIONAL_STRING_SCHEMA);
          Built schema = new Built(builder);
          registration.register(builder, value -> decimal(column, schema, value));
        }
      }
      case BIT -> {
        if (!"bit".equals(column.typeName()) && column.length().orElse(0) == 1) {
          registration.register(
              SchemaBuilder.bool().parameter(SOURCE_TYPE, "BIT"), value -> bit(column, value));
        }
      }
      case BPCHAR -> domainAsText(column, "bpchar", "BPCHAR", registration);
      case INET -> domainAsText(column, "inet", "INET", registration);
      default -> { }
    }
  }

  private static void domainAsText(RelationalColumn column, String base, String sourceType,
      ConverterRegistration<SchemaBuilder> registration) {
    if (!base.equals(column.typeName())) {
      registration.register(
          SchemaBuilder.string().parameter(SOURCE_TYPE, sourceType),
          value -> value == null ? (column.isOptional() ? null : "")
              : isUnavailable(value) ? UNAVAILABLE : value.toString());
    }
  }

  private boolean isListed(RelationalColumn column) {
    String name = column.dataCollection() + "." + column.name();
    return textColumns.matcher(name).matches() || textColumns.matcher(decoded(name)).matches();
  }

  /**
   * The name that {@code name} stands for after a change of the table's definition: Debezium's
   * pgoutput decoder makes one sign-extended character of each UTF-8 byte.
   */
  private static String decoded(String name) {
    byte[] bytes = new byte[name.length()];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) name.charAt(i);
      if ((char) bytes[i] != name.charAt(i)) {
        return name;
      }
    }
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static boolean hasNoPrecision(RelationalColumn column) {
    int length = column.length().orElse(0);
    return (length == 0 || length == NO_PRECISION) && column.scale().orElse(0) == 0;
  }

  /** Debezium's marker of a large value that the UPDATE left unchanged: a bare Object. */
  private static boolean isUnavailable(Object value) {
    return value.getClass() == Object.class;
  }

  // A before image that has the key columns only holds null in a NOT NULL column. Connect refuses
  // that, so each conversion gives a value there, as Debezium's own do.

  private static Object digits(RelationalColumn column, Schema schema, Object value) {
    if (value == null) {
      Object given = schema.defaultValue();
      return column.isOptional() ? null : given != null ? given : "";
    }
    if (isUnavailable(value)) {
      return UNAVAILABLE_JSON;
    }
    if (value instanceof byte[] littleEndian) { // the column's DEFAULT, for the schema only
      byte[] bytes = new byte[littleEndian.length + 1];
      for (int i = 0; i < littleEndian.length; i++) {
        bytes[bytes.length - 1 - i] = littleEndian[i];
      }
      return new BigInteger(bytes).toString(2);
    }
    return value instanceof Boolean set ? (set ? "1" : "0") : value.toString();
  }

  private static Object bit(RelationalColumn column, Object value) {
    if (value == null) {
      return column.isOptional() ? null : Boolean.FALSE;
    }
    return value instanceof Boolean ? value : "1".equals(value.toString());
  }

  private static Struct decimal(RelationalColumn column, Built schema, Object value) {
    if (value == null) {
      return column.isOptional() ? null : number(schema, BigDecimal.ZERO);
    }
    if (value instanceof BigDecimal number) {
      return number(schema, number);
    }
    if (value instanceof SpecialValueDecimal decimal) {
      return decimal.getDecimalValue().isPresent()
          ? number(schema, decimal.getDecimalValue().get())
          : noNumber(schema, decimal.equals(SpecialValueDecimal.NOT_A_NUMBER) ? "NaN"
              : decimal.equals(SpecialValueDecimal.POSITIVE_INF) ? "Infinity" : "-Infinity");
    }
    return noNumber(schema, isUnavailable(value) ? UNAVAILABLE : value.toString());
  }

  private static Struct number(Built schema, BigDecimal number) {
    BigDecimal plain = number.scale() < 0 ? number.setScale(0) : number;
    return new Struct(schema.get()).put("scale", plain.scale())
        .put("value", plain.unscaledValue().toByteArray());
  }

  private static Struct noNumber(Built schema, String text) {
    return new Struct(schema.get()).put("scale", 0).put("text", text);
  }

  /**
   * The schema that Debezium makes of a registered builder. It adds NULL and the column's comment
   * after {@link #converterFor} returns, and Connect refuses a Struct whose schema is not equal to
   * its field's, so this one is built with the first value.
   */
  private static final class Built {
    private final SchemaBuilder builder;
    private Schema schema;

    Built(SchemaBuilder builder) {
      this.builder = builder;
    }

    Schema get() {
      if (schema == null) {
        schema = builder.build();
      }
      return schema;
    }
  }
}
