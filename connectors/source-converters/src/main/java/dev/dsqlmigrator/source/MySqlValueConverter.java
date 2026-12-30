// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.util.Properties;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends a JSON column of a MySQL source in MySQL's own text, which Full Load writes: Debezium's
 * text of it does not say which numbers are DOUBLEs or what type a binary value has, and spells
 * some unsigned integers and times wrong. The sink adds the space after each comma and colon, so
 * the event stays short.
 *
 * <p>Setting {@code server.version}: {@code 5.7}, or {@code 8.0} for every later version.
 */
public final class MySqlValueConverter
    implements CustomConverter<SchemaBuilder, RelationalColumn> {

  private static final Logger LOG = LoggerFactory.getLogger(MySqlValueConverter.class);

  private boolean mysql57;

  @Override
  public void configure(Properties settings) {
    mysql57 = "5.7".equals(settings.getProperty("server.version"));
    LOG.info("JSON columns are sent in the text of MySQL {}", mysql57 ? "5.7" : "8.0 or later");
  }

  @Override
  public void converterFor(
      RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
    if ("JSON".equalsIgnoreCase(column.typeName())) {
      String name = column.dataCollection() + "." + column.name();
      registration.register(
          SchemaBuilder.string().name("io.debezium.data.Json").version(1),
          value -> text(name, value));
    }
  }

  private Object text(String column, Object value) {
    if (!(value instanceof byte[] binary)) {
      return value == null ? null : value.toString(); // a snapshot's row: MySQL's own text
    }
    try {
      return MySqlJsonText.of(binary, mysql57);
    } catch (RuntimeException e) {
      // Debezium writes NULL for a value whose converter throws. Aurora DSQL takes a NUL character
      // in no type, so the sink dead-letters this change.
      LOG.error("Column {}: a JSON value of {} bytes in the binary log cannot be read: {}",
          column, binary.length, e.toString());
      return "\0The JSON value in the binary log cannot be read";
    }
  }
}
