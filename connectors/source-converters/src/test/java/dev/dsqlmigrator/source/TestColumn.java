// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.sql.Types;
import java.util.OptionalInt;
import java.util.Properties;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

/** A column as Debezium offers it, and what a converter makes of its values. */
record TestColumn(String dataCollection, String name, int jdbcType, int nativeType,
    String typeName, OptionalInt length, OptionalInt scale, boolean isOptional)
    implements RelationalColumn {

  TestColumn(String dataCollection, String name, int nativeType, String typeName,
      OptionalInt length, OptionalInt scale, boolean isOptional) {
    this(dataCollection, name, Types.OTHER, nativeType, typeName, length, scale, isOptional);
  }

  @Override
  public String typeExpression() {
    return typeName;
  }

  @Override
  public Object defaultValue() {
    return null;
  }

  @Override
  public boolean hasDefaultValue() {
    return false;
  }

  /** The conversion that {@code converter} registers for this column; {@code null} for none. */
  Registered with(CustomConverter<SchemaBuilder, RelationalColumn> converter, String... settings) {
    Properties properties = new Properties();
    for (int i = 0; i < settings.length; i += 2) {
      properties.setProperty(settings[i], settings[i + 1]);
    }
    converter.configure(properties);
    Registered[] made = new Registered[1];
    converter.converterFor(this, (schema, conversion) -> made[0] = new Registered(schema, conversion));
    if (made[0] != null && isOptional) {
      made[0].builder.optional(); // as Debezium does after converterFor
    }
    return made[0];
  }

  static final class Registered {
    final SchemaBuilder builder;
    private final CustomConverter.Converter conversion;

    Registered(SchemaBuilder builder, CustomConverter.Converter conversion) {
      this.builder = builder;
      this.conversion = conversion;
    }

    /** The value in the event's row: Connect refuses one that its field's schema does not take. */
    Object convert(Object value) {
      Schema row = SchemaBuilder.struct().field("v", builder.build()).build();
      Field field = row.field("v");
      Struct struct = new Struct(row).put(field, conversion.convert(value));
      struct.validate();
      return struct.get(field);
    }
  }
}
