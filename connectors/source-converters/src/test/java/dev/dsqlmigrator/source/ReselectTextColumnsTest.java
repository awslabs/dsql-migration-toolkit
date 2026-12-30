// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.debezium.bean.spi.BeanRegistry;
import io.debezium.relational.Column;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import java.lang.reflect.Proxy;
import java.sql.Types;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.junit.jupiter.api.Test;

class ReselectTextColumnsTest {

  private static final ValueConverter DEBEZIUM = value -> "Debezium's";
  private static final Schema TEXTS = SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).build();

  private static BeanRegistry beans(Object bean) {
    return (BeanRegistry) Proxy.newProxyInstance(BeanRegistry.class.getClassLoader(),
        new Class<?>[] {BeanRegistry.class}, (proxy, method, arguments) -> bean);
  }

  /** The conversion of a value that was read again, for a column with this type and schema. */
  private static ValueConverter converter(int jdbcType, Schema schema) {
    ValueConverterProvider debezium = new ValueConverterProvider() {
      @Override
      public SchemaBuilder schemaBuilder(Column column) {
        return null;
      }

      @Override
      public ValueConverter converter(Column column, Field field) {
        return DEBEZIUM;
      }
    };
    return ReselectTextColumns.withText(beans(debezium))
        .lookupByName("ValueConverter", ValueConverterProvider.class)
        .converter(Column.editor().name("v").jdbcType(jdbcType).create(),
            new Field("v", 0, schema));
  }

  @Test
  void anArrayThatIsSentAsTextKeepsItsText() {
    ValueConverter made = converter(Types.ARRAY, Schema.STRING_SCHEMA);
    assertEquals("{1,NULL}", made.convert(new StringBuilder("{1,NULL}")));
    assertNull(made.convert(null));
  }

  @Test
  void everyOtherColumnStaysWithDebezium() {
    assertSame(DEBEZIUM, converter(Types.ARRAY, TEXTS));
    assertSame(DEBEZIUM, converter(Types.VARCHAR, Schema.STRING_SCHEMA));
    Object other = new Object();
    assertSame(other, ReselectTextColumns.withText(beans(other)).lookupByName("x", Object.class));
  }
}
