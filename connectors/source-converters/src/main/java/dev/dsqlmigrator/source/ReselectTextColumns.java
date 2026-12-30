// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import io.debezium.bean.spi.BeanRegistry;
import io.debezium.processors.reselect.ReselectColumnsPostProcessor;
import io.debezium.relational.Column;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import java.lang.reflect.Proxy;
import java.sql.Types;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;

/**
 * Debezium's post-processor that reads a large value again when an UPDATE left it unchanged. It
 * converts what it read with Debezium's own converter. For an array that
 * {@link PostgresValueConverter} sends as text that gives a list, which the column's schema
 * refuses, and the task stops. This one puts the array's text there.
 */
public final class ReselectTextColumns extends ReselectColumnsPostProcessor {

  @Override
  public void injectBeanRegistry(BeanRegistry beans) {
    super.injectBeanRegistry(withText(beans));
  }

  static BeanRegistry withText(BeanRegistry beans) {
    return (BeanRegistry) Proxy.newProxyInstance(
        BeanRegistry.class.getClassLoader(), new Class<?>[] {BeanRegistry.class},
        (proxy, method, arguments) -> {
          Object bean = method.invoke(beans, arguments);
          return bean instanceof ValueConverterProvider debezium ? new Converters(debezium) : bean;
        });
  }

  private record Converters(ValueConverterProvider debezium) implements ValueConverterProvider {

    @Override
    public SchemaBuilder schemaBuilder(Column column) {
      return debezium.schemaBuilder(column);
    }

    @Override
    public ValueConverter converter(Column column, Field field) {
      return column.jdbcType() == Types.ARRAY && field.schema().type() == Schema.Type.STRING
          ? value -> value == null ? null : value.toString()
          : debezium.converter(column, field);
    }
  }
}
