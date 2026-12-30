// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import io.debezium.bean.spi.BeanRegistry;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.processors.reselect.ReselectColumnsPostProcessor;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;

/**
 * Debezium's post-processor that reads a large value again when an UPDATE left it unchanged, with
 * two differences.
 *
 * <p>It converts what it read with Debezium's own converter. For an array that
 * {@link PostgresValueConverter} sends as text that gives a list, which the column's schema
 * refuses, and the task stops. This one puts the array's text there.
 *
 * <p>It finds the row with {@code name=?::type}, without quotes, so not by a key column "orderId"
 * or "order", or by one of a type "Level". This one quotes both.
 */
public final class ReselectTextColumns extends ReselectColumnsPostProcessor {

  @Override
  public void injectBeanRegistry(BeanRegistry beans) {
    super.injectBeanRegistry(wrapped(beans));
  }

  static BeanRegistry wrapped(BeanRegistry beans) {
    return (BeanRegistry) Proxy.newProxyInstance(
        BeanRegistry.class.getClassLoader(), new Class<?>[] {BeanRegistry.class},
        (proxy, method, arguments) -> {
          Object bean = method.invoke(beans, arguments);
          return bean instanceof ValueConverterProvider debezium ? new Converters(debezium)
              : bean instanceof JdbcConnection debezium ? new QuotedKeys(debezium)
              : bean;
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

  /**
   * The connection as the post-processor uses it: these three methods. It asks {@code debezium}
   * and never opens a connection of its own.
   */
  private static final class QuotedKeys extends JdbcConnection {
    private final JdbcConnection debezium;

    QuotedKeys(JdbcConnection debezium) {
      super(debezium.config(), null, "", "");
      this.debezium = debezium;
    }

    @Override
    public TableId createTableId(String database, String schema, String table) {
      return debezium.createTableId(database, schema, table);
    }

    @Override
    public String getQualifiedTableName(TableId table) {
      return debezium.getQualifiedTableName(table);
    }

    @Override
    public Map<String, Object> reselectColumns(Table table, List<String> columns,
        List<String> keyColumns, List<Object> keyValues, Struct source) throws SQLException {
      List<Column> quoted = keyColumns.stream().map(table::columnWithName)
          .map(key -> key.edit()
              .name(debezium.quotedColumnIdString(key.name()))
              .type(debezium.quotedColumnIdString(key.typeName())).create())
          .toList();
      Table key = Table.editor().tableId(table.id()).addColumns(quoted).create();
      return debezium.reselectColumns(
          key, columns, key.retrieveColumnNames(), keyValues, source);
    }
  }
}
