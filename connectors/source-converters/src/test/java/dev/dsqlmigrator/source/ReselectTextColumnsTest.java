// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.debezium.bean.StandardBeanNames;
import io.debezium.bean.spi.BeanRegistry;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Column;
import io.debezium.relational.ColumnFilterMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.RelationalDatabaseSchema;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.ValueConverterProvider;
import java.lang.reflect.Proxy;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

class ReselectTextColumnsTest {

  private static final ValueConverter DEBEZIUM = value -> "Debezium's";
  private static final Schema TEXTS = SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).build();

  private static BeanRegistry beans(Object bean) {
    return (BeanRegistry) Proxy.newProxyInstance(BeanRegistry.class.getClassLoader(),
        new Class<?>[] {BeanRegistry.class}, (proxy, method, arguments) -> bean);
  }

  private static ValueConverterProvider debezium() {
    return new ValueConverterProvider() {
      @Override
      public SchemaBuilder schemaBuilder(Column column) {
        return null;
      }

      @Override
      public ValueConverter converter(Column column, Field field) {
        return DEBEZIUM;
      }
    };
  }

  /** The conversion of a value that was read again, for a column with this type and schema. */
  private static ValueConverter converter(int jdbcType, Schema schema) {
    return ReselectTextColumns.wrapped(beans(debezium()))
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
    assertSame(other, ReselectTextColumns.wrapped(beans(other)).lookupByName("x", Object.class));
  }

  /** Debezium's connection to PostgreSQL, as far as the post-processor asks for it. */
  private static final class Postgres extends JdbcConnection {
    private final List<String> asked = new ArrayList<>();

    Postgres() {
      super(JdbcConfiguration.empty(), null, "\"", "\"");
    }

    @Override
    public TableId createTableId(String database, String schema, String table) {
      return new TableId(null, schema, table);
    }

    @Override
    public String quotedColumnIdString(String name) {
      return super.quotedColumnIdString(name.replace("\"", "\"\""));
    }

    @Override
    public Map<String, Object> reselectColumns(Table table, List<String> columns,
        List<String> keyColumns, List<Object> keyValues, Struct source) {
      asked.add("SELECT " + columns + " FROM " + table.id());
      for (int i = 0; i < keyColumns.size(); i++) {
        String key = keyColumns.get(i);
        asked.add(key + "=?::" + table.columnWithName(key).typeName() + " " + keyValues.get(i));
      }
      return Map.of("body", "the text");
    }
  }

  private static final class Config extends RelationalDatabaseConnectorConfig {
    Config() {
      super(Configuration.empty(), null, null, 0, ColumnFilterMode.SCHEMA, false);
    }

    @Override
    public String getContextName() {
      return "test";
    }

    @Override
    public String getConnectorName() {
      return "test";
    }

    @Override
    public EnumeratedValue getSnapshotMode() {
      return null;
    }

    @Override
    public Optional<EnumeratedValue> getSnapshotLockingMode() {
      return Optional.empty();
    }

    @Override
    protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
      return null;
    }
  }

  /** Runs the whole of Debezium's post-processor: it asks its beans for more than the row. */
  @Test
  void theRowIsLookedUpByNamesInQuotes() {
    Table table = Table.editor().tableId(new TableId(null, "Shop", "Orders")).addColumns(
        Column.editor().name("body").type("text").create(),
        Column.editor().name("order").type("int8").create(),
        Column.editor().name("a\"b").type("Level").create(),
        Column.editor().name("orderId").type("varchar", "varchar(20,0)").length(20).create())
        .setPrimaryKeyNames("orderId", "order", "a\"b").create();
    Config config = new Config();
    Postgres postgres = new Postgres();
    Map<String, Object> beans = Map.of(
        StandardBeanNames.CONNECTOR_CONFIG, config,
        StandardBeanNames.VALUE_CONVERTER, debezium(),
        StandardBeanNames.JDBC_CONNECTION, postgres,
        StandardBeanNames.DATABASE_SCHEMA,
        new RelationalDatabaseSchema(config, null, null, null, null, false, null) {
          @Override
          public Table tableFor(TableId id) {
            return id.equals(table.id()) ? table : null;
          }
        });
    ReselectTextColumns processor = new ReselectTextColumns();
    processor.configure(Map.of());
    processor.injectBeanRegistry((BeanRegistry) Proxy.newProxyInstance(
        BeanRegistry.class.getClassLoader(), new Class<?>[] {BeanRegistry.class},
        (proxy, method, arguments) -> beans.get(arguments[0])));

    Schema row = SchemaBuilder.struct().field("body", Schema.STRING_SCHEMA)
        .field("order", Schema.INT64_SCHEMA).field("a\"b", Schema.STRING_SCHEMA)
        .field("orderId", Schema.STRING_SCHEMA).build();
    Struct after = new Struct(row).put("body", new String(config.getUnavailableValuePlaceholder()))
        .put("order", 1L).put("a\"b", "low").put("orderId", "x");
    Schema from = SchemaBuilder.struct().field("db", Schema.STRING_SCHEMA)
        .field("schema", Schema.STRING_SCHEMA).field("table", Schema.STRING_SCHEMA).build();
    Schema change = SchemaBuilder.struct().field("op", Schema.STRING_SCHEMA)
        .field("source", from).field("after", row).build();
    processor.apply(after, new Struct(change).put("op", "u").put("after", after)
        .put("source",
            new Struct(from).put("db", "db").put("schema", "Shop").put("table", "Orders")));

    assertEquals("Debezium's", after.get("body"));
    assertEquals(
        List.of("SELECT [body] FROM Shop.Orders", "\"orderId\"=?::\"varchar\" x",
            "\"order\"=?::\"int8\" 1", "\"a\"\"b\"=?::\"Level\" low"),
        postgres.asked);
  }
}
