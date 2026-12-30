// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * PostgreSQL network-address columns through put() (plugin v58).
 *
 * Since v0.1.592 Schema Conversion keeps inet, cidr, macaddr and macaddr8 as themselves on
 * Aurora DSQL. The PostgreSQL source connector does not propagate source column types, so
 * Debezium sends their values as plain strings, and pgjdbc binds a string as varchar, which
 * Aurora DSQL rejects for such a column: 42804 on an insert or update, 42883 on a delete's key
 * compare. Every CDC row of such a table was dead-lettered (under a false TYPE_CHANGE drift
 * banner). The sink now reads which columns have one of these types in the catalog read it
 * already makes before any write -- for a delete too -- and binds a string for one of them
 * untyped (setObject(i, s, Types.OTHER)), so Aurora DSQL parses it as the column's type, as it
 * parses the text Full Load sends. A text column, a MySQL table and an unreadable catalog bind
 * exactly as before.
 *
 * The JDBC double answers the catalog read from a per-table column map and rejects a write the
 * way Aurora DSQL does when a value's bind type is not the column's; it records
 * every bind with how it was bound, and every Connection call in order.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PGobject;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

class DsqlSinkNetworkTypeBindTest {

  /** A value of each type, in the text form Debezium sends it. */
  private static final Map<String, String> SAMPLE =
      Map.of(
          "inet", "10.1.2.3/24",
          "cidr", "10.0.0.0/8",
          "macaddr", "08:00:2b:01:02:03",
          "macaddr8", "08:00:2b:01:02:03:04:05");

  // --- Records ----------------------------------------------------------------------------------

  // net.hosts: id bigint primary key, addr <a network type or text>, note text.
  private static final Schema HOST_KEY =
      SchemaBuilder.struct().name("Key").field("id", Schema.INT64_SCHEMA).build();
  private static final Schema HOST_ROW =
      SchemaBuilder.struct()
          .name("Row")
          .field("id", Schema.INT64_SCHEMA)
          .field("addr", Schema.OPTIONAL_STRING_SCHEMA)
          .field("note", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();
  // net.peers: ip inet primary key, note text.
  private static final Schema PEER_KEY =
      SchemaBuilder.struct().name("Key").field("ip", Schema.STRING_SCHEMA).build();
  private static final Schema PEER_ROW =
      SchemaBuilder.struct()
          .name("Row")
          .field("ip", Schema.STRING_SCHEMA)
          .field("note", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();
  // net.leases, re-keyed (target.key.columns): Aurora DSQL primary key (gw, id) with gw inet,
  // unique index on the source key (id); its records are keyed on {id}.
  private static final Schema LEASE_KEY =
      SchemaBuilder.struct().name("Key").field("id", Schema.INT64_SCHEMA).build();
  private static final Schema LEASE_ROW =
      SchemaBuilder.struct()
          .name("Row")
          .field("gw", Schema.STRING_SCHEMA)
          .field("id", Schema.INT64_SCHEMA)
          .field("note", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();
  private static final Schema SOURCE =
      SchemaBuilder.struct()
          .name("Source")
          .field("connector", Schema.OPTIONAL_STRING_SCHEMA)
          .field("db", Schema.OPTIONAL_STRING_SCHEMA)
          .field("schema", Schema.OPTIONAL_STRING_SCHEMA)
          .field("table", Schema.OPTIONAL_STRING_SCHEMA)
          .optional()
          .build();

  private static Schema envelope(Schema row) {
    return SchemaBuilder.struct()
        .name("Envelope")
        .field("op", Schema.STRING_SCHEMA)
        .field("before", row)
        .field("after", row)
        .field("source", SOURCE)
        .build();
  }

  private static final Schema HOST_ENVELOPE = envelope(HOST_ROW);
  private static final Schema PEER_ENVELOPE = envelope(PEER_ROW);
  private static final Schema LEASE_ENVELOPE = envelope(LEASE_ROW);

  private static Struct postgres(String table) {
    return new Struct(SOURCE)
        .put("connector", "postgresql").put("db", "app").put("schema", "net").put("table", table);
  }

  /** An insert (op c) of net.hosts row {@code id}. */
  static SinkRecord host(long offset, long id, String addr) {
    Struct envelope =
        new Struct(HOST_ENVELOPE)
            .put("op", "c")
            .put("after", new Struct(HOST_ROW).put("id", id).put("addr", addr).put("note", "n"))
            .put("source", postgres("hosts"));
    return new SinkRecord(
        "dsqlcdc.net.hosts", 0, HOST_KEY, new Struct(HOST_KEY).put("id", id), HOST_ENVELOPE,
        envelope, offset);
  }

  /** A delete (op d) of net.peers row {@code ip}: keyed on its inet primary key. */
  private static SinkRecord peerDelete(long offset, String ip) {
    Struct envelope =
        new Struct(PEER_ENVELOPE)
            .put("op", "d")
            .put("before", new Struct(PEER_ROW).put("ip", ip).put("note", "n"))
            .put("source", postgres("peers"));
    return new SinkRecord(
        "dsqlcdc.net.peers", 0, PEER_KEY, new Struct(PEER_KEY).put("ip", ip), PEER_ENVELOPE,
        envelope, offset);
  }

  /**
   * A change (op {@code c}, or {@code u} with a before-image) of net.leases row {@code id},
   * keyed on its source key {id}. An update that changes {@code gw} is a move: the delete of
   * the old composite key (gw, id), then the insert of the new one, in one transaction.
   */
  private static SinkRecord lease(long offset, Struct before, Struct after) {
    Struct envelope =
        new Struct(LEASE_ENVELOPE)
            .put("op", before == null ? "c" : "u")
            .put("after", after)
            .put("source", postgres("leases"));
    if (before != null) {
      envelope.put("before", before);
    }
    long id = after.getInt64("id");
    return new SinkRecord(
        "dsqlcdc.net.leases", 0, LEASE_KEY, new Struct(LEASE_KEY).put("id", id), LEASE_ENVELOPE,
        envelope, offset);
  }

  private static Struct leaseRow(String gw, long id, String note) {
    return new Struct(LEASE_ROW).put("gw", gw).put("id", id).put("note", note);
  }

  // --- The JDBC double --------------------------------------------------------------------------

  /** One bind: the value and the SQL type it was bound with ({@code null}: plain setObject). */
  record Bind(Object value, Integer sqlType) {
    static Bind plain(Object value) {
      return new Bind(value, null);
    }

    static Bind untyped(String value) {
      return new Bind(value, Types.OTHER);
    }
  }

  /** One executed statement row: its SQL and its binds, in placeholder order. */
  record Executed(String sql, List<Bind> binds) {}

  private static final Pattern TABLE = Pattern.compile("(?:INTO|FROM|UPDATE) \"([^\"]+)\"\\.\"([^\"]+)\"");
  private static final Pattern INSERT_COLUMNS = Pattern.compile("\\(([^)]*)\\) VALUES");
  private static final Pattern COMPARED = Pattern.compile("\"([^\"]+)\" = \\?");

  /**
   * Aurora DSQL, as far as binding goes: the catalog read answers {@link #columns} (or throws
   * {@link #catalogFailure}); a write whose bind type its column does not take is rejected
   * (42804 on an INSERT, 42883 on the compare of a DELETE or an UPDATE), else kept until COMMIT.
   * {@link #reject} can refuse a row for another reason.
   */
  static final class FakeDsql {
    // {schema.table: {column: data_type}}, in column order; numeric(p,s) reads back as numeric
    // with its precision and scale, and "timestamp without time zone(3)" with its digits.
    final Map<String, Map<String, String>> columns = new HashMap<>();
    final List<String> calls = new ArrayList<>(); // catalog / write / commit / rollback
    final List<Executed> committed = new ArrayList<>();
    private final List<Executed> pending = new ArrayList<>();
    SQLException catalogFailure;
    Function<Executed, SQLException> reject = e -> null;
    // Runs right after a catalog read has answered: an ALTER that commits after the sink read
    // the table's column types and before it writes.
    Runnable afterCatalogRead = () -> {};

    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
      return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private static Object objectMethod(Object self, String name, Object[] args) {
      return switch (name) {
        case "toString" -> "FakeDsql";
        case "hashCode" -> System.identityHashCode(self);
        case "equals" -> self == args[0];
        default -> throw new UnsupportedOperationException(name);
      };
    }

    /** The columns {@code sql}'s placeholders bind, in order. */
    private static List<String> boundColumns(String sql) {
      List<String> out = new ArrayList<>();
      if (sql.startsWith("INSERT")) {
        Matcher m = INSERT_COLUMNS.matcher(sql);
        if (m.find()) {
          for (String c : m.group(1).split(", ")) {
            out.add(c.substring(1, c.length() - 1));
          }
        }
        return out;
      }
      Matcher m = COMPARED.matcher(sql);
      while (m.find()) {
        out.add(m.group(1));
      }
      return out;
    }

    private void execute(Executed row) throws SQLException {
      Matcher t = TABLE.matcher(row.sql());
      Map<String, String> types =
          t.find() ? columns.getOrDefault(t.group(1) + "." + t.group(2), Map.of()) : Map.of();
      List<String> bound = boundColumns(row.sql());
      for (int i = 0; i < row.binds().size(); i++) {
        Bind b = row.binds().get(i);
        String column = i < bound.size() ? bound.get(i) : null;
        String type = types.get(column);
        String bind = bindType(b);
        boolean compared = !row.sql().startsWith("INSERT");
        if (type == null || bind == null || takes(type, bind, compared)) {
          continue;
        }
        throw compared
            ? new SQLException("operator does not exist: " + type + " = " + bind, "42883")
            : new SQLException(
                "column \"" + column + "\" is of type " + type + " but expression is of type "
                    + bind,
                "42804");
      }
      SQLException refused = reject.apply(row);
      if (refused != null) {
        throw refused;
      }
      pending.add(row);
    }

    /** The type pgjdbc binds {@code b} as, or null for one sent untyped. */
    private static String bindType(Bind b) {
      Object v = b.value();
      if (v == null || b.sqlType() != null) {
        return null;
      }
      if (v instanceof PGobject pg) {
        return pg.getType();
      }
      return switch (v.getClass().getSimpleName()) {
        case "String" -> "character varying";
        case "Short" -> "smallint";
        case "Integer" -> "integer";
        case "Long" -> "bigint";
        case "BigDecimal" -> "numeric";
        case "Float" -> "real";
        case "Double" -> "double precision";
        case "Boolean" -> "boolean";
        case "LocalTime" -> "time without time zone";
        case "LocalDate" -> "date";
        case "LocalDateTime" -> "timestamp without time zone";
        case "OffsetDateTime" -> "timestamp with time zone";
        case "UUID" -> "uuid";
        case "byte[]" -> "bytea";
        default -> throw new AssertionError("no bind type for " + v.getClass());
      };
    }

    private static String family(String type) {
      String name = type.replaceAll("\\(.*", "");
      return switch (name) {
        case "text", "character varying", "character" -> "character";
        case "smallint", "integer", "bigint", "numeric", "real", "double precision" -> "number";
        case "json", "jsonb" -> "json";
        case "time" -> "time without time zone"; // as a PGobject names it
        case "timestamptz" -> "timestamp with time zone";
        default -> name;
      };
    }

    // Aurora DSQL casts and compares each of these with the others.
    private static final Set<String> DATED =
        Set.of("date", "timestamp without time zone", "timestamp with time zone");

    /** An assignment casts anything to a character column; a compare casts nothing to one. */
    private static boolean takes(String column, String bind, boolean compare) {
      return family(column).equals(family(bind))
          || (!compare && family(column).equals("character"))
          || (DATED.contains(family(column)) && DATED.contains(family(bind)));
    }

    /** The type as the sink's catalog read returns it: its name, precision and digits. */
    private static Object[] catalogRow(String column, String type) {
      Matcher m = Pattern.compile("(.*)\\((?:(\\d+),)?(\\d+)\\)").matcher(type);
      return m.matches()
          ? new Object[] {
            column,
            m.group(1),
            m.group(2) == null ? null : Integer.valueOf(m.group(2)),
            Integer.valueOf(m.group(3))
          }
          : new Object[] {column, type, null, null};
    }

    private ResultSet catalogRows(List<Object[]> rows) {
      Iterator<Object[]> it = rows.iterator();
      Object[][] current = new Object[1][];
      boolean[] lastNull = new boolean[1];
      return proxy(
          ResultSet.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "next" -> {
                  current[0] = it.hasNext() ? it.next() : null;
                  yield current[0] != null;
                }
                case "getString" -> (String) current[0][(int) a[0] - 1];
                case "getInt" -> {
                  Object v = current[0][(int) a[0] - 1];
                  lastNull[0] = v == null;
                  yield v == null ? 0 : (Integer) v;
                }
                case "wasNull" -> lastNull[0];
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }

    private PreparedStatement catalogStatement() {
      Map<Integer, String> params = new HashMap<>();
      return proxy(
          PreparedStatement.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "setString" -> {
                  params.put((Integer) a[0], (String) a[1]);
                  yield null;
                }
                case "executeQuery" -> {
                  if (catalogFailure != null) {
                    throw catalogFailure;
                  }
                  List<Object[]> rows = new ArrayList<>();
                  columns
                      .getOrDefault(params.get(1) + "." + params.get(2), Map.of())
                      .forEach((c, type) -> rows.add(catalogRow(c, type)));
                  afterCatalogRead.run();
                  yield catalogRows(rows);
                }
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }

    private PreparedStatement writeStatement(String sql) {
      List<Bind> current = new ArrayList<>();
      List<List<Bind>> batch = new ArrayList<>();
      return proxy(
          PreparedStatement.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "getParameterMetaData", "close" -> null;
                case "setObject" -> {
                  current.add(a.length == 3 ? new Bind(a[1], (Integer) a[2]) : Bind.plain(a[1]));
                  yield null;
                }
                case "addBatch" -> {
                  batch.add(new ArrayList<>(current));
                  current.clear();
                  yield null;
                }
                case "executeUpdate" -> {
                  for (List<Bind> row : batch.isEmpty() ? List.of(current) : batch) {
                    execute(new Executed(sql, List.copyOf(row)));
                  }
                  yield 1;
                }
                case "executeBatch" -> {
                  for (List<Bind> row : batch) {
                    execute(new Executed(sql, List.copyOf(row)));
                  }
                  yield new int[batch.size()];
                }
                default -> objectMethod(self, m.getName(), a);
              });
    }

    Connection connection() {
      pending.clear(); // a new session has no transaction
      return proxy(
          Connection.class,
          (self, m, a) ->
              switch (m.getName()) {
                case "isClosed" -> false;
                case "isValid" -> true;
                case "prepareStatement" -> {
                  boolean catalog = ValueFit.CATALOG_SQL.equals(a[0]);
                  calls.add(catalog ? "catalog" : "write");
                  yield catalog ? catalogStatement() : writeStatement((String) a[0]);
                }
                case "commit" -> {
                  calls.add("commit");
                  committed.addAll(pending);
                  pending.clear();
                  yield null;
                }
                case "rollback" -> {
                  calls.add("rollback");
                  pending.clear();
                  yield null;
                }
                case "close" -> null;
                default -> objectMethod(self, m.getName(), a);
              });
    }
  }

  /** A stand-in for the Connect DLQ: keeps every reported record and its cause. */
  static final class RecordingReporter implements ErrantRecordReporter {
    final List<Long> offsets = new ArrayList<>();
    final List<Throwable> causes = new ArrayList<>();

    @Override
    public Future<Void> report(SinkRecord record, Throwable error) {
      offsets.add(record.kafkaOffset());
      causes.add(error);
      return CompletableFuture.completedFuture(null);
    }
  }

  /**
   * The real catalog read (loadTargetTypes) over the double; a re-keyed table's unique index on
   * its source key not valid yet (so a delete keeps the exact composite key) unless a test says
   * so; CloudWatch stubbed.
   */
  static final class Task extends DsqlSinkTask {
    final RecordingSinkTaskContext ctx = new RecordingSinkTaskContext();
    boolean sourceKeyIndexValid;

    @Override
    boolean loadSourceKeyIndex(String schema, String table, List<String> columns) {
      return sourceKeyIndexValid;
    }

    @Override
    void emitMetrics() {
      // never CloudWatch in a unit test
    }
  }

  private final FakeDsql dsql = new FakeDsql();
  private final RecordingReporter dlq = new RecordingReporter();

  private Task task() throws Exception {
    return task(Map.of());
  }

  private Task task(Map<String, String> extraProps) throws Exception {
    Task task = new Task();
    task.initialize(task.ctx);
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
    props.putAll(extraProps);
    task.startMetrics(props);
    setField(task, "connection", dsql.connection());
    setField(task, "dlqReporter", dlq);
    return task;
  }

  private static void setField(DsqlSinkTask task, String name, Object value) throws Exception {
    java.lang.reflect.Field field = DsqlSinkTask.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(task, value);
  }

  private void hosts(String addrType) {
    Map<String, String> cols = new java.util.LinkedHashMap<>();
    cols.put("id", "bigint");
    cols.put("addr", addrType);
    cols.put("note", "text");
    dsql.columns.put("net.hosts", cols);
  }

  private void peers() {
    peers("inet");
  }

  private void peers(String ipType) {
    Map<String, String> cols = new java.util.LinkedHashMap<>();
    cols.put("ip", ipType);
    cols.put("note", "text");
    dsql.columns.put("net.peers", cols);
  }

  private void leases() {
    Map<String, String> cols = new java.util.LinkedHashMap<>();
    cols.put("gw", "inet");
    cols.put("id", "bigint");
    cols.put("note", "text");
    dsql.columns.put("net.leases", cols);
  }

  /** The table's column {@code column} becomes {@code type} once the next catalog read is in. */
  private void retypeAfterTheNextCatalogRead(String table, String column, String type) {
    dsql.afterCatalogRead =
        () -> {
          dsql.columns.get(table).put(column, type);
          dsql.afterCatalogRead = () -> {};
        };
  }

  private long catalogReads() {
    return dsql.calls.stream().filter("catalog"::equals).count();
  }

  private static final String HOST_UPSERT =
      "INSERT INTO \"net\".\"hosts\" (\"id\", \"addr\", \"note\") VALUES (?, ?, ?) "
          + "ON CONFLICT (\"id\") DO UPDATE SET \"addr\" = EXCLUDED.\"addr\", "
          + "\"note\" = EXCLUDED.\"note\"";
  private static final String PEER_DELETE = "DELETE FROM \"net\".\"peers\" WHERE \"ip\" = ?";
  private static final String LEASE_DELETE =
      "DELETE FROM \"net\".\"leases\" WHERE \"gw\" = ? AND \"id\" = ?";
  private static final String LEASE_UPSERT =
      "INSERT INTO \"net\".\"leases\" (\"gw\", \"id\", \"note\") VALUES (?, ?, ?) "
          + "ON CONFLICT (\"gw\", \"id\") DO UPDATE SET \"note\" = EXCLUDED.\"note\"";

  // --- Through put() ----------------------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(strings = {"inet", "cidr", "macaddr", "macaddr8"})
  void aStringForANetworkAddressColumnIsBoundUntypedAndApplied(String type) throws Exception {
    // FAILS WITHOUT THE FIX (plugin v57): the string bound as varchar, Aurora DSQL rejected it
    // (42804) and the row was dead-lettered -- every CDC insert and update of such a table.
    hosts(type);
    Task task = task();
    String value = SAMPLE.get(type);

    task.put(List.of(host(0, 1L, value)));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(
            new Executed(
                HOST_UPSERT, List.of(Bind.plain(1L), Bind.untyped(value), Bind.plain("n")))),
        dsql.committed);
  }

  @Test
  void aDeleteByANetworkAddressKeyIsBoundUntypedAfterACatalogReadBeforeAnyWrite()
      throws Exception {
    // FAILS WITHOUT THE FIX (plugin v57): a delete never read the column types, so its inet key
    // bound as varchar and Aurora DSQL rejected the compare (42883): dead-lettered, and the row
    // stayed on the target. The read runs before any write and is committed on its own.
    peers();
    Task task = task();

    task.put(List.of(peerDelete(0, "10.0.0.1")));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(new Executed(PEER_DELETE, List.of(Bind.untyped("10.0.0.1")))), dsql.committed);
    assertEquals(List.of("catalog", "commit", "write", "commit"), dsql.calls);
  }

  @Test
  void aTextColumnAndAMysqlTableBindExactlyAsBefore() throws Exception {
    // The type the tool gave these columns before v0.1.592: the same string, bound as before.
    hosts("text");
    // A MySQL table has no network-address type: its strings bind as they always did.
    Map<String, String> mysqlCols = new java.util.LinkedHashMap<>();
    mysqlCols.put("id", "bigint");
    mysqlCols.put("addr", "character varying");
    mysqlCols.put("note", "text");
    dsql.columns.put("shop.hosts", mysqlCols);
    Struct mysqlChange =
        new Struct(HOST_ENVELOPE)
            .put("op", "c")
            .put("after", new Struct(HOST_ROW).put("id", 2L).put("addr", "10.1.2.4").put("note", "n"))
            .put(
                "source",
                new Struct(SOURCE).put("connector", "mysql").put("db", "shop").put("table", "hosts"));
    SinkRecord mysql =
        new SinkRecord(
            "dsqlcdc.shop.hosts", 0, HOST_KEY, new Struct(HOST_KEY).put("id", 2L), HOST_ENVELOPE,
            mysqlChange, 1L);
    Task task = task();

    task.put(List.of(host(0, 1L, "10.1.2.3/32"), mysql));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(
            new Executed(
                HOST_UPSERT,
                List.of(Bind.plain(1L), Bind.plain("10.1.2.3/32"), Bind.plain("n"))),
            new Executed(
                HOST_UPSERT.replace("\"net\"", "\"shop\""),
                List.of(Bind.plain(2L), Bind.plain("10.1.2.4"), Bind.plain("n")))),
        dsql.committed);
  }

  @Test
  void aNetworkAddressColumnWithANameOver63BytesIsBoundUntyped() throws Exception {
    // FAILS WITHOUT THE FIX (plugin v60): the catalog read by the full table name found
    // nothing, and the full column name was not in the set the catalog's names make up.
    String table = "t".repeat(64);
    String column = "a".repeat(64);
    Schema row =
        SchemaBuilder.struct()
            .name("Row")
            .field("id", Schema.INT64_SCHEMA)
            .field(column, Schema.OPTIONAL_STRING_SCHEMA)
            .optional()
            .build();
    Schema env = envelope(row);
    dsql.columns.put("net." + "t".repeat(63), Map.of("id", "bigint", "a".repeat(63), "inet"));
    Struct value =
        new Struct(env)
            .put("op", "c")
            .put("after", new Struct(row).put("id", 1L).put(column, "10.0.0.1"))
            .put("source", postgres(table));
    Task task = task();

    task.put(
        List.of(
            new SinkRecord(
                "dsqlcdc.net.long", 0, HOST_KEY, new Struct(HOST_KEY).put("id", 1L), env, value,
                0L)));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(Bind.plain(1L), Bind.untyped("10.0.0.1")), dsql.committed.get(0).binds());
  }

  @Test
  void aTableWhoseColumnTypesCannotBeReadKeepsTodaysBindAndItsNamedDeadLetter()
      throws Exception {
    // Fail open, as for the value-fit guard: the string binds as varchar, so Aurora DSQL's own
    // 42804, naming the column, dead-letters the row -- never a guess at the column's type.
    hosts("inet");
    dsql.catalogFailure = new SQLException("permission denied", "42501");
    Task task = task();

    task.put(List.of(host(0, 1L, "10.1.2.3")));

    assertTrue(dsql.committed.isEmpty(), dsql.committed::toString);
    assertEquals(List.of(0L), dlq.offsets);
    SQLException cause = (SQLException) dlq.causes.get(0);
    assertEquals("42804", cause.getSQLState());
    assertTrue(cause.getMessage().contains("column \"addr\" is of type inet"), cause::getMessage);
  }

  @Test
  void aOneRowReplayAfterAMissingColumnKeepsItsBindAndReadsNoCatalog() throws Exception {
    // The chunk fails on one row (a column the target lacks, 42703, which also drops the
    // table's cached column types), so it is replayed one row per transaction. The other rows
    // keep the binds their put read before any write: no catalog read runs between two writes,
    // and the delete by an inet key still applies. FAILS on a bind that looks the types up
    // when it binds: it would read the catalog inside the replay, or, with the entry dropped,
    // bind the key as varchar (42883) and dead-letter the delete.
    hosts("inet");
    peers();
    dsql.reject =
        row ->
            row.sql().startsWith("INSERT") && Long.valueOf(1L).equals(row.binds().get(0).value())
                ? new SQLException("column \"note\" does not exist", "42703")
                : null;
    Task task = task();

    task.put(
        List.of(
            host(0, 1L, "10.0.0.1"),
            peerDelete(1, "10.0.0.9"),
            host(2, 2L, "2001:db8::5")));

    assertEquals(List.of(0L), dlq.offsets);
    assertEquals(
        List.of(
            new Executed(PEER_DELETE, List.of(Bind.untyped("10.0.0.9"))),
            new Executed(
                HOST_UPSERT,
                List.of(Bind.plain(2L), Bind.untyped("2001:db8::5"), Bind.plain("n")))),
        dsql.committed);
    int firstWrite = dsql.calls.indexOf("write");
    assertEquals(-1, dsql.calls.subList(firstWrite, dsql.calls.size()).indexOf("catalog"),
        dsql.calls::toString);
    assertEquals(2, dsql.calls.subList(0, firstWrite).stream().filter("catalog"::equals).count(),
        dsql.calls::toString); // one per table, both before any write
  }

  @Test
  void aHeldChangesLaterTryKeepsItsUntypedBind() throws Exception {
    // A unique conflict (23505) holds the change; its try at the end of the put runs alone, in
    // its own transaction, from the hold -- and binds the inet value as its put read it.
    hosts("inet");
    int[] tries = {0};
    dsql.reject =
        row ->
            tries[0]++ == 0
                ? new PSQLException(
                    new ServerErrorMessage(
                        "SERROR\0C23505\0Mduplicate key value violates unique constraint "
                            + "\"uk_addr\"\0nuk_addr\0"))
                : null;
    Task task = task();

    task.put(List.of(host(0, 1L, "10.0.0.1")));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(2, tries[0]); // rejected in the chunk, applied by the hold's try
    assertEquals(
        List.of(
            new Executed(
                HOST_UPSERT, List.of(Bind.plain(1L), Bind.untyped("10.0.0.1"), Bind.plain("n")))),
        dsql.committed);
    int firstWrite = dsql.calls.indexOf("write");
    assertEquals(-1, dsql.calls.subList(firstWrite, dsql.calls.size()).indexOf("catalog"),
        dsql.calls::toString);
  }

  @Test
  void aMovesDeleteReplayedOneRowPerTransactionBindsItsNetworkKeyUntyped() throws Exception {
    // A re-keyed table whose composite key holds an inet column: a move (an UPDATE of gw) is
    // one record whose old composite key is deleted before the new row is inserted. Another
    // row of the chunk fails (42703, which also drops the table's cached column types), so the
    // chunk is replayed one row per transaction, where the move runs as one event: its delete
    // must bind the old inet key untyped, with the set its put read before any write. FAILS
    // if that delete binds without the set (the key as varchar: 42883, the move dead-lettered)
    // or reads it anew (a catalog read inside the replay's write transaction).
    leases();
    dsql.reject =
        row ->
            row.sql().startsWith("INSERT") && Long.valueOf(8L).equals(row.binds().get(1).value())
                ? new SQLException("column \"note\" does not exist", "42703")
                : null;
    Task task =
        task(Map.of(DsqlSinkConnectorConfig.TARGET_KEY_COLUMNS, "net\\.leases:gw,id"));

    task.put(
        List.of(
            lease(0, null, leaseRow("10.0.0.3", 8L, "c")),
            lease(1, leaseRow("10.0.0.1", 7L, "a"), leaseRow("10.0.0.2", 7L, "b"))));

    assertEquals(List.of(0L), dlq.offsets, () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(
            new Executed(LEASE_DELETE, List.of(Bind.untyped("10.0.0.1"), Bind.plain(7L))),
            new Executed(
                LEASE_UPSERT,
                List.of(Bind.untyped("10.0.0.2"), Bind.plain(7L), Bind.plain("b")))),
        dsql.committed);
    int firstWrite = dsql.calls.indexOf("write");
    assertEquals(-1, dsql.calls.subList(firstWrite, dsql.calls.size()).indexOf("catalog"),
        dsql.calls::toString);
    assertEquals(1, catalogReads(), dsql.calls::toString);
  }

  @Test
  void aColumnThatBecameInetAfterTheReadIsReadAgainOnTheNextPut() throws Exception {
    // The column types were read while addr was still text, and the column became inet before
    // the write (a Fix target schema ADD COLUMN that committed while a put was in flight, or a
    // table recreated between two puts): that put binds addr as varchar and Aurora DSQL rejects
    // it (42804). The rejection drops the table's cached types, so the next put reads them
    // again and binds addr untyped. FAILS WITHOUT THE FIX: a 42804 kept the entry, so every
    // later put bound addr as varchar and dead-lettered its row for up to 10 minutes.
    hosts("text");
    retypeAfterTheNextCatalogRead("net.hosts", "addr", "inet");
    Task task = task();

    task.put(List.of(host(0, 1L, "10.0.0.1")));
    assertEquals(List.of(0L), dlq.offsets);
    assertEquals("42804", ((SQLException) dlq.causes.get(0)).getSQLState());
    assertEquals(1, catalogReads(), dsql.calls::toString);

    int firstPutCalls = dsql.calls.size();
    task.put(List.of(host(1, 2L, "10.0.0.2")));

    assertEquals(List.of(0L), dlq.offsets, () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(
            new Executed(
                HOST_UPSERT, List.of(Bind.plain(2L), Bind.untyped("10.0.0.2"), Bind.plain("n")))),
        dsql.committed);
    List<String> secondPut = dsql.calls.subList(firstPutCalls, dsql.calls.size());
    assertEquals(List.of("catalog", "commit", "write", "commit"), secondPut);
  }

  @Test
  void aKeyThatBecameInetAfterTheReadIsReadAgainOnTheNextPut() throws Exception {
    // The same for a delete's key compare: bound as varchar against an inet column, Aurora
    // DSQL has no operator for it (42883). FAILS WITHOUT THE FIX: the next delete reused the
    // stale entry, bound its key as varchar again, and was dead-lettered too.
    peers("text");
    retypeAfterTheNextCatalogRead("net.peers", "ip", "inet");
    Task task = task();

    task.put(List.of(peerDelete(0, "10.0.0.1")));
    assertEquals(List.of(0L), dlq.offsets);
    assertEquals("42883", ((SQLException) dlq.causes.get(0)).getSQLState());

    int firstPutCalls = dsql.calls.size();
    task.put(List.of(peerDelete(1, "10.0.0.2")));

    assertEquals(List.of(0L), dlq.offsets, () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(new Executed(PEER_DELETE, List.of(Bind.untyped("10.0.0.2")))), dsql.committed);
    List<String> secondPut = dsql.calls.subList(firstPutCalls, dsql.calls.size());
    assertEquals(List.of("catalog", "commit", "write", "commit"), secondPut);
  }

  @Test
  void aNullForANetworkAddressColumnBindsAsBefore() throws Exception {
    // Only a String changes its bind: a NULL is bound as it always was (pgjdbc sends it untyped).
    hosts("inet");
    Task task = task();

    task.put(List.of(host(0, 1L, null)));

    assertTrue(dlq.offsets.isEmpty(), () -> String.valueOf(dlq.causes));
    assertEquals(
        List.of(
            new Executed(
                HOST_UPSERT, Arrays.asList(Bind.plain(1L), Bind.plain(null), Bind.plain("n")))),
        dsql.committed);
  }

  // --- The pieces -------------------------------------------------------------------------------

  @Test
  void eachPlaceholderNamesTheColumnItBinds() {
    ChangeEvent upsert =
        ChangeEvent.upsert(
            "net.hosts", List.of("id", "addr"), List.of(1L, "10.0.0.1"), List.of("id"),
            List.of(1L), 0L);
    assertEquals("id", DsqlSinkTask.bindColumn(upsert, 0));
    assertEquals("addr", DsqlSinkTask.bindColumn(upsert, 1));
    assertNull(DsqlSinkTask.bindColumn(upsert, 2));
    ChangeEvent delete =
        ChangeEvent.delete("net.peers", List.of("ip", "port"), List.of("10.0.0.1", 80), 0L);
    assertEquals("ip", DsqlSinkTask.bindColumn(delete, 0));
    assertEquals("port", DsqlSinkTask.bindColumn(delete, 1));
    assertNull(DsqlSinkTask.bindColumn(delete, 2));
    // A move whose old key was unknown deletes by its source key, sparing a row that already
    // holds its other key columns: those bind after the key (deleteBindValues).
    ChangeEvent spare =
        ChangeEvent.upsert(
                "net.peers", List.of("site", "ip", "note"), List.of(9, "10.0.0.1", "n"),
                List.of("site", "ip"), List.of(9, "10.0.0.1"), 0L)
            .withSourceKey(List.of("ip"), List.of("10.0.0.1"))
            .withOldKeyUnknown()
            .withMoveDeleteBySourceKey()
            .moveDelete();
    assertEquals(List.of("site"), spare.unlessColumns());
    assertEquals("ip", DsqlSinkTask.bindColumn(spare, 0));
    assertEquals("site", DsqlSinkTask.bindColumn(spare, 1));
    assertNull(DsqlSinkTask.bindColumn(spare, 2));
  }

  @Test
  void aMovesDeleteKeepsTheColumnTypesOfItsMove() {
    // A re-keyed table's move runs its delete first (withMoveDeletes); the delete binds the
    // same table's key, so it carries the move's column types.
    ChangeEvent move =
        ChangeEvent.upsert(
                "net.peers", List.of("site", "ip", "note"), List.of(9, "10.0.0.1", "n"),
                List.of("site", "ip"), List.of(9, "10.0.0.1"), 0L)
            .withSourceKey(List.of("ip"), List.of("10.0.0.1"))
            .withMovedFrom(List.of(5, "10.0.0.1"));
    Map<String, ValueFit.TargetType> types =
        Map.of("ip", ValueFit.TargetType.fromCatalog("inet", null, null));
    List<DsqlSinkTask.Applicable> out =
        DsqlSinkTask.withMoveDeletes(List.of(new DsqlSinkTask.Applicable(null, move, types, null)));
    assertEquals(2, out.size());
    assertTrue(out.get(0).event().isDelete());
    assertSame(types, out.get(0).types());
    assertSame(types, out.get(1).types());
    // An Applicable built without them binds as before.
    assertTrue(new DsqlSinkTask.Applicable(null, move).types().isEmpty());
  }
}
