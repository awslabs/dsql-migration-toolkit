// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Bind;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.Executed;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.FakeDsql;
import dev.dsqlmigrator.connect.DsqlSinkNetworkTypeBindTest.RecordingReporter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Properties;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * An unchecked exception of the JDBC driver. pgjdbc throws one when it cannot print a refused
 * row's value, and leaves its connection broken: isValid(), rollback() and close() then throw one
 * too. Nothing caught it, so the task died, and again after each restart, with no dead letter.
 */
class DsqlSinkDriverFailureTest {

  private final FakeDsql dsql = new FakeDsql();
  private final RecordingReporter dlq = new RecordingReporter();
  private final List<Boolean> broken = new ArrayList<>(); // one per connection, in order
  private boolean failsWhileARowIsWritten;

  @BeforeEach
  void hosts() {
    Map<String, String> columns = new LinkedHashMap<>();
    columns.put("id", "bigint");
    columns.put("addr", "text");
    columns.put("note", "text");
    dsql.columns.put("net.hosts", columns);
  }

  /** A connection whose driver state breaks when {@link #isPoison} is written. */
  private Connection connection() {
    Connection good = dsql.connection();
    int number = broken.size();
    broken.add(false);
    return (Connection)
        Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (self, method, args) -> {
              if (broken.get(number) && !method.getName().equals("isClosed")) {
                throw new NoSuchElementException("secret");
              }
              if (method.getName().equals("setAutoCommit")) {
                return null;
              }
              try {
                return method.invoke(good, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  private static boolean isPoison(Executed row) {
    return row.binds().contains(Bind.plain("poison"));
  }

  private DsqlSinkTask task() {
    DsqlSinkTask task =
        new DsqlSinkTask() {
          @Override
          Connection openConnection(String url, Properties props) {
            return connection();
          }

          @Override
          void emitMetrics() {
            // never CloudWatch in a unit test
          }
        };
    RecordingSinkTaskContext context = new RecordingSinkTaskContext();
    task.initialize(context);
    Map<String, String> props = new HashMap<>();
    props.put(DsqlSinkConnectorConfig.CLUSTER_ENDPOINT, "example.dsql.us-east-1.on.aws");
    props.put(DsqlSinkConnectorConfig.REGION, "us-east-1");
    props.put(DsqlSinkConnectorConfig.RETRY_BACKOFF_MS, "0");
    task.startMetrics(props);
    try {
      set(task, "connection", connection());
      set(task, "dlqReporter", dlq);
      set(
          task,
          "tokenProvider",
          new DsqlIamTokenProvider("host", "us-east-1", "admin", (h, r, u) -> "token", Instant::now));
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
    dsql.reject =
        row -> {
          if (!isPoison(row)) {
            return null;
          }
          broken.set(broken.size() - 1, true);
          if (failsWhileARowIsWritten) {
            throw new NoSuchElementException("secret");
          }
          return new SQLException("violates check constraint", "23514");
        };
    return task;
  }

  private static void set(DsqlSinkTask task, String name, Object value)
      throws ReflectiveOperationException {
    java.lang.reflect.Field field = DsqlSinkTask.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(task, value);
  }

  private static SinkRecord host(long offset, String addr) {
    return DsqlSinkNetworkTypeBindTest.host(offset, offset, addr);
  }

  private List<Object> written() {
    return dsql.committed.stream().map(row -> row.binds().get(0).value()).toList();
  }

  @Test
  void aRefusedRowThatBreaksTheDriverIsDeadLetteredAndTheOthersAreWritten() {
    DsqlSinkTask task = task();
    task.put(List.of(host(1, "a"), host(2, "poison"), host(3, "b")));
    task.put(List.of(host(4, "c")));
    assertEquals(List.of(1L, 3L, 4L), written());
    assertEquals(List.of(2L), dlq.offsets);
    assertEquals("23514", ((SQLException) dlq.causes.get(0)).getSQLState());
    task.stop();
  }

  @Test
  void aRowTheDriverItselfFailsOnIsDeadLetteredWithNoValue() {
    failsWhileARowIsWritten = true;
    DsqlSinkTask task = task();
    task.put(List.of(host(1, "a"), host(2, "poison"), host(3, "b")));
    assertEquals(List.of(1L, 3L), written());
    assertEquals(List.of(2L), dlq.offsets);
    SQLException cause = (SQLException) dlq.causes.get(0);
    assertEquals("HY000", cause.getSQLState());
    assertTrue(cause.getMessage().contains("java.util.NoSuchElementException"), cause::getMessage);
    assertFalse(cause.getMessage().contains("secret"), cause::getMessage);
    assertNull(cause.getCause());
  }

  @Test
  void aBrokenConnectionIsReplacedBeforeTheNextRow() {
    DsqlSinkTask task = task();
    broken.set(0, true); // what an earlier statement left
    task.put(List.of(host(1, "a")));
    assertEquals(List.of(1L), written());
    assertTrue(dlq.offsets.isEmpty(), dlq.offsets::toString);
    assertEquals(2, broken.size());
  }

  @Test
  void aBrokenConnectionDoesNotStopTheTaskFromStopping() {
    DsqlSinkTask task = task();
    broken.set(0, true);
    task.stop();
  }
}
