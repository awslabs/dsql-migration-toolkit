// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.DebeziumException;
import io.debezium.connector.postgresql.PostgresConnector;
import java.sql.SQLException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.Test;

class AwaySourceTest {

  private static final RuntimeException AWAY = error("08S01");
  private static final long LIMIT = AwaySource.LIMIT.toNanos();

  private static RuntimeException error(String state) {
    return new DebeziumException("variables", new SQLException("no", state));
  }

  @Test
  void aSourceThatIsAwayIsTriedAgainUntilTheLimit() {
    AwaySource source = new AwaySource();
    long now = Long.MAX_VALUE - 5; // nanoTime() may overflow
    assertInstanceOf(RetriableException.class, source.failed(AWAY, now));
    assertSame(AWAY, source.failed(AWAY, now + 1).getCause());
    assertInstanceOf(RetriableException.class, source.failed(AWAY, now + LIMIT - 1));
    assertSame(AWAY, source.failed(AWAY, now + LIMIT));
  }

  @Test
  void aStartThatWorkedBeginsTheLimitAgain() {
    AwaySource source = new AwaySource();
    source.failed(AWAY, 0);
    source.started();
    assertInstanceOf(RetriableException.class, source.failed(AWAY, LIMIT));
    assertInstanceOf(RetriableException.class, source.failed(AWAY, LIMIT + 1));
    assertSame(AWAY, source.failed(AWAY, 2 * LIMIT));
  }

  @Test
  void onlyALostConnectionCounts() {
    for (String state : new String[] {"08S01", "08001", "08006", "57P01", "57P03", "53300"}) {
      assertTrue(AwaySource.isConnectionError(error(state)), state);
    }
    for (String state : new String[] {"28000", "28P01", "42501", "53200", "57014"}) {
      assertFalse(AwaySource.isConnectionError(error(state)), state);
    }
    assertFalse(AwaySource.isConnectionError(new IllegalStateException(new SQLException("x"))));
    RuntimeException denied = error("28P01");
    assertSame(denied, new AwaySource().failed(denied, 0));
  }

  @Test
  void thePostgreSqlConnectorIsDebeziumsWithItsOwnTask() throws Exception {
    PostgresSourceConnector connector = new PostgresSourceConnector();
    Object task = connector.taskClass().getConstructor().newInstance();
    assertEquals(PostgresSourceConnector.SourceTask.class, task.getClass());
    assertEquals(new PostgresConnector().version(), connector.version());
    assertEquals(new PostgresConnector().config().names(), connector.config().names());
  }
}
