// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dsqlmigrator.source.MySqlSourceConnector.SourceTask;
import io.debezium.DebeziumException;
import io.debezium.connector.mysql.MySqlConnector;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

class MySqlSourceConnectorTest {

  /** Kafka Connect creates the task from its class, without arguments. */
  @Test
  void isDebeziumsConnectorWithItsOwnTask() throws Exception {
    MySqlSourceConnector connector = new MySqlSourceConnector();
    Object task = connector.taskClass().getConstructor().newInstance();
    assertEquals(MySqlSourceConnector.SourceTask.class, task.getClass());
    assertEquals(new MySqlConnector().version(), connector.version());
    assertEquals(new MySqlConnector().config().names(), connector.config().names());
  }

  /** Debezium creates the driver from its class name and calls connect() on it. */
  @Test
  void hasADriverForMySqlUrls() throws Exception {
    MySqlDriver driver = MySqlDriver.class.getConstructor().newInstance();
    assertTrue(driver.acceptsURL("jdbc:mysql://db.example.com:3306/"));
    assertNull(new MySqlDriver.BinaryLogStatus().preProcess(() -> "SHOW VARIABLES", null));
    assertNull(new MySqlDriver.BinaryLogStatus().preProcess(null, null));
  }

  @Test
  void triesAgainWhenTheSourceIsAwayButNotForAWrongPassword() {
    SQLException away = new SQLException("Communications link failure", "08S01");
    SQLException denied = new SQLException("Access denied for user", "28000");
    assertTrue(SourceTask.isConnectionError(new DebeziumException("variables", away)));
    assertFalse(SourceTask.isConnectionError(new DebeziumException("variables", denied)));
    assertFalse(SourceTask.isConnectionError(new IllegalStateException(new SQLException("x"))));
  }
}
