// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnector;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceTaskContext;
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

  /** No admin client is made without the address of a broker. */
  @Test
  void bothConnectorsCreateTheTopicsFirst() {
    for (Connector connector :
        new Connector[] {new MySqlSourceConnector(), new PostgresSourceConnector()}) {
      KafkaException e =
          assertThrows(
              KafkaException.class, () -> connector.start(Map.of("prepare.topics", "shop.a")));
      assertTrue(e.getMessage().contains("AdminClient"), e.getMessage());
    }
  }

  @Test
  void theTaskStartsAtThePositionWithItsOwnDriver() throws IOException {
    Task task = new Task();
    task.initialize(MySqlStartPositionTest.context(Map.of()));
    RetriableException e =
        assertThrows(
            RetriableException.class,
            () ->
                task.start(
                    config("mysql")
                        .edit()
                        .with("database.server.id", 5400)
                        .with("start.position.file", "binlog.000042")
                        .with("start.position.pos", "100")
                        .build()));
    assertEquals(
        Map.of("file", "binlog.000042", "pos", 100L),
        task.context().offsetStorageReader().offset(Map.of("server", "shop")));
    assertTrue(
        Stream.<Throwable>iterate(e, error -> error != null, Throwable::getCause)
            .flatMap(error -> Arrays.stream(error.getStackTrace()))
            .anyMatch(frame -> frame.getClassName().equals(MySqlDriver.class.getName())));
  }

  @Test
  void thePostgreSqlTaskTriesAgainToo() throws IOException {
    PostgresSourceConnector.SourceTask task = new PostgresSourceConnector.SourceTask();
    task.initialize(MySqlStartPositionTest.context(Map.of()));
    Configuration config =
        config("postgres").edit().with("database.dbname", "shop").build();
    assertThrows(RetriableException.class, () -> task.start(config));
  }

  private static final class Task extends MySqlSourceConnector.SourceTask {
    SourceTaskContext context() {
      return context;
    }
  }

  /** A source at a port where nothing listens. */
  private static Configuration config(String user) throws IOException {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    Map<String, String> config = new HashMap<>();
    config.put("name", "source");
    config.put("topic.prefix", "shop");
    config.put("database.hostname", "127.0.0.1");
    config.put("database.port", String.valueOf(port));
    config.put("database.user", user);
    config.put("database.password", "none");
    config.put("schema.history.internal", "io.debezium.relational.history.MemorySchemaHistory");
    return Configuration.from(config);
  }

  /** Debezium creates the driver from its class name and calls connect() on it. */
  @Test
  void hasADriverForMySqlUrls() throws Exception {
    MySqlDriver driver = MySqlDriver.class.getConstructor().newInstance();
    assertTrue(driver.acceptsURL("jdbc:mysql://db.example.com:3306/"));
    assertNull(new MySqlDriver.BinaryLogStatus().preProcess(() -> "SHOW VARIABLES", null));
    assertNull(new MySqlDriver.BinaryLogStatus().preProcess(null, null));
  }
}
