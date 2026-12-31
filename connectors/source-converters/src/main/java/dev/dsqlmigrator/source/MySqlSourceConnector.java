// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import dev.dsqlmigrator.topics.TopicPrep;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnector;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlConnectorTask;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import java.sql.SQLException;
import java.util.Map;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceTaskContext;

/**
 * Debezium's MySQL connector that creates the CDC topics itself ({@link TopicPrep}) and starts at
 * the position in its configuration ({@link MySqlStartPosition}).
 */
public class MySqlSourceConnector extends MySqlConnector {

  @Override
  public void start(Map<String, String> config) {
    TopicPrep.run(config);
    super.start(config);
  }

  @Override
  public Class<? extends Task> taskClass() {
    return SourceTask.class;
  }

  /** Debezium's task, with the start position in front of its stored offsets. */
  public static class SourceTask extends MySqlConnectorTask {

    private SourceTaskContext runtime;

    @Override
    public void initialize(SourceTaskContext context) {
      super.initialize(context);
      runtime = context;
    }

    // Not in initialize(): context.configs() would ask Secrets Manager for the password again.
    // Debezium also calls this for its own retries, and reads the stored offsets each time.
    @Override
    public ChangeEventSourceCoordinator<MySqlPartition, MySqlOffsetContext> start(
        Configuration config) {
      context = MySqlStartPosition.wrap(runtime, config);
      try {
        return super.start(
            config.edit().with(MySqlConnectorConfig.JDBC_DRIVER, MySqlDriver.class.getName()).build());
      } catch (RuntimeException e) {
        if (isConnectionError(e)) {
          throw new RetriableException("The source database does not answer: it is tried again.", e);
        }
        throw e;
      }
    }

    /**
     * For Debezium a source that is away while the task starts is a final error, so a reboot or a
     * failover, which it notices as a lost connection first, would stop CDC for good.
     */
    static boolean isConnectionError(Throwable error) {
      for (Throwable e = error; e != null; e = e.getCause()) {
        if (e instanceof SQLException sql
            && sql.getSQLState() != null
            && sql.getSQLState().startsWith("08")) {
          return true;
        }
      }
      return false;
    }
  }
}
