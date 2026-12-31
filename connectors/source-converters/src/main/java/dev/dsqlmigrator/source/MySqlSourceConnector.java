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
import java.util.Map;
import org.apache.kafka.connect.connector.Task;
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

    private final AwaySource source = new AwaySource();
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
        var coordinator =
            super.start(
                config
                    .edit()
                    .with(MySqlConnectorConfig.JDBC_DRIVER, MySqlDriver.class.getName())
                    .build());
        source.started();
        return coordinator;
      } catch (RuntimeException e) {
        throw source.failed(e, System.nanoTime());
      }
    }
  }
}
