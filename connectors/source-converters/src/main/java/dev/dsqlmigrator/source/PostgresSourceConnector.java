// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import dev.dsqlmigrator.topics.TopicPrep;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnector;
import io.debezium.connector.postgresql.PostgresConnectorTask;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.PostgresPartition;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import java.util.Map;
import org.apache.kafka.connect.connector.Task;

/** Debezium's PostgreSQL connector that creates the CDC topics itself ({@link TopicPrep}). */
public class PostgresSourceConnector extends PostgresConnector {

  @Override
  public void start(Map<String, String> config) {
    TopicPrep.run(config);
    super.start(config);
  }

  @Override
  public Class<? extends Task> taskClass() {
    return SourceTask.class;
  }

  /** Debezium's task, which tries again when the source is away ({@link AwaySource}). */
  public static class SourceTask extends PostgresConnectorTask {

    private final AwaySource source = new AwaySource();

    @Override
    public ChangeEventSourceCoordinator<PostgresPartition, PostgresOffsetContext> start(
        Configuration config) {
      try {
        var coordinator = super.start(config);
        source.started();
        return coordinator;
      } catch (RuntimeException e) {
        throw source.failed(e, System.nanoTime());
      }
    }
  }
}
