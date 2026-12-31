// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import dev.dsqlmigrator.topics.TopicPrep;
import io.debezium.DebeziumException;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnector;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresConnectorTask;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.PostgresPartition;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.function.LogPositionValidator;
import io.debezium.pipeline.ChangeEventSourceCoordinator;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.schema.DatabaseSchema;
import io.debezium.spi.snapshot.Snapshotter;
import java.sql.SQLException;
import java.util.Map;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;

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

  /**
   * Debezium's task, which tries again when the source is away ({@link AwaySource}) and stops when
   * the replication slot is lost.
   */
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

    /**
     * Debezium would make a new slot and stream from the source's current position, without the
     * changes that the lost one kept. Only a snapshot replaces those.
     */
    @Override
    protected void validateAndLoadSchemaHistory(
        CommonConnectorConfig config,
        LogPositionValidator validator,
        Offsets<PostgresPartition, PostgresOffsetContext> offsets,
        DatabaseSchema schema,
        Snapshotter snapshotter) {
      PostgresOffsetContext offset = offsets.getTheOnlyOffset();
      boolean stored = offset != null;
      if (!snapshotter.shouldSnapshotData(stored, stored && offset.isSnapshotRunning())) {
        requireSlot((PostgresConnectorConfig) config);
      }
      super.validateAndLoadSchemaHistory(config, validator, offsets, schema, snapshotter);
    }

    private static void requireSlot(PostgresConnectorConfig config) {
      try (PostgresConnection source =
          new PostgresConnection(config.getJdbcConfig(), PostgresConnection.CONNECTION_GENERAL)) {
        String state =
            source.prepareQueryAndMap(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = ?)"
                    + " THEN 'slot' WHEN pg_is_in_recovery() THEN 'reader' ELSE 'lost' END",
                statement -> statement.setString(1, config.slotName()),
                result -> result.next() ? result.getString(1) : null);
        if ("reader".equals(state)) {
          // After a failover, until the endpoint leads to the new writer.
          throw new SQLException("This server is a reader, not the writer", "57P03");
        }
        if ("lost".equals(state)) {
          throw new ConnectException(
              "The source no longer has CDC's replication slot "
                  + config.slotName()
                  + ". CDC cannot continue without the changes that it kept.");
        }
      } catch (SQLException e) {
        throw new DebeziumException("The source did not answer: " + e.getMessage(), e);
      }
    }
  }
}
