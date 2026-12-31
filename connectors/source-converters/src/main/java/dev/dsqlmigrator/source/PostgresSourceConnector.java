// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import dev.dsqlmigrator.topics.TopicPrep;
import io.debezium.connector.postgresql.PostgresConnector;
import java.util.Map;

/** Debezium's PostgreSQL connector that creates the CDC topics itself ({@link TopicPrep}). */
public class PostgresSourceConnector extends PostgresConnector {

  @Override
  public void start(Map<String, String> config) {
    TopicPrep.run(config);
    super.start(config);
  }
}
