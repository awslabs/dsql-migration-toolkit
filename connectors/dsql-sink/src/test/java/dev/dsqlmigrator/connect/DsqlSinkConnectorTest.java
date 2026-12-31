// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;

class DsqlSinkConnectorTest {

  /** No admin client is made without the address of a broker. */
  @Test
  void createsTheTopicsFirst() {
    DsqlSinkConnector connector = new DsqlSinkConnector();
    KafkaException e =
        assertThrows(
            KafkaException.class, () -> connector.start(Map.of("prepare.topics", "shop.a")));
    assertTrue(e.getMessage().contains("AdminClient"), e.getMessage());
  }

  @Test
  void givesEveryTaskItsSettings() {
    DsqlSinkConnector connector = new DsqlSinkConnector();
    connector.start(Map.of("topics", "shop.a"));
    assertEquals(DsqlSinkTask.class, connector.taskClass());
    assertEquals(
        List.of(Map.of("topics", "shop.a"), Map.of("topics", "shop.a")), connector.taskConfigs(2));
  }
}
