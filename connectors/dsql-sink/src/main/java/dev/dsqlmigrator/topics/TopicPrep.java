// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.topics;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates the CDC topics before the first task of a connector starts. The source connectors and
 * the sink connector all run it with the same settings, so it does not matter which is first.
 *
 * <p>Without it the source creates a table's topic only at that table's first change, with fewer
 * choices for its partition count, and the sink's dead letter topic gets a size limit that rejects
 * the very records it is for.
 *
 * <p>This file is the same in the sink and in the source module; a test compares the two.
 */
public final class TopicPrep {

  /** Comma-separated topic names, one per table. Absent or blank: nothing is prepared. */
  public static final String TOPICS = "prepare.topics";

  /** Partitions of a topic that {@link #PARTITIONS} does not name. */
  public static final String DEFAULT_PARTITIONS = "prepare.topics.default.partitions";

  /** Comma-separated {@code topic:count}. */
  public static final String PARTITIONS = "prepare.topics.partitions";

  /** The {@code max.message.bytes} of every topic. */
  public static final String MAX_MESSAGE_BYTES = "prepare.topics.max.message.bytes";

  /** What follows this prefix is a Kafka setting of every topic, for example retention.ms. */
  public static final String SETTINGS_PREFIX = "prepare.topics.config.";

  /** The sink's dead letter topic. It has one partition. */
  public static final String DEAD_LETTER_TOPIC = "prepare.topics.dlq";

  /** What follows this prefix configures the Kafka admin client. */
  public static final String ADMIN_PREFIX = "prepare.topics.admin.";

  private static final Logger LOG = LoggerFactory.getLogger(TopicPrep.class);

  /** For one more topic, not for all: MSK Serverless creates about 250 partitions in 5 minutes. */
  private static final Duration LIMIT = Duration.ofMinutes(10);

  private static final Duration PAUSE = Duration.ofSeconds(2);

  private TopicPrep() {}

  /** Creates the missing topics and returns when Kafka shows all of them. */
  public static void run(Map<String, String> config) {
    run(config, Admin::create, LIMIT, PAUSE);
  }

  static void run(
      Map<String, String> config,
      Function<Map<String, Object>, Admin> clients,
      Duration limit,
      Duration pause) {
    Map<String, NewTopic> plan = plan(config);
    if (plan.isEmpty()) {
      return;
    }
    Admin admin = clients.apply(new HashMap<>(withPrefix(config, ADMIN_PREFIX)));
    try {
      Map<String, NewTopic> missing = new LinkedHashMap<>(plan);
      long end = System.nanoTime() + limit.toNanos();
      while (true) {
        try {
          missing.keySet().removeAll(admin.listTopics().names().get());
          for (NewTopic topic : List.copyOf(missing.values())) {
            create(admin, topic);
            missing.remove(topic.name());
            end = System.nanoTime() + limit.toNanos();
          }
          admin.describeTopics(plan.keySet()).allTopicNames().get();
          LOG.info("The {} CDC topics are ready.", plan.size());
          return;
        } catch (ExecutionException e) {
          Throwable cause = e.getCause();
          if (cause instanceof AuthorizationException) {
            throw notAllowed("read the CDC topics", cause);
          }
          if (System.nanoTime() - end >= 0) {
            throw new ConnectException(
                "Kafka created no further CDC topic in "
                    + limit.toMinutes()
                    + " minutes. Last error: "
                    + cause,
                cause);
          }
          // Usual after a creation: the broker that is asked does not know the topic yet.
          LOG.info("Not all CDC topics are ready yet. Kafka is asked again: {}", cause.toString());
        }
        Thread.sleep(pause.toMillis());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ConnectException("Stopped while creating the CDC topics", e);
    } finally {
      // Without a limit it waits for a request that the broker does not answer.
      admin.close(Duration.ZERO);
    }
  }

  private static void create(Admin admin, NewTopic topic)
      throws ExecutionException, InterruptedException {
    try {
      admin.createTopics(List.of(topic)).all().get();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof AuthorizationException) {
        throw notAllowed("create the CDC topic " + topic.name(), cause);
      }
      if (cause instanceof InvalidTopicException) {
        throw new ConnectException(
            "Kafka refused to create the CDC topic "
                + topic.name()
                + ": a topic already on the cluster differs from it only in a '.' against a '_',"
                + " or Kafka does not allow the name. Delete CDC infrastructure and deploy it"
                + " again (its new cluster has no old topics).",
            cause);
      }
      // Another connector may have created it since.
      if (!(cause instanceof TopicExistsException)) {
        throw e;
      }
    }
  }

  private static ConnectException notAllowed(String what, Throwable cause) {
    return new ConnectException(
        "Kafka does not allow this connector to "
            + what
            + ". Its IAM role needs kafka-cluster:CreateTopic, kafka-cluster:DescribeTopic and"
            + " kafka-cluster:AlterTopicDynamicConfiguration on the CDC topics.",
        cause);
  }

  static Map<String, NewTopic> plan(Map<String, String> config) {
    Map<String, NewTopic> plan = new LinkedHashMap<>();
    int partitions = Integer.parseInt(config.getOrDefault(DEFAULT_PARTITIONS, "1").trim());
    Map<String, Integer> perTopic = partitionsByTopic(config.getOrDefault(PARTITIONS, ""));
    for (String entry : config.getOrDefault(TOPICS, "").split(",")) {
      String name = entry.trim();
      if (!name.isEmpty()) {
        plan.put(name, topic(name, perTopic.getOrDefault(name, partitions), config));
      }
    }
    String deadLetters = config.getOrDefault(DEAD_LETTER_TOPIC, "").trim();
    if (!plan.isEmpty() && !deadLetters.isEmpty()) {
      plan.put(deadLetters, topic(deadLetters, 1, config));
    }
    return plan;
  }

  private static NewTopic topic(String name, int partitions, Map<String, String> config) {
    Map<String, String> settings = new HashMap<>();
    withPrefix(config, SETTINGS_PREFIX).forEach((key, value) -> settings.put(key, value.trim()));
    String maxBytes = config.getOrDefault(MAX_MESSAGE_BYTES, "").trim();
    if (!maxBytes.isEmpty()) {
      settings.put("max.message.bytes", maxBytes);
    }
    // MSK Serverless sets the replication factor itself.
    return new NewTopic(name, Optional.of(partitions), Optional.empty()).configs(settings);
  }

  private static Map<String, Integer> partitionsByTopic(String entries) {
    Map<String, Integer> partitions = new HashMap<>();
    for (String entry : entries.split(",")) {
      int colon = entry.lastIndexOf(':');
      if (colon > 0) {
        try {
          partitions.put(
              entry.substring(0, colon).trim(), Integer.parseInt(entry.substring(colon + 1).trim()));
        } catch (NumberFormatException e) {
          LOG.warn("{} has no partition count in '{}'. The default is used.", PARTITIONS, entry);
        }
      }
    }
    return partitions;
  }

  private static Map<String, String> withPrefix(Map<String, String> config, String prefix) {
    Map<String, String> found = new HashMap<>();
    config.forEach(
        (key, value) -> {
          if (key.startsWith(prefix)) {
            found.put(key.substring(prefix.length()), value);
          }
        });
    return found;
  }
}
