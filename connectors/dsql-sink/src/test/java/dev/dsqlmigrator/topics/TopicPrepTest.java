// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.topics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

class TopicPrepTest {

  private static final Duration LONG = Duration.ofMinutes(1);

  private final Kafka kafka = new Kafka();
  private final Map<String, String> config =
      new HashMap<>(
          Map.of(
              TopicPrep.TOPICS, "c.shop.a, c.shop.b,c.shop.c,",
              TopicPrep.DEFAULT_PARTITIONS, "2",
              TopicPrep.PARTITIONS, "c.shop.b:8, c.shop.c : 1",
              TopicPrep.MAX_MESSAGE_BYTES, "4194304",
              TopicPrep.DEAD_LETTER_TOPIC, "c.dlq",
              "prepare.topics.admin.bootstrap.servers", "broker:9098",
              "topics", "c.shop.a"));

  private void run(Duration limit) {
    TopicPrep.run(config, kafka::open, limit, Duration.ofMillis(1));
  }

  @Test
  void createsEveryTopicWithItsPartitionsAndSettings() throws Exception {
    config.put(TopicPrep.SETTINGS_PREFIX + "retention.ms", " 2592000000 ");
    config.put(TopicPrep.SETTINGS_PREFIX + "retention.bytes", "-1");

    run(LONG);

    assertEquals(List.of("c.shop.a", "c.shop.b", "c.shop.c", "c.dlq"), kafka.requested);
    assertEquals(Map.of("c.shop.a", 2, "c.shop.b", 8, "c.shop.c", 1, "c.dlq", 1), kafka.partitions());
    Map<String, String> settings =
        Map.of("max.message.bytes", "4194304", "retention.ms", "2592000000", "retention.bytes", "-1");
    kafka.topics.values().forEach(topic -> assertEquals(settings, topic.configs()));
    assertEquals(Map.of("bootstrap.servers", "broker:9098"), kafka.settings);
    assertTrue(kafka.closed);
  }

  @Test
  void leavesASettingThatIsNotGivenToKafka() {
    config.remove(TopicPrep.MAX_MESSAGE_BYTES);

    TopicPrep.plan(config).values().forEach(t -> assertEquals(Map.of(), t.configs()));
  }

  @Test
  void leavesTheReplicationFactorToKafka() {
    TopicPrep.plan(config).values().forEach(t -> assertEquals(-1, t.replicationFactor()));
  }

  @Test
  void leavesAnExistingTopicAsItIs() throws Exception {
    kafka.topics.put("c.shop.b", new NewTopic("c.shop.b", 3, (short) 1));

    run(LONG);

    assertEquals(List.of("c.shop.a", "c.shop.c", "c.dlq"), kafka.requested);
    assertEquals(3, kafka.partitions().get("c.shop.b"));
  }

  @Test
  void acceptsATopicThatAnotherConnectorCreatedMeanwhile() {
    kafka.otherIsFaster = true;

    run(LONG);

    assertEquals(4, kafka.requested.size());
  }

  @Test
  void opensNoClientWithoutTopics() {
    for (String topics : new String[] {null, "", " , "}) {
      config.put(TopicPrep.TOPICS, topics);
      if (topics == null) {
        config.remove(TopicPrep.TOPICS);
      }
      TopicPrep.run(
          config,
          settings -> {
            throw new AssertionError("opened a client");
          },
          LONG,
          LONG);
    }
  }

  @Test
  void usesTheDefaultForACountThatIsNoNumber() {
    config.put(TopicPrep.PARTITIONS, "c.shop.a:x,c.shop.b,:4,,c.shop.c:3");

    Map<String, NewTopic> plan = TopicPrep.plan(config);

    assertEquals(2, plan.get("c.shop.a").numPartitions());
    assertEquals(2, plan.get("c.shop.b").numPartitions());
    assertEquals(3, plan.get("c.shop.c").numPartitions());
  }

  @Test
  void asksAgainAfterAFailureThatPasses() {
    kafka.unlisted = new TimeoutException("no answer");
    kafka.failures.add(new ThrottlingQuotaExceededException("throttled"));

    run(LONG);

    assertEquals(
        List.of("c.shop.a", "c.shop.a", "c.shop.b", "c.shop.c", "c.dlq"), kafka.requested);
  }

  @Test
  void theLimitIsForOneMoreTopicAndNotForAll() {
    // Each topic is refused for a part of the limit; together they take longer than it.
    kafka.refusedFor = Duration.ofMillis(300);
    long start = System.nanoTime();

    run(Duration.ofMillis(1000));

    assertTrue(System.nanoTime() - start >= Duration.ofMillis(1200).toNanos());
  }

  @Test
  void givesUpWhenNoTopicFollowsWithinTheLimit() {
    kafka.refusedFor = LONG;

    ConnectException e = assertThrows(ConnectException.class, () -> run(Duration.ofMillis(50)));

    assertTrue(e.getMessage().contains("throttled"), e.getMessage());
    assertTrue(kafka.closed);
  }

  @Test
  void aRefusedNameFailsAtOnceAndIsNamed() {
    kafka.failures.add(new InvalidTopicException("collides"));

    ConnectException e = assertThrows(ConnectException.class, () -> run(LONG));

    assertTrue(e.getMessage().startsWith("Kafka refused to create the CDC topic c.shop.a:"));
    assertEquals(1, kafka.requested.size());
  }

  @Test
  void aMissingPermissionFailsAtOnceAndIsNamed() {
    TopicAuthorizationException denied = new TopicAuthorizationException("denied");
    kafka.failures.add(denied);

    ConnectException e = assertThrows(ConnectException.class, () -> run(LONG));

    assertTrue(e.getMessage().contains("create the CDC topic c.shop.a."), e.getMessage());
    assertTrue(e.getMessage().contains("kafka-cluster:CreateTopic"));
    assertSame(denied, e.getCause());
    assertEquals(1, kafka.requested.size());
  }

  @Test
  void aMissingPermissionToReadTheTopicsFailsAtOnceToo() {
    kafka.unreadable = new TopicAuthorizationException("denied");

    ConnectException e = assertThrows(ConnectException.class, () -> run(LONG));

    assertTrue(e.getMessage().contains("read the CDC topics."), e.getMessage());
    assertSame(kafka.unreadable, e.getCause());
  }

  @Test
  void anInterruptEndsTheWait() throws Exception {
    kafka.refusedFor = LONG;
    ConnectException[] thrown = new ConnectException[1];
    Thread connector =
        new Thread(
            () ->
                thrown[0] =
                    assertThrows(
                        ConnectException.class,
                        () -> TopicPrep.run(config, kafka::open, LONG, LONG)));
    connector.start();
    connector.interrupt();
    connector.join(10_000);

    assertFalse(connector.isAlive());
    assertEquals("Stopped while creating the CDC topics", thrown[0].getMessage());
    assertTrue(kafka.closed);
  }

  /** One broker in memory that can refuse to create a topic. Only what TopicPrep asks it. */
  private static final class Kafka implements InvocationHandler {

    final Map<String, NewTopic> topics = new HashMap<>();
    final List<String> requested = new ArrayList<>();
    final Deque<RuntimeException> failures = new ArrayDeque<>();
    final Map<String, Long> firstAsked = new HashMap<>();
    Map<String, Object> settings;
    Duration refusedFor = Duration.ZERO;
    RuntimeException unlisted;
    RuntimeException unreadable;
    boolean otherIsFaster;
    boolean closed;

    Admin open(Map<String, Object> settings) {
      this.settings = settings;
      return (Admin)
          Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[] {Admin.class}, this);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object invoke(Object admin, Method method, Object[] args) throws Exception {
      switch (method.getName()) {
        case "listTopics":
          return list();
        case "createTopics":
          assertEquals(1, ((Collection<NewTopic>) args[0]).size());
          return create(((Collection<NewTopic>) args[0]).iterator().next());
        case "describeTopics":
          return describe((Collection<String>) args[0]);
        case "close":
          closed = true;
          return null;
        default:
          throw new UnsupportedOperationException(method.toString());
      }
    }

    private ListTopicsResult list() throws ReflectiveOperationException {
      Map<String, TopicListing> found = new HashMap<>();
      topics.keySet().forEach(name -> found.put(name, new TopicListing(name, null, false)));
      Constructor<ListTopicsResult> result =
          ListTopicsResult.class.getDeclaredConstructor(KafkaFuture.class);
      result.setAccessible(true);
      RuntimeException failure = unlisted;
      unlisted = null;
      return result.newInstance(answer(found, failure));
    }

    private CreateTopicsResult create(NewTopic topic) {
      requested.add(topic.name());
      long now = System.nanoTime();
      long asked = firstAsked.computeIfAbsent(topic.name(), name -> now);
      RuntimeException failure = null;
      if (now - asked < refusedFor.toNanos()) {
        failure = new ThrottlingQuotaExceededException("throttled");
      } else if (!failures.isEmpty()) {
        failure = failures.remove();
      } else {
        topics.put(topic.name(), topic);
        failure = otherIsFaster ? new TopicExistsException("exists") : null;
      }
      return new CreateTopicsResult(Map.of(topic.name(), answer(null, failure))) {};
    }

    private DescribeTopicsResult describe(Collection<String> names) {
      Map<String, KafkaFuture<TopicDescription>> answers = new HashMap<>();
      for (String name : names) {
        answers.put(name, answer(new TopicDescription(name, false, List.of()), unreadable));
      }
      return new DescribeTopicsResult(null, answers) {};
    }

    private static <T> KafkaFuture<T> answer(T value, RuntimeException failure) {
      KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
      if (failure == null) {
        future.complete(value);
      } else {
        future.completeExceptionally(failure);
      }
      return future;
    }

    Map<String, Integer> partitions() {
      Map<String, Integer> partitions = new HashMap<>();
      topics.forEach((name, topic) -> partitions.put(name, topic.numPartitions()));
      return partitions;
    }
  }
}
