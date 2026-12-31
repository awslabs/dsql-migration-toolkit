// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.gtid.MySqlGtidSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.source.TransactionContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Where a MySQL connector starts: at the position in its configuration, unless the offset that
 * Kafka holds for it is already there or further.
 *
 * <p>The position is the point the Full Load read the tables at. Debezium would start at the
 * current end of the binary log when it finds no offset, and lose every change in between.
 *
 * <p>This decides at every start of the task and writes nothing to Kafka. Until the connector has
 * stored an offset, a restart begins at the position again.
 */
final class MySqlStartPosition {

  static final String FILE = "start.position.file";
  static final String POS = "start.position.pos";
  static final String GTIDS = "start.position.gtids";

  private static final Logger LOG = LoggerFactory.getLogger(MySqlStartPosition.class);

  private final String file;
  private final long pos;
  private final String gtids;

  MySqlStartPosition(Configuration config) {
    file = config.getString(FILE).trim();
    gtids = config.getString(GTIDS, "").trim();
    String number = config.getString(POS, "").trim();
    try {
      pos = Long.parseLong(number);
    } catch (NumberFormatException e) {
      throw new ConnectException(POS + " must be a number, not '" + number + "'", e);
    }
  }

  /** The context for Debezium. It is {@code context} itself when no position is configured. */
  static SourceTaskContext wrap(SourceTaskContext context, Configuration config) {
    if (config.getString(FILE, "").isBlank()) {
      return context;
    }
    MySqlStartPosition start = new MySqlStartPosition(config);
    return new SourceTaskContext() {
      @Override
      public Map<String, String> configs() {
        return context.configs();
      }

      @Override
      public OffsetStorageReader offsetStorageReader() {
        return start.reader(context.offsetStorageReader());
      }

      @Override
      public TransactionContext transactionContext() {
        return context.transactionContext();
      }
    };
  }

  private OffsetStorageReader reader(OffsetStorageReader stored) {
    return new OffsetStorageReader() {
      @Override
      public <T> Map<String, Object> offset(Map<String, T> partition) {
        return choose(stored.offset(partition));
      }

      @Override
      public <T> Map<Map<String, T>, Map<String, Object>> offsets(
          Collection<Map<String, T>> partitions) {
        Map<Map<String, T>, Map<String, Object>> found = stored.offsets(partitions);
        Map<Map<String, T>, Map<String, Object>> chosen = new HashMap<>();
        partitions.forEach(partition -> chosen.put(partition, choose(found.get(partition))));
        return chosen;
      }
    };
  }

  Map<String, Object> choose(Map<String, Object> stored) {
    if (stored == null || stored.isEmpty()) {
      LOG.info("No stored CDC position. Starting at {}.", this);
      return offset();
    }
    String at = stored.get("file") + ":" + stored.get("pos");
    if (reachedBy(stored)) {
      LOG.info("Continuing at the stored CDC position {}. The start position was {}.", at, this);
      return stored;
    }
    LOG.info("The stored CDC position {} is before the start position. Starting at {}.", at, this);
    return offset();
  }

  /**
   * GTID sets decide when they differ: they stay comparable on another server, whose binary log
   * files have other numbers. Equal sets do not say that the server uses GTIDs. After GTIDs were
   * turned off, both sides still carry the last set, and only the file and position move on.
   */
  private boolean reachedBy(Map<String, Object> stored) {
    MySqlGtidSet from = gtidSet(gtids);
    MySqlGtidSet to = gtidSet(stored.get("gtids"));
    if (from != null && to != null && !from.equals(to)) {
      return from.isContainedWithin(to);
    }
    Object storedFile = stored.get("file");
    Object storedPos = stored.get("pos");
    if (storedFile == null || storedPos == null) {
      return false;
    }
    return storedFile.equals(file)
        ? Long.parseLong(storedPos.toString()) >= pos
        : isLater(storedFile.toString(), file);
  }

  /** By number: the number gets longer after {@code .999999}. */
  private static boolean isLater(String a, String b) {
    long first = fileNumber(a);
    long second = fileNumber(b);
    return first < 0 || second < 0 ? a.compareTo(b) > 0 : first > second;
  }

  private static long fileNumber(String name) {
    String suffix = name.substring(name.lastIndexOf('.') + 1);
    return suffix.length() < name.length() && suffix.matches("[0-9]{1,18}")
        ? Long.parseLong(suffix)
        : -1;
  }

  /** Null when there is none, or when it has a form this Debezium version cannot read. */
  private static MySqlGtidSet gtidSet(Object text) {
    if (text == null || text.toString().isBlank()) {
      return null;
    }
    try {
      return new MySqlGtidSet(text.toString());
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * The position as an offset of Debezium. It has no rows or events to skip and no snapshot mark,
   * unlike a stored one: those mean nothing at another position.
   */
  private Map<String, Object> offset() {
    return gtids.isEmpty()
        ? Map.of("file", file, "pos", pos)
        : Map.of("file", file, "pos", pos, "gtids", gtids);
  }

  @Override
  public String toString() {
    return file + ":" + pos + (gtids.isEmpty() ? "" : " with a GTID set");
  }
}
