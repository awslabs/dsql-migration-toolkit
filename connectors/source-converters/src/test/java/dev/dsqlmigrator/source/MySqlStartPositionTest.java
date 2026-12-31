// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class MySqlStartPositionTest {

  private static final String A = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
  private static final String B = "4e11fa47-71ca-11e1-9e33-c80aa9429562";
  private static final Map<String, String> PARTITION = Map.of("server", "shop");

  /** The stored offset is kept only when it is at the start position or after it. */
  @ParameterizedTest
  @CsvSource({
    "binlog.000042,     100, binlog.000042,     200, true",
    "binlog.000042,     100, binlog.000042,     100, true",
    "binlog.000042,     100, binlog.000042,      50, false",
    "binlog.000042,     100, binlog.000099,       1, true",
    "binlog.000042,     100, binlog.000001,     999, false",
    // the number gets longer
    "binlog.999999,     500, binlog.1000000,      1, true",
    "binlog.1000000,     10, binlog.999999,     999, false",
    // the same number in a file of another name
    "binlog.000042,     100, other.000042,      200, false",
    // names without a number are compared as text
    "binlog.a,          100, binlog.b,            1, true",
    "binlog.b,          100, binlog.a,          999, false",
  })
  void byFileAndPosition(String file, long pos, String storedFile, long storedPos, boolean kept) {
    Map<String, Object> stored = Map.of("file", storedFile, "pos", storedPos, "event", 3L);
    check(stored, start(file, pos, null), kept);
  }

  /** The stored file number is lower in every row, as on a server that took over. */
  @ParameterizedTest
  @CsvSource({
    "A:1-9,              A:1-9:12,          true",
    "A:1-9,              'A:1-20,B:1-3',    true",
    "A:1-5:7-9,          A:1-9,             true",
    "'A:1-9,\nB:1-3',    'A:1-9,B:1-4',     true",
    "'A:1-9,\nB:1-3',    A:1-99,            false",
    "A:1-9,              A:1-8,             false",
    "A:1-9,              B:1-99,            false",
    // the file and position decide when the sets say nothing
    "A:1-9,              A:1-9,             false",
    "A:1-9,              ,                  false",
    ",                   A:1-9,             false",
    "A:tag:1-9,          A:1-99,            false",
  })
  void byGtidSet(String from, String stored, boolean kept) {
    Map<String, Object> offset = new HashMap<>(Map.of("file", "binlog.000001", "pos", 7L));
    if (stored != null) {
      offset.put("gtids", uuids(stored));
    }
    check(offset, start("binlog.000042", 100, from == null ? null : uuids(from)), kept);
  }

  /** Both carry the last set of a server that no longer uses GTIDs. */
  @Test
  void equalGtidSetsLeaveItToTheFileAndPosition() {
    MySqlStartPosition start = start("binlog.000042", 100, A + ":1-9");
    check(Map.of("file", "binlog.000042", "pos", 900L, "gtids", A + ":1-9"), start, true);
    check(Map.of("file", "binlog.000042", "pos", 99L, "gtids", A + ":1-9"), start, false);
  }

  @Test
  void startsAtThePositionWithoutAStoredOffset() {
    MySqlStartPosition start = start("binlog.000042", 100, A + ":1-9,\n" + B + ":1");
    Map<String, Object> expected =
        Map.of("file", "binlog.000042", "pos", 100L, "gtids", A + ":1-9,\n" + B + ":1");
    assertEquals(expected, start.choose(null));
    assertEquals(expected, start.choose(Map.of()));
    assertEquals(expected, start.choose(Map.of("server_id", 7L)));
  }

  /** Nothing of an older offset is left: its skips and its snapshot mark would lose changes. */
  @Test
  void debeziumReadsThePositionAsAStreamingOffset() {
    Map<String, Object> older = new HashMap<>(Map.of("file", "binlog.000001", "pos", 7L));
    older.putAll(Map.of("row", 5L, "event", 3L, "snapshot", true, "gtids", A + ":1-2"));
    MySqlConnectorConfig config =
        new MySqlConnectorConfig(Configuration.from(Map.of("topic.prefix", "shop")));
    MySqlOffsetContext read =
        new MySqlOffsetContext.Loader(config)
            .load(start("binlog.000042", 100, null).choose(older));
    assertEquals("binlog.000042", read.getSource().binlogFilename());
    assertEquals(100, read.getSource().binlogPosition());
    assertEquals(0, read.eventsToSkipUponRestart());
    assertEquals(0, read.rowsToSkipUponRestart());
    assertEquals(false, read.isSnapshotRunning());
    assertNull(read.gtidSet());
  }

  @Test
  void theContextAnswersForEveryPartitionAndKeepsTheRest() {
    SourceTaskContext runtime = context(Map.of());
    SourceTaskContext wrapped = MySqlStartPosition.wrap(runtime, config("binlog.000042", "100", ""));
    Map<String, Object> expected = Map.of("file", "binlog.000042", "pos", 100L);
    assertEquals(
        Map.of(PARTITION, expected), wrapped.offsetStorageReader().offsets(List.of(PARTITION)));
    assertEquals(expected, wrapped.offsetStorageReader().offset(PARTITION));
    assertSame(runtime.configs(), wrapped.configs());

    Map<String, Object> later = Map.of("file", "binlog.000043", "pos", 4L);
    wrapped = MySqlStartPosition.wrap(context(later), config("binlog.000042", "100", ""));
    assertSame(later, wrapped.offsetStorageReader().offsets(List.of(PARTITION)).get(PARTITION));
  }

  @Test
  void withoutAPositionTheContextIsTheRuntimes() {
    SourceTaskContext runtime = context(Map.of());
    assertSame(runtime, MySqlStartPosition.wrap(runtime, Configuration.empty()));
    assertSame(runtime, MySqlStartPosition.wrap(runtime, config(" ", "", "")));
  }

  @ParameterizedTest
  @CsvSource({"''", "abc", "1.5"})
  void aPositionThatIsNoNumberIsNamed(String pos) {
    Configuration config = config("binlog.000042", pos, "");
    ConnectException e =
        assertThrows(ConnectException.class, () -> MySqlStartPosition.wrap(context(null), config));
    assertEquals("start.position.pos must be a number, not '" + pos + "'", e.getMessage());
  }

  private static void check(Map<String, Object> stored, MySqlStartPosition start, boolean kept) {
    Map<String, Object> chosen = start.choose(stored);
    if (kept) {
      assertSame(stored, chosen);
    } else {
      assertEquals(start.choose(null), chosen);
    }
  }

  private static String uuids(String set) {
    return set.replace("A:", A + ":").replace("B:", B + ":");
  }

  private static MySqlStartPosition start(String file, long pos, String gtids) {
    return new MySqlStartPosition(config(file, String.valueOf(pos), gtids == null ? "" : gtids));
  }

  private static Configuration config(String file, String pos, String gtids) {
    return Configuration.from(
        Map.of(
            "start.position.file", file,
            "start.position.pos", pos,
            "start.position.gtids", gtids));
  }

  private static SourceTaskContext context(Map<String, Object> stored) {
    Map<String, String> configs = Map.of("name", "source");
    return new SourceTaskContext() {
      @Override
      public Map<String, String> configs() {
        return configs;
      }

      @Override
      public OffsetStorageReader offsetStorageReader() {
        return new OffsetStorageReader() {
          @Override
          public <T> Map<String, Object> offset(Map<String, T> partition) {
            return stored;
          }

          // As the runtime does: a partition without an offset has no entry or a null one.
          @Override
          public <T> Map<Map<String, T>, Map<String, Object>> offsets(
              Collection<Map<String, T>> partitions) {
            Map<Map<String, T>, Map<String, Object>> found = new HashMap<>();
            if (stored != null && !stored.isEmpty()) {
              partitions.forEach(partition -> found.put(partition, stored));
            }
            return found;
          }
        };
      }
    };
  }
}
