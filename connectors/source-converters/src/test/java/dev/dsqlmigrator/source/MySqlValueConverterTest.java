// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HexFormat;
import java.util.OptionalInt;
import java.util.Random;
import org.junit.jupiter.api.Test;

class MySqlValueConverterTest {

  private static final byte[] ONE_POINT_ZERO = HexFormat.of().parseHex("0b000000000000f03f");

  private static TestColumn column(String type) {
    return new TestColumn(
        "shop.orders", "v", -1, type, OptionalInt.empty(), OptionalInt.empty(), true);
  }

  private static TestColumn.Registered json(String... settings) {
    return column("JSON").with(new MySqlValueConverter(), settings);
  }

  @Test
  void onlyAJsonColumnIsConverted() {
    for (String type : new String[] {"VARCHAR", "BLOB", "ENUM", "DECIMAL", "JSONB"}) {
      assertNull(column(type).with(new MySqlValueConverter()), type);
    }
  }

  @Test
  void theSchemaIsTheOneOfDebezium() {
    TestColumn.Registered made = json();
    assertEquals("io.debezium.data.Json", made.builder.name());
    assertEquals(1, made.builder.version());
    assertNull(made.builder.parameters());
  }

  @Test
  void theServerVersionChoosesTheText() {
    assertEquals("1.0", json("server.version", "8.0").convert(ONE_POINT_ZERO));
    assertEquals("1", json("server.version", "5.7").convert(ONE_POINT_ZERO));
  }

  @Test
  void aSnapshotsTextAndNullStayAsTheyAre() {
    assertEquals("{\"a\": 1.0}", json().convert("{\"a\": 1.0}"));
    assertNull(json().convert(null));
  }

  @Test
  void aValueThatCannotBeReadBecomesATextThatNoColumnTakes() {
    String sent = (String) json().convert(HexFormat.of().parseHex("0c0561"));
    assertEquals("\0The JSON value in the binary log cannot be read", sent);
  }

  @Test
  void damagedBytesNeverThrow() {
    byte[] document = HexFormat.of().parseHex(
        "00020032001200010013000100021400050100616202001e00000a00001a00010010000b000100020c0063"
            + "0000040000000400");
    TestColumn.Registered json = json();
    Random random = new Random(1);
    for (int i = 0; i < 50_000; i++) {
      byte[] damaged = document.clone();
      for (int k = random.nextInt(4); k >= 0; k--) {
        damaged[random.nextInt(damaged.length)] = (byte) random.nextInt(256);
      }
      assertTrue(json.convert(damaged) instanceof String);
    }
  }
}
