// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** PostgreSQL's input rules of bytea; the cases were compared with PostgreSQL 16. */
class ByteaTextTest {

  private static void assertBytes(String hex, String text) {
    assertEquals(hex, HexFormat.of().formatHex(ByteaText.decode(text)), text);
  }

  @Test
  void hexadecimalDigitsArePairsWithWhiteSpaceBetween() {
    assertBytes("", "\\x");
    assertBytes("00ff", "\\x00fF");
    assertBytes("410a", "\\x 41\n\t\r0A ");
  }

  @Test
  void otherTextIsItsBytesWithTheEscapesRead() {
    assertBytes("", "");
    assertBytes("616263", "abc");
    assertBytes("c3a9ed959c", "\u00e9\ud55c");
    assertBytes("615c62", "a\\\\b");
    assertBytes("0001ff41", "\\000\\001\\377A");
    assertBytes("0131", "\\0011");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "\\x0", "\\xzz", "\\x4 1", "\\x41\u000B", "\\x\u0663\u0663", "\\X41", "a\\b", "\\", "\\1",
        "\\400", "\\08", "\\189",
      })
  void otherTextIsRefused(String text) {
    assertNull(ByteaText.decode(text));
  }

  @Test
  void theResultOfALongTextIsWhole() {
    String text = "ab".repeat(500_000);
    assertEquals(text, new String(ByteaText.decode(text), StandardCharsets.UTF_8));
    assertEquals(500_000, ByteaText.decode("\\x" + text).length);
  }
}
