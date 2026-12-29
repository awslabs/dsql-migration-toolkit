// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Debezium's JSON of an hstore as PostgreSQL 16 prints the value itself. */
class HstoreTextTest {

  @Test
  void theTextIsPostgresqls() {
    assertEquals("", HstoreText.of("{}"));
    assertEquals("\"a\"=>\"1\"", HstoreText.of("{\"a\":\"1\"}"));
    assertEquals("\"a\"=>\"1\", \"bb\"=>NULL", HstoreText.of("{\"bb\":null,\"a\":\"1\"}"));
    assertEquals("\"\"=>\"\", \"n\"=>\"NULL\"", HstoreText.of("{\"n\":\"NULL\",\"\":\"\"}"));
  }

  @Test
  void keysAreInTheOrderOfTheirLengthInBytesThenOfTheirBytes() {
    // e-acute is two bytes, so it follows every key of one byte and precedes the three of a
    // Hangul syllable.
    assertEquals(
        "\"B\"=>\"1\", \"a\"=>\"2\", \"b\"=>\"3\", \"aa\"=>\"4\", \"\u00e9\"=>\"5\","
            + " \"\ud55c\"=>\"6\"",
        HstoreText.of(
            "{\"\ud55c\":\"6\",\"aa\":\"4\",\"b\":\"3\",\"\u00e9\":\"5\",\"a\":\"2\",\"B\":\"1\"}"));
  }

  @Test
  void onlyAQuoteAndABackslashAreEscaped() {
    assertEquals(
        "\"q\\\"\\\\\"=>\"l\n\t\r\b\f\u0001/,=> \"",
        HstoreText.of("{\"q\\\"\\\\\":\"l\\n\\t\\r\\b\\f\\u0001\\/,=> \"}"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "[]", "{\"a\":1}", "{\"a\":\"1\"", "{\"a\":\"1\"}x", "{\"a\":\"\\u00zz\"}"})
  void anythingElseIsRefused(String json) {
    assertThrows(RuntimeException.class, () -> HstoreText.of(json));
  }
}
