// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * MySQL's text of a label and of a JSON document. The first column of each case is what Debezium
 * 2.7.4 sent for the value in the second, both read from MySQL 8.0.
 */
class MySqlTextTest {

  static Stream<Arguments> labels() {
    return Stream.of(
        // The column as SHOW CREATE TABLE prints it: the labels at the start of CDC.
        Arguments.of("a\\,b", "a,b"),
        Arguments.of("a\\\\b", "a\\b"),
        Arguments.of("a'b", "a'b"),
        Arguments.of("a\\nb", "a\nb"),
        Arguments.of("a\\rb", "a\rb"),
        Arguments.of("a\tb", "a\tb"),
        Arguments.of("a\\0b", "a\0b"),
        Arguments.of("a%b", "a%b"),
        Arguments.of("a\"b", "a\"b"),
        Arguments.of("end\\\\", "end\\"),
        Arguments.of("\\\\", "\\"),
        Arguments.of("a\\\\nb", "a\\nb"),
        Arguments.of("a\\\\\\,b", "a\\,b"),
        Arguments.of("a\\'b", "a\\'b"),
        Arguments.of("a\\\\\\\\b", "a\\\\b"),
        Arguments.of("p\\\\%b", "p\\%b"),
        Arguments.of("\u00e9\ud55c", "\u00e9\ud55c"),
        Arguments.of("", ""),
        // An ALTER TABLE that ran after CDC started: the labels as the user wrote them.
        Arguments.of("c\\tb", "c\tb"),
        Arguments.of("c\\bb", "c\bb"),
        Arguments.of("c\\Zb", "c\u001Ab"),
        Arguments.of("c\\\"b", "c\"b"),
        Arguments.of("c\\xb", "cxb"),
        Arguments.of("c\\%b", "c\\%b"),
        Arguments.of("c\\_b", "c\\_b"),
        Arguments.of("d\\\\,b", "d,b"), // written 'd\,b'
        Arguments.of("c\\\\'d", "c\\'d"));
  }

  @ParameterizedTest
  @MethodSource("labels")
  void anEnumLabelIsTheOneMysqlStores(String sent, String label) {
    assertEquals(label, MySqlText.enumLabel(sent));
  }

  @Test
  void theLabelsOfASetStaySeparatedByCommas() {
    assertEquals("a\\b,a'b,a\nb", MySqlText.setLabels("a\\\\b,a'b,a\\nb"));
    // The comma after a label that ends in a backslash separates; it is no part of one.
    assertEquals("end\\,x", MySqlText.setLabels("end\\\\,x"));
    assertEquals("", MySqlText.setLabels(""));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      value = {
        "{\"a\":1,\"b\":[1,2.5,{\"c\":null}],\"s\":\"x, y: z\"}"
            + "|{\"a\": 1, \"b\": [1, 2.5, {\"c\": null}], \"s\": \"x, y: z\"}",
        "{\"k,1\":\"a\\\\\\\"b:c,d\",\"\\\\\":\"\"}|{\"k,1\": \"a\\\\\\\"b:c,d\", \"\\\\\": \"\"}",
        "{}|{}",
        "[]|[]",
        "\"a\"|\"a\"",
        "null|null",
        "[true,false,\"\\u001F\"]|[true, false, \"\\u001F\"]",
      })
  void separatorsHaveMysqlsSpace(String sent, String text) {
    assertEquals(text, MySqlText.json(sent));
  }

  @ParameterizedTest
  @CsvSource({
    "0.0005000000000000000104083408558608425664715468883514404296875, 0.0005",
    "-0.000100000000000000004792173602385929598312941379845142364501953125, -0.0001",
    "0.0000000999999999999999954748111825886258685613938723690807819366455078125, 0.0000001",
    "0.0000000004656612873077392578125, 0.0000000004656612873077393",
    "12345678.90000000037252902984619140625, 12345678.9",
    "-9999999999.9899997711181640625, -9999999999.99",
  })
  void aDoubleHasMysqlsDigits(String sent, String text) {
    assertEquals("{\"a\": " + text + "}", MySqlText.json("{\"a\":" + sent + "}"));
  }

  @Test
  void aVerySmallDoubleHasMysqlsExponent() {
    for (String text : new String[] {"5e-324", "2.2250738585072014e-308", "1.5e-16"}) {
      String sent = new BigDecimal(Double.parseDouble(text)).toPlainString();
      assertEquals("[" + text + ", -" + text + "]", MySqlText.json("[" + sent + ",-" + sent + "]"));
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "0", "-0.0", "5.0", "0.1", "9999999.5", "10000000.5", "123456.789",
        // An integer has as many digits as a DOUBLE of the same value.
        "10000000", "4611686018427387904", "-4611686018427387904", "18446744073709549568",
        "18446744073709551615",
        // A DECIMAL inside the document.
        "0.0005000000", "12345678901234567890.50000", "0.123456789012345678901234567890",
        "0.0005000000000000000104083408558608425664715468883514404296874",
        "0.500000000000000000000000000000", "100000000000000000000",
        // A whole DECIMAL from 2^64 on that is also a DOUBLE.
        "20000000000000004096", "18446744073709551616", "1180591620717411303424",
        "36893488147419103232", "-73786976294838206464.0", "99999999999999991611392",
        "42540766411282592856903984951653826560",
        // A DECIMAL fraction that is also a DOUBLE: at most 30 decimals, or below 16 from 1e7 on.
        "0.000000059604644775390625", "0.000000000931322574615478515625",
        "1059438285926254.25", "1234567890123.449951171875", "68719476736.123443603515625",
        // ...and one with a DOUBLE's digits and its column's zeros.
        "12345678.900000000372529029846191406250",
      })
  void aNumberThatIsNoDoubleForCertainIsUnchanged(String number) {
    assertEquals("[" + number + "]", MySqlText.json("[" + number + "]"));
  }

  @Test
  void aDocumentInMysqlsFormIsUnchanged() {
    String text = "{\"a\": 0.0005, \"b\": [1e20, 5e-324], \"s\": \"0.00050000000000000001\"}";
    assertEquals(text, MySqlText.json(text));
  }

  @Test
  void aLargeDocumentTakesTimeInProportionToItsLength() {
    StringBuilder sent = new StringBuilder("[");
    StringBuilder text = new StringBuilder("[");
    String number = new BigDecimal(0.0005).toPlainString();
    for (int i = 0; i < 100_000; i++) {
      sent.append(i == 0 ? "" : ",").append("\"\\\\\",").append(number);
      text.append(i == 0 ? "" : ", ").append("\"\\\\\", 0.0005");
    }
    String expected = text.append(']').toString();
    String document = sent.append(']').toString();
    assertTimeoutPreemptively(
        Duration.ofSeconds(20), () -> assertEquals(expected, MySqlText.json(document)));
  }

  @Test
  void aLabelWithNoBackslashIsNotCopied() {
    String label = "active";
    assertSame(label, MySqlText.enumLabel(label));
    assertSame(label, MySqlText.setLabels(label));
  }
}
