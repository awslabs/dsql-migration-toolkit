// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class MySqlJsonTextTest {

  private static String mysql80(String hex) {
    return MySqlJsonText.of(HexFormat.of().parseHex(hex), false);
  }

  private static String mysql57(String hex) {
    return MySqlJsonText.of(HexFormat.of().parseHex(hex), true);
  }

  /**
   * The bytes of MySQL 8.0's binary log and what the same server prints for the document, without
   * the space after each comma and colon.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '\0', textBlock = """
      0400|null
      0203000d00040100040200040000|[true,false,null]
      0200000400|[]
      0000000400|{}
      0c00|""
      00020032001200010013000100021400050100616202001e00000a00001a00010010000b000100020c00630000040000000400|{"a":[{"c":[]},{}],"b":1}
      0c1461225c2f080c0a0d091f7f20ed959c20f09f9880|"a\\"\\\\/\\b\\f\\n\\r\\t\\u001f\u007f 한 😀"
      00010018000b0005000c10006b3a312c3207612c20623a2063|{"k:1,2":"a, b: c"}
      020700250005000005ffff05ff7f050080071900071d0007210000800000ffff000000000100|[0,-1,32767,-32768,32768,65535,65536]
      0204001c0006ffff0810000814000818000000010000000080ffffffff|[65535,65536,2147483648,4294967295]
      08005ed0b2|3000000000
      020400280007100007140009180009200000000080ffffff7f00000080000000000000000000000080|[-2147483648,2147483647,2147483648,-9223372036854775808]
      0affffffffffffffff|18446744073709551615
      02060046000b16000b1e000b26000b2e000b36000b3e00000000000000f03f000000000000008000000000d0126341fca9f1d24d62403f00003426f56b0c43f64ae1c7022dc544|[1.0,-0.0,10000000.0,0.0005,1e15,2e23]
      02040030000b10000b18000b20000b28000000901ec4bcd642340f63bab4697b4301000000000000001656e79eaf03d23c|[100000000000000.0,1.2345678901234566e17,5e-324,0.000000000000001]
      0205003b000b13000b1b000b23000b2b000b33009a9999999999b93f333333333333d33ffca9f1d24d62603f9a9999999999f13fabaaaaaaaaaa4040|[0.1,0.3,0.002,1.1,33.333333333333336]
      02030027000f0d000f13000f1900f60403028132f60403027ffaf60c15037ffffffef204c72dff84|[1.50,-0.05,-1234567890.123]
      0202001e000f0a000f14000a08000000000044b2190c0820a107053144b219|["2024-01-02","2024-01-02 03:04:05.500000"]
      0202001e000f0a000f14000b0800000005310600000b08b090f1b1feffffff|["99:04:05.000000","-00:05:14.946000"]
      02070034000f19000f1e0006e8070c22000f24000c27000f2a000f03414141fc020102016110010102c3a9070878e00109724cb319|["base64:type15:QUFB","base64:type252:AQI=",2024,"a","base64:type16:AQ==","é","2024-05-06 07:08:09.123000"]
      02010009000f07000f00|["base64:type15:"]
      """)
  void aDocumentHasTheTextThatMySqlPrints(String binary, String printed) {
    assertEquals(printed, mysql80(binary));
  }

  @Test
  void mysql57PrintsAWholeDoubleWithoutItsZeroAndAVarbinaryAsBase64() {
    String ones = "0202001a000b0a000b1200000000000000f03f000000000000f03f";
    assertEquals("[1,1]", mysql57(ones));
    assertEquals("[1.0,1.0]", mysql80(ones));
    String varbinary = "02030019000f0d000f13000f1600100492dff488fd0141100108";
    assertEquals(
        "[\"base64:type16:kt/0iA==\",\"base64:type253:QQ==\",\"base64:type16:CA==\"]",
        mysql57(varbinary));
    assertEquals("[\"base64:type16:kt/0iA==\",\"A\",\"base64:type16:CA==\"]", mysql80(varbinary));
  }

  @Test
  void aBinaryValueOverALineOfBase64HasAnEscapedLineBreakInBothVersions() {
    String line = "\"base64:type15:" + "A".repeat(76);
    assertEquals(line + "\"", mysql80("0f0f39" + "00".repeat(57)));
    assertEquals(line + "\\nAA==\"", mysql80("0f0f3a" + "00".repeat(58)));
    assertEquals(line + "\\nAA==\"", mysql57("0f0f3a" + "00".repeat(58)));
  }

  /** A document over 64 KB: offsets of 4 bytes, and 32-bit integers in the entry itself. */
  @Test
  void aLargeDocumentKeepsItsUnsignedIntegers() {
    assertEquals("[3000000000,-70000,70000,\"x\"]", mysql80(
        "03" + "04000000" + "1e000000"
            + "08005ed0b2" + "0790eefeff" + "0870110100" + "0c1c000000" + "0178"));
    assertEquals("{\"k\":4294967295}", mysql80(
        "01" + "01000000" + "14000000" + "13000000" + "0100" + "08ffffffff" + "6b"));
  }

  @Test
  void aNotNullColumnWithoutAValueIsNull() {
    assertEquals("null", mysql80(""));
  }

  @Test
  void oneHundredLevelsAreReadAndNotOneMore() {
    assertEquals("[".repeat(100) + "]".repeat(100), MySqlJsonText.of(nested(100), false));
    assertThrows(IllegalArgumentException.class, () -> MySqlJsonText.of(nested(101), false));
  }

  private static byte[] nested(int levels) {
    byte[] out = new byte[1 + 7 * (levels - 1) + 4];
    out[0] = 2;
    for (int level = 0; level < levels - 1; level++) {
      int at = 1 + 7 * level;
      out[at] = 1;
      out[at + 4] = 2;
      out[at + 5] = 7;
    }
    return out;
  }

  /** 60 arrays that hold the next one twice would be 2^60 values. */
  @Test
  void damagedOffsetsDoNotRepeatTheSameValuesForever() {
    int levels = 60;
    byte[] binary = new byte[1 + 10 * levels + 4];
    binary[0] = 2;
    for (int level = 0; level < levels; level++) {
      int at = 1 + 10 * level;
      binary[at] = 2;
      binary[at + 4] = 2;
      binary[at + 5] = 10;
      binary[at + 7] = 2;
      binary[at + 8] = 10;
    }
    assertThrows(IllegalArgumentException.class, () -> MySqlJsonText.of(binary, false));
  }

  /** 100 entries that share one string: a large document of this kind would fill the memory. */
  @Test
  void damagedOffsetsDoNotRepeatALongStringForEveryEntry() {
    String document = "02" + "6400" + "9501" + "0c3001".repeat(100) + "64" + "61".repeat(100);
    assertThrows(IllegalArgumentException.class, () -> mysql80(document));
  }

  @Test
  void aDocumentOfControlCharactersIsSixTimesAsLongAndRead() {
    assertEquals("[\"" + "\\u0001".repeat(100) + "\",true]", mysql80(
        "02" + "0200" + "6f00" + "0c0a00" + "040100" + "64" + "01".repeat(100)));
  }

  @ParameterizedTest
  @CsvSource({
      "0c0561", // a string that ends after the document
      "0f0f0561", // a binary value that does
      "0203000d000401", // an array that does
      "0c01ff", // not UTF-8
      "0403", "0e00", // an unknown literal and an unknown type
      "02010009000fff7f00", // an offset outside the document
      "0b000000000000f87f", // not a number
  })
  void bytesThatAreNoDocumentAreRefused(String binary) {
    assertThrows(RuntimeException.class, () -> mysql80(binary));
    assertThrows(RuntimeException.class, () -> mysql57(binary));
  }

  /** Double.toString gives 4.9E-324 and, before Java 19, 1.9999999999999998E23. */
  @Test
  void aDoubleHasItsShortestDigits() {
    assertEquals("5E-324", MySqlJsonText.shortest(Double.MIN_VALUE).toString());
    assertEquals("2E+23", MySqlJsonText.shortest(2e23).stripTrailingZeros().toString());
    assertEquals(Double.MAX_VALUE, MySqlJsonText.shortest(Double.MAX_VALUE).doubleValue());
  }
}
