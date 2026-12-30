// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.debezium.data.SpecialValueDecimal;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.OptionalInt;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PostgresValueConverterTest {

  private static final int INET = 869;
  private static final int BPCHAR = 1042;
  private static final int BIT = 1560;
  private static final int VARBIT = 1562;
  private static final int NUMERIC = 1700;
  private static final String SOURCE_TYPE = "__debezium.source.column.type";
  private static final String UNAVAILABLE = "__debezium_unavailable_value";

  private static TestColumn column(
      int nativeType, String typeName, Integer length, Integer scale, boolean optional) {
    return new TestColumn("shop.orders", "v", nativeType, typeName,
        length == null ? OptionalInt.empty() : OptionalInt.of(length),
        scale == null ? OptionalInt.empty() : OptionalInt.of(scale), optional);
  }

  private static TestColumn.Registered listed(TestColumn column) {
    return column.with(new PostgresValueConverter(), "text.columns", "shop\\.orders\\.(v|w)");
  }

  private static TestColumn.Registered notListed(TestColumn column) {
    return column.with(new PostgresValueConverter(), "text.columns", "shop\\.orders\\.w");
  }

  // ------------------------------------------------------------------ bit varying

  @Test
  void aListedBitVaryingIsSentAsItsDigits() {
    for (TestColumn column : List.of(column(VARBIT, "varbit", 8, null, true),
        column(VARBIT, "varbit", Integer.MAX_VALUE, null, true),
        column(VARBIT, "flags", 8, null, true))) {
      TestColumn.Registered made = listed(column);
      assertEquals(Schema.Type.STRING, made.builder.type());
      assertEquals("io.debezium.data.Bits", made.builder.name());
      assertEquals("0010", made.convert("0010"));
      assertEquals("", made.convert(""));
      assertNull(made.convert(null));
      assertNull(notListed(column));
    }
  }

  @Test
  void aBitVaryingThatIsNotGivenHasTheDefaultOfItsColumn() {
    TestColumn.Registered made = listed(column(VARBIT, "varbit", 8, null, false));
    assertEquals("", made.convert(null));
    assertEquals("101", made.convert(new byte[] {5})); // Debezium's form of a DEFAULT
    made.builder.defaultValue("101");
    assertEquals("101", made.convert(null));
  }

  // ------------------------------------------------------------------ numeric

  @ParameterizedTest
  @ValueSource(ints = {0, 131089})
  void aListedNumericWithoutAPrecisionKeepsItsZeros(int length) {
    TestColumn.Registered made = listed(column(NUMERIC, "numeric", length, 0, true));
    assertEquals("io.debezium.data.VariableScaleDecimal", made.builder.name());
    assertNumber("1.500", made.convert(new SpecialValueDecimal(new BigDecimal("1.500"))));
    assertNumber("-2.50", made.convert(new BigDecimal("-2.50")));
    assertNumber("100000", made.convert(new BigDecimal("1E+5")));
    assertNull(made.convert(null));
  }

  private static void assertNumber(String text, Object sent) {
    Struct struct = (Struct) sent;
    assertEquals(text, new BigDecimal(
        new BigInteger(struct.getBytes("value")), struct.getInt32("scale")).toPlainString());
    assertNull(struct.getString("text"));
  }

  @Test
  void whatIsNoNumberIsInTheText() {
    TestColumn.Registered made = listed(column(NUMERIC, "amount", 0, null, true));
    assertText("NaN", made.convert(SpecialValueDecimal.NOT_A_NUMBER));
    assertText("Infinity", made.convert(SpecialValueDecimal.POSITIVE_INF));
    assertText("-Infinity", made.convert(SpecialValueDecimal.NEGATIVE_INF));
    assertText(UNAVAILABLE, made.convert(new Object()));
  }

  private static void assertText(String text, Object sent) {
    Struct struct = (Struct) sent;
    assertEquals(text, struct.getString("text"));
    assertNull(struct.getBytes("value"));
  }

  @Test
  void aNumericWithAPrecisionOrOutsideTheListStaysWithDebezium() {
    assertNull(listed(column(NUMERIC, "numeric", 12, 2, true)));
    assertNull(listed(column(NUMERIC, "numeric", 5, 0, true)));
    assertNull(notListed(column(NUMERIC, "numeric", 0, null, true)));
    assertNull(column(NUMERIC, "numeric", 0, null, true).with(new PostgresValueConverter()));
  }

  @Test
  void aKeyOnlyBeforeImageOfANotNullNumericHasAValue() {
    assertNumber("0", listed(column(NUMERIC, "numeric", 0, null, false)).convert(null));
  }

  // ------------------------------------------------------------------ the list

  /** After ALTER TABLE, pgoutput's decoder gives one sign-extended character for each byte. */
  @ParameterizedTest
  @ValueSource(strings = {"pär", "가격", "price"})
  void aNameIsMatchedAlsoAsTheDecoderSpellsIt(String name) {
    StringBuilder spelled = new StringBuilder();
    for (byte b : name.getBytes(StandardCharsets.UTF_8)) {
      spelled.append((char) b);
    }
    for (String given : List.of(name, spelled.toString())) {
      TestColumn column = new TestColumn("shop.orders", given, NUMERIC, "numeric",
          OptionalInt.of(131089), OptionalInt.of(0), true);
      assertNotNull(column.with(
          new PostgresValueConverter(), "text.columns", "shop\\.orders\\." + name), given);
      assertNull(column.with(
          new PostgresValueConverter(), "text.columns", "shop\\.orders\\." + name + "2"), given);
    }
  }

  // ------------------------------------------------------------------ domains

  @Test
  void aDomainCarriesTheNameOfItsBaseType() {
    TestColumn.Registered inet = notListed(column(INET, "address", null, null, true));
    assertEquals("INET", inet.builder.parameters().get(SOURCE_TYPE));
    assertEquals("192.0.2.1", inet.convert("192.0.2.1"));

    TestColumn.Registered code = notListed(column(BPCHAR, "code", 10, null, true));
    assertEquals("BPCHAR", code.builder.parameters().get(SOURCE_TYPE));
    assertEquals("ab        ", code.convert("ab        "));
    assertEquals(UNAVAILABLE, code.convert(new Object()));
    assertNull(code.convert(null));

    TestColumn.Registered flag = notListed(column(BIT, "flag", 1, null, true));
    assertEquals("BIT", flag.builder.parameters().get(SOURCE_TYPE));
    assertEquals(true, flag.convert("1"));
    assertEquals(false, flag.convert("0"));
    assertNull(flag.convert(null));
  }

  @Test
  void aKeyOnlyBeforeImageOfANotNullDomainHasAValue() {
    assertEquals("", notListed(column(BPCHAR, "code", 10, null, false)).convert(null));
    assertEquals(false, notListed(column(BIT, "flag", 1, null, false)).convert(null));
  }

  @Test
  void everyOtherTypeStaysWithDebezium() {
    assertNull(listed(column(BIT, "bit", 1, null, true)));
    assertNull(listed(column(BIT, "flags", 8, null, true)));
    assertNull(listed(column(BPCHAR, "bpchar", 10, null, true)));
    assertNull(listed(column(INET, "inet", null, null, true)));
    assertNull(listed(column(25, "text", null, null, true)));
  }

  // ------------------------------------------------------------------ values not expected

  @Test
  void aValueThatIsNotExpectedIsSentAsText() {
    Object[] odd = {5, List.of(1), true, new byte[] {2}, new byte[0], "x"};
    for (TestColumn column : List.of(column(VARBIT, "varbit", 8, null, true),
        column(NUMERIC, "numeric", 0, null, true), column(BPCHAR, "code", 10, null, true),
        column(INET, "address", null, null, true), column(BIT, "flag", 1, null, true))) {
      TestColumn.Registered made = listed(column);
      for (Object value : odd) {
        assertNotNull(made.convert(value));
      }
    }
    assertText("x", listed(column(NUMERIC, "numeric", 0, null, true)).convert("x"));
    assertArrayEquals(new Object[] {"5", "[1]", "1"}, new Object[] {
        listed(column(VARBIT, "varbit", 8, null, true)).convert(5),
        listed(column(VARBIT, "varbit", 8, null, true)).convert(List.of(1)),
        listed(column(VARBIT, "varbit", 8, null, true)).convert(true)});
  }
}
