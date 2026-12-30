// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * ValueRange: which column of a row Aurora DSQL refused with 22003 / 22001 cannot hold its
 * value, judged as core/value_range.py judges it (the shared verdict table is
 * value_range_contract.tsv, byte-identical to tests/fixtures/value_range_contract.tsv), and the
 * note the dead letter carries. Pure: no database.
 */
package dev.dsqlmigrator.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class ValueRangeTest {

  private static final ValueRange.ColumnRange N186 =
      ValueRange.ColumnRange.of("numeric", null, null, null);
  private static final ValueRange.ColumnRange INT4 =
      ValueRange.ColumnRange.of("integer", null, 32, 0);
  private static final ValueRange.ColumnRange VC5 =
      ValueRange.ColumnRange.of("character varying", 5, null, null);

  private static ChangeEvent upsert(List<String> columns, Object... values) {
    return ChangeEvent.upsert(
        "app.t", columns, Arrays.asList(values), List.of(columns.get(0)), List.of(1L), 0L);
  }

  private static List<String> named(
      ChangeEvent event, Map<String, ValueRange.ColumnRange> ranges, String sqlState) {
    return ValueRange.unfitColumns(event, ranges, sqlState).stream()
        .map(u -> u.column() + " " + u.typeSql())
        .toList();
  }

  private static boolean out(Object value, ValueRange.ColumnRange range, String sqlState) {
    return !named(upsert(List.of("v"), value), Map.of("v", range), sqlState).isEmpty();
  }

  // --- The shared contract --------------------------------------------------------------------

  // \\uXXXX and \\UXXXXXXXX stand for one character (test_value_range_contract decodes them so).
  private static final Pattern ESCAPE =
      Pattern.compile("\\\\u([0-9A-Fa-f]{4})|\\\\U([0-9A-Fa-f]{8})");

  private static String unescape(String text) {
    Matcher m = ESCAPE.matcher(text);
    StringBuilder out = new StringBuilder();
    while (m.find()) {
      String hex = m.group(1) != null ? m.group(1) : m.group(2);
      String character = Character.toString(Integer.parseInt(hex, 16));
      m.appendReplacement(out, Matcher.quoteReplacement(character));
    }
    m.appendTail(out);
    return out.toString();
  }

  private static Integer intOrNull(String field) {
    return "-".equals(field) ? null : Integer.valueOf(field);
  }

  /** An int as the sink binds it: a Long when it fits one, else a BigInteger. */
  private static Object integer(String text) {
    BigInteger big = new BigInteger(text);
    return big.bitLength() < 64 ? (Object) big.longValueExact() : big;
  }

  /**
   * The verdict table shared with the Full Load. Columns: data_type,
   * character_maximum_length, numeric_precision, numeric_scale, sqlstate, value_kind
   * (int|decimal|double|string), value, expected (fit, or out and the type the note names).
   */
  @Test
  void sharedValueRangeContract() throws Exception {
    InputStream in = ValueRangeTest.class.getResourceAsStream("/value_range_contract.tsv");
    assertNotNull(in, "value_range_contract.tsv missing from src/test/resources");
    int rows = 0;
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
      String line;
      boolean header = true;
      while ((line = reader.readLine()) != null) {
        if (line.isBlank() || line.startsWith("#")) {
          continue;
        }
        if (header) {
          header = false;
          assertEquals(
              "data_type\tcharacter_maximum_length\tnumeric_precision\tnumeric_scale\tsqlstate"
                  + "\tvalue_kind\tvalue\texpected",
              line);
          continue;
        }
        String[] f = line.split("\t", -1);
        assertEquals(8, f.length, line);
        ValueRange.ColumnRange range =
            ValueRange.ColumnRange.of(f[0], intOrNull(f[1]), intOrNull(f[2]), intOrNull(f[3]));
        Object value =
            switch (f[5]) {
              case "int" -> integer(f[6]);
              case "decimal" -> new BigDecimal(f[6]);
              case "double" -> Double.valueOf(f[6]);
              case "string" -> unescape(f[6]);
              default -> throw new AssertionError("unknown value_kind: " + line);
            };
        Map<String, ValueRange.ColumnRange> ranges =
            range == null ? Map.of() : Map.of("v", range);
        List<ValueRange.Unfit> unfit =
            assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> ValueRange.unfitColumns(upsert(List.of("v"), value), ranges, f[4]));
        String verdict = unfit.isEmpty() ? "fit" : "out " + unfit.get(0).typeSql();
        assertTrue(unfit.size() <= 1, line);
        assertEquals(f[7], verdict, line);
        rows++;
      }
    }
    assertTrue(rows >= 60, "contract has only " + rows + " rows");
  }

  // --- The rules the contract cannot carry (Java-only value types) ----------------------------

  @Test
  void charactersAreCountedInCodePointsNotUtf16Units() {
    String fiveEmoji = "\uD83D\uDE00".repeat(5);
    assertEquals(10, fiveEmoji.length()); // String.length() says 10: it must not decide
    assertFalse(out(fiveEmoji, VC5, "22001"));
    assertTrue(out(fiveEmoji + "\uD83D\uDE00", VC5, "22001"));
    // Spaces beyond n are cut silently; any other character beyond n is refused.
    assertFalse(out(fiveEmoji + "   ", VC5, "22001"));
    assertTrue(out("abcde \u00a0", VC5, "22001"));
    // A value the sink does not bind as a string is never judged as one.
    assertFalse(out(new byte[10], VC5, "22001"));
  }

  @Test
  void hugeAndTinyExponentsAreDecidedWithoutBuildingTheirDigits() {
    BigDecimal huge = new BigDecimal("1E+999999999");
    BigDecimal tiny = new BigDecimal("1E-999999999");
    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> {
          assertTrue(out(huge, N186, "22003"));
          assertTrue(out(huge.negate(), INT4, "22003"));
          assertFalse(out(tiny, N186, "22003"));
          assertFalse(out(tiny, INT4, "22003"));
          assertFalse(
              out(tiny.negate(), ValueRange.ColumnRange.of("numeric", null, 3, 0), "22003"));
        });
  }

  @Test
  void aFloatIsJudgedByItsShortestDecimalAndRoundedForAnInteger() {
    // A numeric column is sent the shortest decimal. Into an integer column a float is rounded
    // half to even, as a double is.
    assertTrue(out(1e30f, N186, "22003"));
    assertFalse(out(123456.7f, N186, "22003"));
    assertFalse(out(Float.POSITIVE_INFINITY, N186, "22003"));
    assertTrue(out(3e9f, INT4, "22003"));
    assertTrue(out(Float.NaN, INT4, "22003"));
    assertFalse(out(1.5f, INT4, "22003"));
  }

  @Test
  void everyIntegerTypeTheSinkBindsIsRangeChecked() {
    ValueRange.ColumnRange int2 = ValueRange.ColumnRange.of("smallint", null, 16, 0);
    assertFalse(out((short) 1, int2, "22003"));
    assertTrue(out(40000, int2, "22003"));
    assertTrue(out(40000L, int2, "22003"));
    assertFalse(out((byte) 127, int2, "22003"));
    ValueRange.ColumnRange int8 = ValueRange.ColumnRange.of("bigint", null, 64, 0);
    assertTrue(out(BigInteger.TWO.pow(64), int8, "22003"));
    assertFalse(out(BigInteger.TWO.pow(62), int8, "22003"));
    assertFalse(out(BigInteger.valueOf(7), int2, "22003"));
    // A BigDecimal rounds half away from zero; a whole one in range fits.
    assertTrue(out(new BigDecimal("32767.5"), int2, "22003"));
    assertFalse(out(new BigDecimal("-32768.4"), int2, "22003"));
    assertTrue(out(new BigDecimal("-32768.5"), int2, "22003"));
    // A Boolean (a MySQL BIT(1) bound as 0/1) is no number here; text is the one it spells.
    assertFalse(out(Boolean.TRUE, int2, "22003"));
    assertTrue(out("40000", int2, "22003"));
    assertTrue(out("-" + "9".repeat(100), int2, "22003"));
    assertFalse(out("4e4", int2, "22003")); // no integer literal: Aurora DSQL's 22P02
    assertTrue(out("1e100", N186, "22003"));
  }

  @Test
  void everyColumnThatCannotHoldItsValueIsNamedInColumnOrder() {
    // Aurora DSQL reports only the first (measured live): the rules name each one.
    Map<String, ValueRange.ColumnRange> ranges = new HashMap<>();
    ranges.put("id", ValueRange.ColumnRange.of("bigint", null, 64, 0));
    ranges.put("qty", INT4);
    ranges.put("amount", N186);
    ranges.put("code", VC5);
    ranges.put("small", ValueRange.ColumnRange.of("smallint", null, 16, 0));
    ChangeEvent row =
        upsert(
            List.of("id", "qty", "note", "amount", "small", "code"),
            1L, 2147483648L, "x".repeat(50), new BigDecimal("1E+20"), 40000L, "abcdefgh");
    List<String> all =
        List.of(
            "qty integer", "amount numeric(18,6)", "small smallint", "code character varying(5)");
    assertEquals(all, named(row, ranges, "22003"));
    assertEquals(all, named(row, ranges, "22001")); // whichever value it reported first
    // Any other SQLSTATE, a delete, a NULL and a column the catalog lacks name none.
    assertEquals(List.of(), named(row, ranges, "54000"));
    assertEquals(List.of(), named(row, ranges, null));
    assertEquals(
        List.of(),
        named(ChangeEvent.delete("app.t", List.of("id"), List.of(1L), 0L), ranges, "22003"));
    assertEquals(List.of(), named(upsert(List.of("id", "qty"), 1L, null), ranges, "22003"));
    assertEquals(List.of(), named(upsert(List.of("id", "other"), 1L, 1e300), ranges, "22003"));
    assertEquals(List.of(), named(row, Map.of(), "22003"));
  }

  @Test
  void aLongColumnNameMatchesItsStoredForm() {
    String longName = "x".repeat(70);
    assertEquals("x".repeat(63), ValueRange.storedName(longName));
    assertEquals(
        List.of(longName + " numeric(18,6)"),
        named(
            upsert(List.of(longName), new BigDecimal("1E+20")),
            Map.of("x".repeat(63), N186),
            "22003"));
    // Cut on a character boundary: 21 three-byte characters are 63 bytes, a 22nd is dropped.
    String hangul = "\uD55C".repeat(22);
    assertEquals("\uD55C".repeat(21), ValueRange.storedName(hangul));
    assertEquals("short", ValueRange.storedName("short"));
    assertNull(ValueRange.storedName(null));
  }

  @Test
  void theCatalogRowMapsToARange() {
    assertEquals("numeric(18,6)", N186.typeSql());
    assertEquals(
        "numeric(18,6)", ValueRange.ColumnRange.of("numeric", null, 18, 6).typeSql());
    assertEquals("numeric(10,0)", ValueRange.ColumnRange.of("numeric", null, 10, null).typeSql());
    assertEquals("integer", INT4.typeSql());
    assertEquals(Short.MAX_VALUE, ValueRange.ColumnRange.of(" SMALLINT ", null, 16, 0).high());
    assertEquals("character varying(5)", VC5.typeSql());
    assertEquals("character(3)", ValueRange.ColumnRange.of("character", 3, null, null).typeSql());
    // Not judged: unbounded strings, other types, a scale information_schema cannot render.
    assertNull(ValueRange.ColumnRange.of("character varying", null, null, null));
    assertNull(ValueRange.ColumnRange.of("character", 0, null, null));
    assertNull(ValueRange.ColumnRange.of("text", null, null, null));
    assertNull(ValueRange.ColumnRange.of("real", null, 24, null));
    assertNull(ValueRange.ColumnRange.of("numeric", null, 10, 65534));
    assertNull(ValueRange.ColumnRange.of("numeric", null, 0, 0));
    assertNull(ValueRange.ColumnRange.of(null, null, null, null));
  }

  // --- The note and the defusing of the server's words ----------------------------------------

  @Test
  void theNoteIsWrittenInTheFullLoadsFormat() {
    // core/value_range.py unfit_column_note writes these exact strings, and its parser reads
    // them back (test_cdc_dlq).
    assertEquals("", ValueRange.note(List.of()));
    assertEquals(
        " [column: \"amount\" numeric(18,6)]",
        ValueRange.note(List.of(new ValueRange.Unfit("amount", "numeric(18,6)"))));
    assertEquals(
        " [columns: \"we\"\"ird\" integer, \"x], y\" character varying(5)]",
        ValueRange.note(
            List.of(
                new ValueRange.Unfit("we\"ird", "integer"),
                new ValueRange.Unfit("x], y", "character varying(5)"))));
  }

  @Test
  void aNoteShapedServerMessageIsDefused() {
    assertEquals(
        "invalid input syntax for type integer: \"(column: \"a\" integer]\"",
        ValueRange.defuse("invalid input syntax for type integer: \"[column: \"a\" integer]\""));
    assertEquals("x (columns: y", ValueRange.defuse("x [columns: y"));
    // Anything else is kept as it is, the constraint suffix included.
    assertEquals(
        "numeric field overflow [constraint: c]",
        ValueRange.defuse("numeric field overflow [constraint: c]"));
    assertEquals("", ValueRange.defuse(null));
  }

  @Test
  void theCatalogReadIsTheFullLoadsAndNotTheValueFitOne() {
    assertEquals(
        "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
            + "numeric_scale FROM information_schema.columns WHERE table_schema = ? AND "
            + "table_name = ?",
        ValueRange.CATALOG_SQL);
    assertEquals(
        "SELECT column_name, data_type, numeric_precision, "
            + "COALESCE(numeric_scale, datetime_precision) "
            + "FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
        ValueFit.CATALOG_SQL);
  }
}
