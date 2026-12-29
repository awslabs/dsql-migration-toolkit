// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 * Which column of a refused row cannot hold its value: pure, offline unit-tested
 * (ValueRangeTest). The catalog read that feeds it lives in DsqlSinkTask and runs only for a row
 * Aurora DSQL already refused.
 */
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * The column a {@code 22003} or {@code 22001} never names: a port of the Full Load's
 * core/value_range.py, judged the same way (the shared verdict table is
 * tests/fixtures/value_range_contract.tsv, byte-identical to this module's test resource).
 *
 * <p>Aurora DSQL refuses a number outside its column's range with {@code 22003} "numeric field
 * overflow" or "integer out of range", and a string longer than its {@code varchar(n)} /
 * {@code char(n)} with {@code 22001} "value too long for type character varying(n)". Neither
 * names the column, and with two such values in one row only the first is reported (measured
 * live). So once a row has been refused, the sink judges each of its values against the
 * table's column types and names each column that cannot hold its value (the first six), in a
 * note the control plane reads ({@code [column: "amount" numeric(18,6)]}). Names and types only,
 * never a value (Property 7).
 *
 * <p>The rules, as Aurora DSQL applies them (measured live): a number into {@code numeric(p,s)}
 * is rounded half away from zero to {@code s} places and must then be below {@code 10^(p-s)};
 * a {@code double} is first rendered to 15 significant digits; NaN fits any numeric and
 * +/-Infinity none; a {@code double} into an integer column is rounded half to even
 * ({@code rint}) and a NaN or infinite one is out of range, a {@code BigDecimal} rounded half
 * away from zero; a string is measured in characters (code points, not UTF-16 units), and
 * characters beyond {@code n} that are all spaces are cut silently; a string for a number column
 * is the number it spells (plugin v61 sends it untyped), and a {@code float} for one is its
 * shortest decimal (sent so since v62).
 */
final class ValueRange {

  private ValueRange() {}

  static final String OUT_OF_RANGE_SQLSTATE = "22003";
  static final String TOO_LONG_SQLSTATE = "22001";

  /**
   * The bounded catalog statement for one table, the Full Load's
   * (core/target_introspector.py {@code _COLUMN_VALUE_LIMITS_SQL}): names bound as parameters.
   */
  static final String CATALOG_SQL =
      "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
          + "numeric_scale FROM information_schema.columns WHERE table_schema = ? AND "
          + "table_name = ?";

  // Aurora DSQL stores a numeric declared without precision and scale as numeric(18,6).
  private static final int DEFAULT_PRECISION = 18;
  private static final int DEFAULT_SCALE = 6;
  private static final int DSQL_MAX_SCALE = 1000;
  // Every |value| >= 10^20 is outside bigint (|bigint| < 9.3 * 10^18), whatever its rounding.
  private static final int INTEGRAL_MAX_DIGITS = 19;
  // PostgreSQL's float8_numeric renders a double with DBL_DIG significant digits.
  private static final MathContext FLOAT8_DIGITS = new MathContext(15, RoundingMode.HALF_EVEN);
  // A catalog name is at most 63 bytes (PostgreSQL's NAMEDATALEN - 1).
  private static final int PG_NAME_MAX_BYTES = 63;

  /** What one column can hold: a number's precision and scale, an integer range, a length. */
  enum Kind {
    NUMERIC,
    INTEGRAL,
    CHARACTERS
  }

  /**
   * One Aurora DSQL column, for telling which value it refused. {@code typeSql} is the type as
   * the note names it.
   */
  record ColumnRange(
      Kind kind, String typeSql, int precision, int scale, long low, long high, int length) {

    /**
     * The range of one {@code information_schema.columns} row, or {@code null} for any other
     * type. A numeric with no precision is Aurora DSQL's default numeric(18,6). A scale outside
     * 0..1000 is unknown, and so is an unbounded {@code varchar}/{@code bpchar}: neither is
     * judged.
     */
    static ColumnRange of(
        String dataType, Integer characterLength, Integer precision, Integer scale) {
      String base = dataType == null ? "" : dataType.trim().toLowerCase(Locale.ROOT);
      switch (base) {
        case "smallint":
          return new ColumnRange(Kind.INTEGRAL, base, 0, 0, Short.MIN_VALUE, Short.MAX_VALUE, 0);
        case "integer":
          return new ColumnRange(
              Kind.INTEGRAL, base, 0, 0, Integer.MIN_VALUE, Integer.MAX_VALUE, 0);
        case "bigint":
          return new ColumnRange(Kind.INTEGRAL, base, 0, 0, Long.MIN_VALUE, Long.MAX_VALUE, 0);
        case "numeric":
          int p = DEFAULT_PRECISION;
          int s = DEFAULT_SCALE;
          if (precision != null) {
            p = precision;
            s = scale == null ? 0 : scale;
            if (p < 1 || s < 0 || s > DSQL_MAX_SCALE) {
              return null;
            }
          }
          return new ColumnRange(Kind.NUMERIC, "numeric(" + p + "," + s + ")", p, s, 0, 0, 0);
        case "character varying", "character":
          if (characterLength == null || characterLength < 1) {
            return null;
          }
          return new ColumnRange(
              Kind.CHARACTERS, base + "(" + characterLength + ")", 0, 0, 0, 0, characterLength);
        default:
          return null;
      }
    }
  }

  /** One column that cannot hold its value, and its type as the note names it. */
  record Unfit(String column, String typeSql) {}

  /**
   * Each column of {@code event} whose value its Aurora DSQL column cannot hold, in the
   * event's column order. Pure; never throws for a value it cannot judge (it fits).
   *
   * <p>For a {@code 22003} or a {@code 22001} every column is judged, whatever its kind: Aurora
   * DSQL reports only the first value it refuses, so a row with a number out of range and a
   * string too long names both. Any other code, and a delete, name none. {@code ranges} is
   * keyed by the name the catalog stores (63 bytes at most).
   */
  static List<Unfit> unfitColumns(
      ChangeEvent event, Map<String, ColumnRange> ranges, String sqlState) {
    List<Unfit> out = new ArrayList<>();
    if (event == null || event.isDelete() || ranges == null || ranges.isEmpty()) {
      return out;
    }
    if (!OUT_OF_RANGE_SQLSTATE.equals(sqlState) && !TOO_LONG_SQLSTATE.equals(sqlState)) {
      return out;
    }
    List<String> columns = event.columns();
    List<Object> values = event.values();
    int n = Math.min(columns.size(), values.size());
    for (int i = 0; i < n; i++) {
      Object value = values.get(i);
      if (value == null) {
        continue;
      }
      String column = columns.get(i);
      ColumnRange range = ranges.get(storedName(column));
      if (range == null) {
        continue;
      }
      if (!fits(value, range)) {
        out.add(new Unfit(column, range.typeSql()));
      }
    }
    return out;
  }

  /** Whether {@code range}'s column holds {@code value} (a value not judged here fits). */
  static boolean fits(Object value, ColumnRange range) {
    return switch (range.kind()) {
      case CHARACTERS -> charactersFit(value, range.length());
      case INTEGRAL -> integralFits(value, range.low(), range.high());
      case NUMERIC -> {
        BigDecimal number;
        if (value instanceof String s && INFINITE_TEXT.matcher(s.strip()).matches()) {
          yield false; // Infinity fits none
        }
        if (value instanceof Double d) {
          if (d.isNaN()) {
            yield true; // NaN fits any numeric
          }
          if (d.isInfinite()) {
            yield false; // Infinity fits none
          }
          number = new BigDecimal(d).round(FLOAT8_DIGITS);
        } else if (value instanceof Float f) {
          if (!Float.isFinite(f)) {
            yield true; // the driver's answer to one is not known
          }
          number = new BigDecimal(DebeziumTypeConverter.shortestDecimalText(f));
        } else {
          number = exactNumber(value);
        }
        yield number == null || numericFits(number, range.precision(), range.scale());
      }
    };
  }

  /** {@code value} as the exact number the sink binds, or {@code null} when it is not one. */
  private static BigDecimal exactNumber(Object value) {
    if (value instanceof BigDecimal bd) {
      return bd;
    }
    if (value instanceof BigInteger bi) {
      return new BigDecimal(bi);
    }
    if (value instanceof Long || value instanceof Integer || value instanceof Short
        || value instanceof Byte) {
      return BigDecimal.valueOf(((Number) value).longValue());
    }
    if (value instanceof String s) {
      return decimalText(s);
    }
    return null;
  }

  private static final Pattern INFINITE_TEXT =
      Pattern.compile("[+-]?inf(inity)?", Pattern.CASE_INSENSITIVE);
  private static final Pattern INTEGER_TEXT = Pattern.compile("[+-]?[0-9]+");

  /**
   * The number {@code text} spells, as Aurora DSQL reads text sent untyped for a numeric column
   * (spaces around it and {@code _} between digits allowed), or {@code null} when it spells no
   * finite one.
   */
  static BigDecimal decimalText(String text) {
    try {
      return new BigDecimal(text.strip().replace("_", ""));
    } catch (NumberFormatException notANumber) {
      return null;
    }
  }

  /** The exponent of {@code v}'s leading digit (Python's {@code Decimal.adjusted()}). */
  private static long adjusted(BigDecimal v) {
    return (long) v.precision() - v.scale() - 1;
  }

  /**
   * PostgreSQL's numeric(p,s) check, which Aurora DSQL's DETAIL quotes: rounded half away
   * from zero to {@code scale} places, the value must be under 10^(p-s) in absolute value.
   * Decided from the exponent first, so a huge or tiny one (1E+999999999, 1E-999999999)
   * never builds its digits.
   */
  static boolean numericFits(BigDecimal value, int precision, int scale) {
    if (value.signum() == 0) {
      return true;
    }
    long limit = (long) precision - scale;
    long exponent = adjusted(value);
    if (exponent >= limit) {
      return false;
    }
    if (exponent < -(long) scale - 1) {
      return true; // under half a unit of the last place: it rounds to 0
    }
    BigDecimal rounded = value.setScale(scale, RoundingMode.HALF_UP);
    return rounded.signum() == 0 || adjusted(rounded) < limit;
  }

  /**
   * An integer column's range check, as PostgreSQL casts each bound type: a {@code double} or
   * {@code float} is rounded half to even ({@code rint}) and a NaN or infinite one is out of
   * range; a {@code BigDecimal} is rounded half away from zero; a string must be an integer
   * literal (any other is a 22P02, never this 22003).
   */
  static boolean integralFits(Object value, long low, long high) {
    if (value instanceof Long || value instanceof Integer || value instanceof Short
        || value instanceof Byte) {
      long v = ((Number) value).longValue();
      return low <= v && v <= high;
    }
    BigDecimal whole;
    if (value instanceof Double || value instanceof Float) {
      double d = ((Number) value).doubleValue();
      if (!Double.isFinite(d)) {
        return false;
      }
      whole = new BigDecimal(Math.rint(d)); // exact: a double near 2^63 is not a long
    } else if (value instanceof BigInteger bi) {
      whole = new BigDecimal(bi);
    } else if (value instanceof BigDecimal bd) {
      if (bd.signum() == 0) {
        return true;
      }
      if (adjusted(bd) > INTEGRAL_MAX_DIGITS) {
        return false; // never build the integer of a huge exponent (1E+999999999)
      }
      if (adjusted(bd) < -1) {
        return true; // under 0.1 in absolute value: it rounds to 0
      }
      whole = bd.setScale(0, RoundingMode.HALF_UP);
    } else if (value instanceof String s && INTEGER_TEXT.matcher(s.strip()).matches()) {
      whole = new BigDecimal(s.strip());
    } else {
      return true;
    }
    return whole.compareTo(BigDecimal.valueOf(low)) >= 0
        && whole.compareTo(BigDecimal.valueOf(high)) <= 0;
  }

  /**
   * {@code varchar(n)}/{@code char(n)}: a string over {@code n} characters (code points) is
   * refused unless every character beyond {@code n} is a space (PostgreSQL then truncates it).
   */
  static boolean charactersFit(Object value, int length) {
    if (!(value instanceof String s)) {
      return true;
    }
    if (s.length() <= length || s.codePointCount(0, s.length()) <= length) {
      return true;
    }
    int cut = s.offsetByCodePoints(0, length);
    for (int i = cut; i < s.length(); i++) {
      if (s.charAt(i) != ' ') {
        return false;
      }
    }
    return true;
  }

  /**
   * {@code name} as the catalog stores it: UTF-8 cut to 63 bytes on a character boundary. The
   * one rule every catalog comparison of the sink uses, because pgjdbc sends a bound name
   * whole while Aurora DSQL cuts one written in a statement. Allocates only when it cuts (the
   * value-fit guard calls it per number).
   */
  static String storedName(String name) {
    if (name == null) {
      return null;
    }
    int bytes = 0;
    int end = 0;
    while (end < name.length()) {
      int cp = name.codePointAt(end);
      int width = cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4; // its UTF-8 bytes
      if (bytes + width > PG_NAME_MAX_BYTES) {
        break;
      }
      bytes += width;
      end += Character.charCount(cp);
    }
    return end == name.length() ? name : name.substring(0, end);
  }

  /**
   * The suffix naming the columns in a dead-letter reason, in core/value_range.py's format
   * ({@code unfit_column_note}): {@code  [column: "amount" numeric(18,6)]} for one,
   * {@code  [columns: "a" integer, "b" numeric(10,2)]} for several, each name quoted as
   * PostgreSQL quotes an identifier (a {@code "} doubled); {@code ""} for none.
   */
  static String note(List<Unfit> columns) {
    if (columns == null || columns.isEmpty()) {
      return "";
    }
    StringBuilder out =
        new StringBuilder(columns.size() == 1 ? " [column: " : " [columns: ");
    for (int i = 0; i < columns.size(); i++) {
      if (i > 0) {
        out.append(", ");
      }
      Unfit u = columns.get(i);
      out.append('"').append(u.column().replace("\"", "\"\"")).append("\" ").append(u.typeSql());
    }
    return out.append(']').toString();
  }

  // The note's marker as the server's words may hold it: the text of a refused row can echo a
  // source VALUE (22P02 'invalid input syntax for type integer: "<value>"'), shaped like one.
  private static final Pattern SERVER_MARKER = Pattern.compile("\\[(columns?): ");

  /**
   * {@code text} -- the server's words for a refused row -- with every {@code [column: } /
   * {@code [columns: } spelled {@code (column: }, so a source value the server echoes never
   * reads as a note this class wrote (core/value_range.py {@code defuse_column_notes}). Pure.
   */
  static String defuse(String text) {
    return text == null ? "" : SERVER_MARKER.matcher(text).replaceAll("($1: ");
  }
}
