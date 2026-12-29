// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;

/**
 * MySQL's own text of the values Debezium's MySQL connector spells in another way: an ENUM or SET
 * label, and a JSON document. Full Load writes MySQL's text, and so does the sink.
 */
final class MySqlText {

  private MySqlText() {}

  /**
   * The ENUM label that {@code option} stands for. Debezium takes a column's labels from the text
   * of a statement (SHOW CREATE TABLE, and later the ALTER TABLE a user runs), undoes only its
   * quotes, and puts a backslash before each comma: {@code a\,b} is the label {@code a,b}, and
   * {@code C:\\new} is {@code C:\new}.
   */
  static String enumLabel(String option) {
    return option.indexOf('\\') < 0 ? option : unescaped(option.replace("\\,", ","));
  }

  /**
   * As {@link #enumLabel} for the labels of a SET value, which commas separate: a label cannot
   * hold one, so none has a backslash before it.
   */
  static String setLabels(String options) {
    return options.indexOf('\\') < 0 ? options : unescaped(options);
  }

  /** {@code text} with MySQL's string escapes read. */
  private static String unescaped(String text) {
    StringBuilder out = new StringBuilder(text.length());
    int i = 0;
    while (i < text.length()) {
      char c = text.charAt(i++);
      if (c != '\\' || i == text.length()) {
        out.append(c);
        continue;
      }
      char next = text.charAt(i++);
      switch (next) {
        case 'n' -> out.append('\n');
        case 'r' -> out.append('\r');
        case 't' -> out.append('\t');
        case 'b' -> out.append('\b');
        case '0' -> out.append('\0');
        case 'Z' -> out.append('\u001A');
        // MySQL keeps the backslash of \% and \_. Debezium has already read \' as a quote, so the
        // backslash before one here is the label's own (written \\'' in the statement).
        case '%', '_', '\'' -> out.append('\\').append(next);
        default -> out.append(next);
      }
    }
    return out.toString();
  }

  /**
   * {@code json} -- a JSON document as Debezium writes it -- as MySQL prints it: a space after
   * each comma and colon, and each DOUBLE by its shortest digits ({@code 0.0005}, where Debezium
   * writes {@code 0.0005000000000000000104083408558608425664715468883514404296875}). Everything
   * else, and a document already in MySQL's form, is unchanged. One pass over the text.
   *
   * <p>Two DOUBLEs stay as Debezium writes them, because the document also spells an integer or a
   * DECIMAL so: a whole number under 2^64 ({@code 10000000}, MySQL's {@code 10000000.0}) and one
   * whose shortest digits Debezium wrote out ({@code 100000000000000000000}, MySQL's
   * {@code 1e20}).
   */
  static String json(String json) {
    int length = json.length();
    StringBuilder out = new StringBuilder(length + length / 8 + 16);
    int i = 0;
    while (i < length) {
      char c = json.charAt(i);
      if (c == '"') {
        int end = stringEnd(json, i);
        out.append(json, i, end);
        i = end;
      } else if (c == ',' || c == ':') {
        out.append(c).append(' ');
        i++;
        while (i < length && json.charAt(i) == ' ') {
          i++;
        }
      } else if (c == '-' || c >= '0' && c <= '9') {
        int end = i + 1;
        while (end < length && isNumberPart(json.charAt(end))) {
          end++;
        }
        appendNumber(out, json, i, end);
        i = end;
      } else {
        out.append(c);
        i++;
      }
    }
    return out.toString();
  }

  /** The index after the string that starts at {@code start}. */
  private static int stringEnd(String json, int start) {
    int i = start + 1;
    while (i < json.length()) {
      char c = json.charAt(i++);
      if (c == '\\') {
        i++;
      } else if (c == '"') {
        return i;
      }
    }
    return json.length();
  }

  private static boolean isNumberPart(char c) {
    return c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' || c == 'e' || c == 'E';
  }

  // A DOUBLE's exact digits differ from its shortest ones only from 17 digits on; the longest,
  // the least DOUBLE's, take 1,076 characters with their zeros and one more for the sign.
  private static final int MIN_EXACT_LENGTH = 17;
  private static final int MAX_EXACT_LENGTH = 1_077;
  private static final BigDecimal TWO_TO_64 = new BigDecimal(BigInteger.ONE.shiftLeft(64));

  private static void appendNumber(StringBuilder out, String json, int start, int end) {
    int length = end - start;
    if (length >= MIN_EXACT_LENGTH && length <= MAX_EXACT_LENGTH) {
      String shortest = doubleText(json.substring(start, end));
      if (shortest != null) {
        out.append(shortest);
        return;
      }
    }
    out.append(json, start, end);
  }

  /**
   * MySQL's text of the DOUBLE whose exact digits {@code number} spells, or {@code null} when it
   * spells no DOUBLE for certain (an integer or a DECIMAL) or already has MySQL's digits.
   */
  private static String doubleText(String number) {
    BigDecimal exact;
    try {
      exact = new BigDecimal(number);
    } catch (NumberFormatException e) {
      return null;
    }
    double value = Math.abs(exact.doubleValue());
    // Debezium writes the exact digits only below 1e-3 and from 1e7 on.
    if (value == 0.0 || Double.isInfinite(value) || value >= 1e-3 && value < 1e7) {
      return null;
    }
    BigDecimal magnitude = exact.abs();
    if (magnitude.compareTo(TWO_TO_64) < 0 && number.indexOf('.') < 0) {
      return null; // an integer has as many digits
    }
    if (new BigDecimal(value).compareTo(magnitude) != 0) {
      return null;
    }
    BigDecimal shortest = shortest(value);
    if (shortest.compareTo(magnitude) == 0) {
      return null;
    }
    // MySQL's rule: plain digits with at most 14 zeros after the decimal point, and for a whole
    // number with at most 15 digits; else an exponent with no '+' and no zero before it.
    int point = shortest.precision() - shortest.scale();
    String sign = exact.signum() < 0 ? "-" : "";
    if (point >= -14 && (point <= 15 || shortest.scale() > 0)) {
      return sign + shortest.toPlainString();
    }
    String digits = shortest.unscaledValue().toString();
    String fraction = digits.length() == 1 ? "" : "." + digits.substring(1);
    return sign + digits.charAt(0) + fraction + "e" + (point - 1);
  }

  /**
   * The shortest decimal that reads back as {@code value}. MySQL counts one exactly half way to
   * the next DOUBLE ({@code 1e23}); PostgreSQL's rule does not, and has a digit more.
   */
  private static BigDecimal shortest(double value) {
    BigDecimal exact = new BigDecimal(value);
    BigDecimal shortest = DebeziumTypeConverter.shortestDecimal(value, false).stripTrailingZeros();
    for (int digits = 1; digits < shortest.precision(); digits++) {
      BigDecimal shorter = exact.round(new MathContext(digits, RoundingMode.HALF_EVEN));
      if (shorter.doubleValue() == value) {
        return shorter.stripTrailingZeros();
      }
    }
    return shortest;
  }
}
