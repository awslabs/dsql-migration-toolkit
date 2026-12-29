// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;

/**
 * The values Debezium's MySQL connector spells in another way than MySQL, an ENUM or SET label and
 * a JSON document, in MySQL's own text, which Full Load writes: as far as the event tells it.
 */
final class MySqlText {

  private MySqlText() {}

  /**
   * The ENUM label that {@code option} stands for. Debezium takes a column's labels from the text
   * of a statement (SHOW CREATE TABLE, and later the ALTER TABLE a user runs), undoes only its
   * quotes, and puts a backslash before each comma: {@code a\,b} is the label {@code a,b}, and
   * {@code C:\\new} is {@code C:\new}.
   *
   * <p>After an ALTER TABLE in a session with NO_BACKSLASH_ESCAPES the event looks the same, but
   * its backslashes are the label's own: such a label is read wrong ({@code \n} as a line break)
   * until the connector reads the table's definition again.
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
   * {@code json} -- a JSON document as Debezium writes it -- closer to MySQL's own text: a space
   * after each comma and colon, and a DOUBLE with a fraction by its shortest digits
   * ({@code 0.0005}, where Debezium writes
   * {@code 0.0005000000000000000104083408558608425664715468883514404296875}). Everything else,
   * and a document already in MySQL's form, is unchanged. One pass over the text.
   *
   * <p>These stay as Debezium writes them, because the document also spells an integer, a DECIMAL
   * or a string so ({@link #doubleText}): a whole DOUBLE ({@code 10000000}, MySQL's
   * {@code 10000000.0}), a DOUBLE from 1e7 on whose exact digits have fewer than 16 decimals, a
   * date or time ({@code "03:04:05"}, MySQL's {@code "03:04:05.000000"}), a BINARY or BIT value
   * (its base64 text without MySQL's {@code base64:type15:}), and an escaped control character
   * (hexadecimal digits in upper case, MySQL's are in lower case).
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

  // The shortest and the longest number that is rewritten: eight digits and 16 decimals, and the
  // least DOUBLE's 1,074 decimals, each with its point, and the zero and the sign of the latter.
  private static final int MIN_EXACT_LENGTH = 25;
  private static final int MAX_EXACT_LENGTH = 1_077;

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
   * can as well be a DECIMAL or an integer.
   *
   * <p>A whole number can always be one, and so can a fraction with as many decimals as a DECIMAL
   * column takes (30). Nearly every DOUBLE below 1e-3 has more. One from 1e7 on has at most 29, so
   * there 16 are enough: of the DECIMALs with 16 decimals fewer than one in 10^11 has a DOUBLE's
   * digits.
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
    boolean certain = value < 1e-3 ? exact.scale() > 30 : value >= 1e7 && exact.scale() >= 16;
    // equals() compares the decimals too: a DOUBLE's exact digits do not end in a zero.
    if (!certain || Double.isInfinite(value) || !new BigDecimal(value).equals(exact.abs())) {
      return null;
    }
    BigDecimal shortest = DebeziumTypeConverter.shortestDecimal(value, false).stripTrailingZeros();
    String sign = exact.signum() < 0 ? "-" : "";
    int point = shortest.precision() - shortest.scale();
    if (point >= -14) { // MySQL's rule: at most 14 zeros after the decimal point
      return sign + shortest.toPlainString();
    }
    String digits = shortest.unscaledValue().toString();
    String fraction = digits.length() == 1 ? "" : "." + digits.substring(1);
    return sign + digits.charAt(0) + fraction + "e" + (point - 1);
  }
}
