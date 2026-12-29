// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Text for a {@code bytea} column, read by PostgreSQL's own input rules and sent as bytes.
 *
 * <p>Sent as text, pgjdbc fails (42.7.12) when the server refuses the row for any reason: it
 * decodes the text to print it in the error, throws in the middle of the server's answer, and the
 * connection is then unusable.
 */
final class ByteaText {

  private ByteaText() {}

  /**
   * The bytes {@code text} means, or {@code null} when it is not valid input: {@code \x} and pairs
   * of hexadecimal digits with white space between the pairs, or text in which {@code \\} is a
   * backslash and {@code \ooo} (octal, 000 to 377) a byte.
   */
  static byte[] decode(String text) {
    return text.startsWith("\\x") ? hex(text) : escaped(text.getBytes(StandardCharsets.UTF_8));
  }

  private static byte[] hex(String text) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(text.length() / 2);
    int i = 2;
    while (i < text.length()) {
      char c = text.charAt(i);
      if (c == ' ' || c == '\n' || c == '\t' || c == '\r') {
        i++;
        continue;
      }
      int high = hexDigit(c);
      int low = i + 1 < text.length() ? hexDigit(text.charAt(i + 1)) : -1;
      if (high < 0 || low < 0) {
        return null;
      }
      out.write(high << 4 | low);
      i += 2;
    }
    return out.toByteArray();
  }

  private static int hexDigit(char c) {
    return c < 0x80 ? Character.digit(c, 16) : -1; // digit() also reads other scripts' digits
  }

  private static byte[] escaped(byte[] text) {
    ByteArrayOutputStream out = new ByteArrayOutputStream(text.length);
    int i = 0;
    while (i < text.length) {
      if (text[i] != '\\') {
        out.write(text[i++]);
      } else if (i + 1 < text.length && text[i + 1] == '\\') {
        out.write('\\');
        i += 2;
      } else if (i + 3 < text.length
          && octal(text[i + 1]) <= 3
          && octal(text[i + 2]) <= 7
          && octal(text[i + 3]) <= 7) {
        out.write(octal(text[i + 1]) << 6 | octal(text[i + 2]) << 3 | octal(text[i + 3]));
        i += 4;
      } else {
        return null;
      }
    }
    return out.toByteArray();
  }

  /** The octal digit {@code b} is, or a number over 7. */
  private static int octal(byte b) {
    return b >= '0' && b <= '7' ? b - '0' : 8;
  }
}
