// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.source;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;

/**
 * The text that MySQL prints for a JSON value (Json_wrapper::to_string), from the binary form that
 * the binary log holds (json_binary.h), without the space that MySQL puts after each comma and
 * colon.
 */
final class MySqlJsonText {

  // The value types of json_binary.h.
  private static final int SMALL_OBJECT = 0x00;
  private static final int LARGE_OBJECT = 0x01;
  private static final int SMALL_ARRAY = 0x02;
  private static final int LARGE_ARRAY = 0x03;
  private static final int LITERAL = 0x04;
  private static final int INT16 = 0x05;
  private static final int UINT16 = 0x06;
  private static final int INT32 = 0x07;
  private static final int UINT32 = 0x08;
  private static final int INT64 = 0x09;
  private static final int UINT64 = 0x0A;
  private static final int DOUBLE = 0x0B;
  private static final int STRING = 0x0C;
  private static final int OPAQUE = 0x0F;

  // The column types (enum_field_types) of an OPAQUE value that is not printed as base64.
  private static final int TIMESTAMP = 7;
  private static final int DATE = 10;
  private static final int TIME = 11;
  private static final int DATETIME = 12;
  private static final int NEWDECIMAL = 246;
  private static final int VAR_STRING = 253;

  private static final int MAX_DEPTH = 100; // JSON_DOCUMENT_MAX_DEPTH
  private static final int BASE64_LINE = 57; // the bytes of the 76 characters in a line
  private static final int[] DECIMAL_BYTES = {0, 1, 1, 2, 2, 3, 3, 4, 4, 4};
  private static final char[] HEX = "0123456789abcdef".toCharArray();

  private final byte[] data;
  private final boolean mysql57;
  private final StringBuilder out;

  private MySqlJsonText(byte[] data, boolean mysql57) {
    this.data = data;
    this.mysql57 = mysql57;
    this.out = new StringBuilder(data.length + data.length / 4 + 16);
  }

  /**
   * @param mysql57 the source is MySQL 5.7, which prints a whole DOUBLE without {@code .0} and a
   *     VARBINARY value as base64
   * @throws RuntimeException the bytes are not a JSON value
   */
  static String of(byte[] binary, boolean mysql57) {
    if (binary.length == 0) {
      return "null"; // a NOT NULL column that a row got without a value
    }
    MySqlJsonText text = new MySqlJsonText(binary, mysql57);
    text.value(binary[0], 1, 0);
    return text.out.toString();
  }

  private void value(int type, int at, int depth) {
    switch (type) {
      case SMALL_OBJECT -> container(at, true, false, depth + 1);
      case LARGE_OBJECT -> container(at, true, true, depth + 1);
      case SMALL_ARRAY -> container(at, false, false, depth + 1);
      case LARGE_ARRAY -> container(at, false, true, depth + 1);
      case LITERAL -> out.append(switch (data[at]) {
        case 0 -> "null";
        case 1 -> "true";
        case 2 -> "false";
        default -> throw new IllegalArgumentException("an unknown literal");
      });
      case INT16 -> out.append((short) uint16(at));
      case UINT16 -> out.append(uint16(at));
      case INT32 -> out.append(int32(at));
      case UINT32 -> out.append(int32(at) & 0xFFFF_FFFFL);
      case INT64 -> out.append(int64(at));
      case UINT64 -> out.append(Long.toUnsignedString(int64(at)));
      case DOUBLE -> number(Double.longBitsToDouble(int64(at)));
      case STRING -> {
        long lengthAndStart = length(at);
        string((int) lengthAndStart, (int) (lengthAndStart >>> 32));
      }
      case OPAQUE -> opaque(data[at] & 0xFF, at + 1);
      default -> throw new IllegalArgumentException("an unknown type");
    }
  }

  private void container(int start, boolean object, boolean large, int depth) {
    if (depth > MAX_DEPTH) {
      throw new IllegalArgumentException("more than " + MAX_DEPTH + " levels");
    }
    int width = large ? 4 : 2;
    int count = offset(start, large);
    int keys = start + 2 * width;
    int entries = keys + (object ? count * (width + 2) : 0);
    out.append(object ? '{' : '[');
    for (int i = 0; i < count; i++) {
      // No document prints more than 6 characters for a byte (a control character). One that does
      // has damaged offsets, which lead to the same values again and again.
      if (out.length() > 8L * data.length) {
        throw new IllegalArgumentException("more text than a document of this size has");
      }
      if (i > 0) {
        out.append(',');
      }
      if (object) {
        int key = keys + i * (width + 2);
        string(start + offset(key, large), uint16(key + width));
        out.append(':');
      }
      int entry = entries + i * (width + 1);
      int type = data[entry];
      boolean inlined =
          type >= LITERAL && type <= UINT16 || large && (type == INT32 || type == UINT32);
      value(type, inlined ? entry + 1 : start + offset(entry + 1, large), depth);
    }
    out.append(object ? '}' : ']');
  }

  private void opaque(int type, int at) {
    long lengthAndStart = length(at);
    int start = (int) lengthAndStart;
    int length = (int) (lengthAndStart >>> 32);
    switch (type) {
      case NEWDECIMAL -> decimal(start);
      case DATE, TIME, DATETIME, TIMESTAMP -> temporal(type, int64(start));
      default -> {
        if (type == VAR_STRING && !mysql57) {
          string(start, length);
          return;
        }
        out.append("\"base64:type").append(type).append(':');
        for (int i = 0; i < length; i += BASE64_LINE) {
          // MySQL 5.7 prints this line break unescaped, which is not valid JSON.
          out.append(i == 0 ? "" : "\\n");
          byte[] line =
              Arrays.copyOfRange(data, start + i, start + Math.min(length, i + BASE64_LINE));
          out.append(Base64.getEncoder().encodeToString(line));
        }
        out.append('"');
      }
    }
  }

  // --------------------------------------------------------------------------- strings

  private void string(int start, int length) {
    out.append('"');
    int end = start + length;
    int from = start;
    for (int i = start; i < end; i++) {
      byte c = data[i];
      if (c >= 0x20 && c != '"' && c != '\\' || c < 0) {
        continue;
      }
      text(from, i);
      from = i + 1;
      out.append('\\');
      switch (c) {
        case '\b' -> out.append('b');
        case '\t' -> out.append('t');
        case '\n' -> out.append('n');
        case '\f' -> out.append('f');
        case '\r' -> out.append('r');
        case '"', '\\' -> out.append((char) c);
        default -> out.append("u00").append(HEX[c >> 4]).append(HEX[c & 0xF]);
      }
    }
    text(from, end);
    out.append('"');
  }

  private void text(int from, int to) {
    if (from == to) {
      return;
    }
    String text = new String(data, from, to - from, StandardCharsets.UTF_8);
    if (text.indexOf('\uFFFD') >= 0) { // the document's own, or a byte that is not UTF-8
      try {
        StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data, from, to - from));
      } catch (CharacterCodingException e) {
        throw new IllegalArgumentException("a string that is not valid UTF-8", e);
      }
    }
    out.append(text);
  }

  // --------------------------------------------------------------------------- numbers

  /** my_gcvt: plain digits for 1e-15 &lt;= |value| &lt; 1e15, else {@code d.ddde[-]dd}. */
  private void number(double value) {
    if (Double.doubleToRawLongBits(value) < 0) {
      out.append('-');
    }
    if (value == 0) {
      out.append('0');
    } else {
      BigDecimal shortest = shortest(Math.abs(value));
      String digits = shortest.unscaledValue().toString();
      int length = digits.length();
      while (length > 1 && digits.charAt(length - 1) == '0') {
        length--;
      }
      int point = digits.length() - shortest.scale(); // the value is 0.DIGITS * 10^point
      if (point < -14 || point > 15 && length <= point) {
        out.append(digits.charAt(0));
        if (length > 1) {
          out.append('.').append(digits, 1, length);
        }
        out.append('e').append(point - 1);
        return;
      }
      if (point <= 0) {
        out.append("0.").append("0".repeat(-point)).append(digits, 0, length);
        return;
      }
      if (length > point) {
        out.append(digits, 0, point).append('.').append(digits, point, length);
        return;
      }
      out.append(digits, 0, length).append("0".repeat(point - length));
    }
    if (!mysql57) {
      out.append(".0");
    }
  }

  private static final BigDecimal HALF = new BigDecimal("0.5");
  private static final RoundingMode[] NEAREST_FIRST =
      {RoundingMode.HALF_EVEN, RoundingMode.FLOOR, RoundingMode.CEILING};

  /**
   * The shortest decimal that reads back as {@code value} (finite, positive), the nearest one of
   * its length: dtoa's modes 0 and 4. An end of the rounding interval counts as inside for an
   * even significand.
   */
  static BigDecimal shortest(double value) {
    BigDecimal java = new BigDecimal(Double.toString(value));
    // Two decimals of at most 15 digits never read as the same normal double, so this is the one.
    // One of 16 or 17 digits is not always the shortest before JDK 19.
    if (value >= Double.MIN_NORMAL && java.stripTrailingZeros().precision() <= 15) {
      return java;
    }
    BigDecimal exact = new BigDecimal(value);
    BigDecimal low = exact.add(new BigDecimal(Math.nextDown(value))).multiply(HALF);
    double next = Math.nextUp(value);
    BigDecimal high = Double.isInfinite(next)
        ? exact.add(exact.subtract(low))
        : exact.add(new BigDecimal(next)).multiply(HALF);
    boolean even = (Double.doubleToRawLongBits(value) & 1) == 0;
    for (int digits = value < Double.MIN_NORMAL ? 1 : 15; digits < 17; digits++) {
      for (RoundingMode mode : NEAREST_FIRST) {
        BigDecimal candidate = exact.round(new MathContext(digits, mode));
        int below = candidate.compareTo(low);
        int above = candidate.compareTo(high);
        if (below > 0 && above < 0 || even && (below == 0 || above == 0)) {
          return candidate;
        }
      }
    }
    return exact.round(new MathContext(17, RoundingMode.HALF_EVEN));
  }

  /** my_decimal: the digits in groups of nine, big-endian, all bits inverted when negative. */
  private void decimal(int start) {
    int precision = data[start];
    int scale = data[start + 1];
    int first = start + 2;
    int at = first;
    int invert = data[first] < 0 ? 0 : -1;
    int whole = precision - scale;
    StringBuilder digits = new StringBuilder(precision + 9);
    int left = whole % 9;
    for (int remaining = precision; remaining > 0; ) {
      int group = remaining > scale ? (left > 0 ? left : 9) : Math.min(9, remaining);
      left = 0;
      int bytes = DECIMAL_BYTES[group];
      int part = 0;
      for (int i = 0; i < bytes; i++, at++) {
        part = part << 8 | ((at == first ? data[at] ^ 0x80 : data[at]) ^ invert) & 0xFF;
      }
      String text = Integer.toString(part);
      if (part < 0 || text.length() > group) {
        throw new IllegalArgumentException("a DECIMAL that is not valid");
      }
      digits.append("0".repeat(group - text.length())).append(text);
      remaining -= group;
    }
    int from = 0;
    while (from < whole && digits.charAt(from) == '0') {
      from++;
    }
    out.append(invert != 0 ? "-" : "");
    out.append(from == whole ? "0" : digits.substring(from, whole));
    if (scale > 0) {
      out.append('.').append(digits, whole, precision);
    }
  }

  // --------------------------------------------------------------------------- dates and times

  /** TIME_from_longlong_packed and my_TIME_to_str with 6 decimals. */
  private void temporal(int type, long packed) {
    long magnitude = Math.abs(packed);
    long seconds = magnitude >>> 24;
    out.append('"');
    if (type == TIME) {
      out.append(packed < 0 ? "-" : "");
      padded(seconds >> 12 & 0x3FF, 2);
    } else {
      long day = seconds >> 17;
      long month = day >> 5;
      padded(month / 13, 4);
      out.append('-');
      padded(month % 13, 2);
      out.append('-');
      padded(day & 0x1F, 2);
      if (type == DATE) {
        out.append('"');
        return;
      }
      out.append(' ');
      padded(seconds >> 12 & 0x1F, 2);
    }
    out.append(':');
    padded(seconds >> 6 & 0x3F, 2);
    out.append(':');
    padded(seconds & 0x3F, 2);
    out.append('.');
    padded(magnitude & 0xFF_FFFF, 6);
    out.append('"');
  }

  private void padded(long value, int width) {
    String text = Long.toString(value);
    out.append("0".repeat(Math.max(0, width - text.length()))).append(text);
  }

  // --------------------------------------------------------------------------- little-endian reads

  private int offset(int at, boolean large) {
    int value = large ? int32(at) : uint16(at);
    if (value < 0 || value > data.length) {
      throw new IndexOutOfBoundsException("an offset outside the document");
    }
    return value;
  }

  private int uint16(int at) {
    return data[at] & 0xFF | (data[at + 1] & 0xFF) << 8;
  }

  private int int32(int at) {
    return uint16(at) | uint16(at + 2) << 16;
  }

  private long int64(int at) {
    return int32(at) & 0xFFFF_FFFFL | (long) int32(at + 4) << 32;
  }

  /** A variable-length size: the size in the upper half, the index after it in the lower one. */
  private long length(int at) {
    long size = 0;
    for (int i = 0; i < 5; i++) {
      byte b = data[at + i];
      size |= (long) (b & 0x7F) << 7 * i;
      if (b >= 0) {
        int start = at + i + 1;
        if (size > data.length - start) {
          break;
        }
        return size << 32 | start;
      }
    }
    throw new IndexOutOfBoundsException("a size outside the document");
  }
}
