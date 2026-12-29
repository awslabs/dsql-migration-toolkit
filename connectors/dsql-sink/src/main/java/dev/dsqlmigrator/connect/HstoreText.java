// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package dev.dsqlmigrator.connect;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * An {@code hstore} value as PostgreSQL's own text of it ({@code "a"=>"1", "b"=>NULL}), which Full
 * Load writes into a text or varchar column. Debezium sends the value as JSON: one flat object of
 * strings and nulls, with no spaces and in no particular order. hstore keeps its keys sorted by
 * their length in bytes, then by the bytes.
 */
final class HstoreText {

  private record Pair(byte[] bytes, String key, String value) {}

  private static final Comparator<Pair> STORED_ORDER =
      Comparator.<Pair>comparingInt(pair -> pair.bytes().length)
          .thenComparing(Pair::bytes, Arrays::compareUnsigned);

  private final String json;
  private int at;

  private HstoreText(String json) {
    this.json = json;
  }

  /** Throws a {@link RuntimeException} for text that is not such a JSON object. */
  static String of(String json) {
    List<Pair> pairs = new HstoreText(json).pairs();
    pairs.sort(STORED_ORDER);
    StringBuilder out = new StringBuilder(json.length() + 16);
    for (Pair pair : pairs) {
      if (out.length() > 0) {
        out.append(", ");
      }
      quote(out, pair.key());
      out.append("=>");
      if (pair.value() == null) {
        out.append("NULL");
      } else {
        quote(out, pair.value());
      }
    }
    return out.toString();
  }

  private List<Pair> pairs() {
    List<Pair> pairs = new ArrayList<>();
    expect('{');
    while (json.charAt(at) != '}') {
      if (!pairs.isEmpty()) {
        expect(',');
      }
      String key = string();
      expect(':');
      String value = null;
      if (json.startsWith("null", at)) {
        at += 4;
      } else {
        value = string();
      }
      pairs.add(new Pair(key.getBytes(StandardCharsets.UTF_8), key, value));
    }
    if (at != json.length() - 1) {
      throw unexpected();
    }
    return pairs;
  }

  private static void quote(StringBuilder out, String text) {
    out.append('"');
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c == '"' || c == '\\') {
        out.append('\\');
      }
      out.append(c);
    }
    out.append('"');
  }

  private void expect(char c) {
    if (json.charAt(at) != c) {
      throw unexpected();
    }
    at++;
  }

  private IllegalArgumentException unexpected() {
    return new IllegalArgumentException("not an hstore's JSON object");
  }

  private String string() {
    expect('"');
    StringBuilder out = new StringBuilder();
    while (true) {
      char c = json.charAt(at++);
      if (c == '"') {
        return out.toString();
      }
      if (c != '\\') {
        out.append(c);
        continue;
      }
      c = json.charAt(at++);
      switch (c) {
        case 'n' -> out.append('\n');
        case 't' -> out.append('\t');
        case 'r' -> out.append('\r');
        case 'b' -> out.append('\b');
        case 'f' -> out.append('\f');
        case 'u' -> {
          out.append((char) Integer.parseInt(json.substring(at, at + 4), 16));
          at += 4;
        }
        default -> out.append(c);
      }
    }
  }
}
