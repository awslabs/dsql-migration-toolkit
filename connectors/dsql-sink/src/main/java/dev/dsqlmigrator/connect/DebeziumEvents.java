// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 * Maps a Debezium envelope SinkRecord to a ChangeEvent. Offline unit-tested
 * with synthetic Connect Structs; the exact envelope shape produced by the
 * deployed Debezium + Glue converter config is confirmed in the spike.
 */
package dev.dsqlmigrator.connect;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;

/**
 * Parses a Debezium change event into a {@link ChangeEvent}.
 *
 * <p>The record key carries the primary-key columns ({@code pk.mode=record_key}).
 * The value is the Debezium envelope Struct ({@code op}, {@code before},
 * {@code after}, {@code source}). Mapping:
 * {@code c/r/u} (or any op with an after-image) becomes an upsert from the
 * after-image; {@code d} becomes a delete keyed by the PK
 * (falling back to the before-image when the message has no key); {@code t} (a source
 * TRUNCATE) has no correct apply on Aurora DSQL and is dead-lettered by name (see
 * {@link #truncateNotApplicable}). The target table is the event's own {@code source} block,
 * never its topic ({@link #resolveTable}).
 *
 * <p>A tombstone (a keyed record with a {@code null} value, which Debezium sends right after
 * each {@code op=d} with the same key) is never parsed: {@code DsqlSinkTask} skips it, because
 * the {@code op=d} before it already applied the source DELETE by that key, and a tombstone
 * carries no source block -- its table could only be read from the topic, which a table name
 * holding a '.' makes ambiguous.
 *
 * <p><b>Source-keyed re-keyed tables (G15).</b> A table Schema Conversion re-keyed (its
 * Aurora DSQL primary key is the whole source primary key plus an added leading column) and
 * listed in {@code target.key.columns} has its change records keyed on the SOURCE primary key,
 * so Kafka keeps every change to one source row on one partition, in source order -- the
 * create, each update, the delete and its tombstone. A record of such a table whose key
 * columns are a STRICT subset of the listed composite columns is parsed by the composite key
 * instead of the record key: an upsert conflicts on the composite key projected from the
 * after-image; an UPDATE that changes a composite-key column becomes a MOVE (its old composite
 * key, from the before-image, is deleted before the new image is upserted, in one transaction
 * -- no primary-key column is ever updated in place); a delete is keyed on the EXACT composite
 * key of its before-image. Each carries the record key as its source key, which the task uses
 * instead once Aurora DSQL's unique index on those columns is valid (a REPLICA IDENTITY
 * DEFAULT before-image holds a placeholder in the added column, never its real value). An
 * UPDATE with no before-image (REPLICA IDENTITY DEFAULT sends none when the source key is
 * unchanged) cannot tell whether the composite key moved: it is marked so the task replaces
 * the row holding its source key once that index is valid ({@link ChangeEvent#oldKeyUnknown}).
 * Any other record -- an unlisted table, a record still keyed on the composite key, a key that
 * is not a strict subset -- parses exactly as before.
 */
final class DebeziumEvents {

  /**
   * Debezium's default sentinel for an UNCHANGED, out-of-line (TOASTed) column value on a
   * PostgreSQL UPDATE. Under {@code REPLICA IDENTITY DEFAULT} the WAL omits a TOASTed
   * column that the UPDATE did not change, so Debezium substitutes this placeholder in the
   * after-image ({@code unavailable.value.placeholder}, which the source connector leaves
   * at its default). Binding it would OVERWRITE the real value with the sentinel, so such a
   * column is dropped from the upsert (see {@link #extractAfterImage}) -> {@code ON CONFLICT
   * DO UPDATE} leaves the existing DSQL value intact. This is a PostgreSQL-only concern
   * (MySQL has no TOAST), so {@link #parse} gates the drop on a PostgreSQL source and the
   * guard is never even evaluated for a MySQL source.
   */
  static final String TOAST_UNAVAILABLE_PLACEHOLDER = "__debezium_unavailable_value";

  // The bytea form of the placeholder (a bytea column carries the sentinel as the UTF-8
  // bytes of the string, since the source connector uses the default string placeholder).
  private static final byte[] TOAST_UNAVAILABLE_PLACEHOLDER_BYTES =
      TOAST_UNAVAILABLE_PLACEHOLDER.getBytes(StandardCharsets.UTF_8);

  // What Debezium 2.7.4's PostgresValueConverter makes of it in a uuid[]: one name-based UUID.
  private static final String TOAST_PLACEHOLDER_UUID =
      UUID.nameUUIDFromBytes(TOAST_UNAVAILABLE_PLACEHOLDER_BYTES).toString();

  // ... and in an hstore (hstore.handling.mode=json): itself as the one key and its value.
  private static final String TOAST_PLACEHOLDER_HSTORE =
      "{\"" + TOAST_UNAVAILABLE_PLACEHOLDER + "\":\"" + TOAST_UNAVAILABLE_PLACEHOLDER + "\"}";

  // Where Debezium puts a column's source type for the types datatype.propagate.source.type
  // matches (on the row schema, never on the key schema).
  private static final String SOURCE_COLUMN_TYPE_PARAMETER = "__debezium.source.column.type";

  // Debezium's MySQL ENUM and SET columns: a label as the column's statement spells it.
  private static final String ENUM_TYPE = "io.debezium.data.Enum";
  private static final String ENUM_SET_TYPE = "io.debezium.data.EnumSet";

  /** The engine a change comes from, where its values are read by the engine's own rules. */
  private enum Engine {
    POSTGRES,
    MYSQL,
    OTHER
  }

  private DebeziumEvents() {}

  static ChangeEvent parse(SinkRecord record) {
    return parse(record, Map.of());
  }

  /**
   * Parse with the re-keyed tables of {@code target.key.columns} ({@code {schema.table:
   * [composite columns]}}). An empty map is exactly {@link #parse(SinkRecord)}; a non-empty one
   * changes only the records {@link #sourceKeyedComposite} recognises (see the class javadoc).
   */
  static ChangeEvent parse(SinkRecord record, Map<String, List<String>> targetKeys) {
    Object value = record.value();
    if (value == null) {
      // Defensive: DsqlSinkTask skips every tombstone before parsing (see the class javadoc).
      throw new DataException(
          "Cannot apply a tombstone (a record with no value): it carries no change of its own;"
              + " the delete event before it applies the source DELETE");
    }
    Struct envelope = (value instanceof Struct) ? (Struct) value : null;
    Struct source = envelope != null ? optStruct(envelope, "source") : null;
    // Determine the origin engine (Debezium's source.connector) EARLY so PostgreSQL-specific
    // value handling applies to the key/before PK extraction too, not just the after-image:
    //   - the TOAST unavailable-value omission (see extractAfterImage), and
    //   - PG bit/varbit rendered as the bit-string text (see convertField / pgBitString).
    // For a MySQL source BIT stays an integer, the sentinel string is only ever real user
    // data, and an ENUM or SET label and a JSON document are read by MySqlText.
    Engine engine = engineOf(envelope);
    boolean pgSource = engine == Engine.POSTGRES;

    List<String> pkColumns = new ArrayList<>();
    List<Object> pkValues = new ArrayList<>();
    extractStruct(record.key(), pkColumns, pkValues, engine);
    if (pgSource) {
      keyWithNetmask(envelope, pkColumns, pkValues);
    }

    if (envelope == null) {
      throw new DataException(
          "Unsupported record value type; expected a Debezium Struct envelope");
    }

    String op = optString(envelope, "op");
    String table = resolveTable(envelope);
    // Source commit time for the end-to-end replication-lag metric (now - ts at
    // apply). 0 when the source block omits ts_ms -> lag simply not recorded.
    long sourceTsMs = optLong(source, "ts_ms");
    Struct after = optStruct(envelope, "after");

    // A source TRUNCATE, BEFORE the after-image branch below -- it has no row image at all,
    // so it would otherwise be mistaken for a delete. Verified against the SHIPPED jars
    // (connectors/plugins/debezium-postgres-plugin.zip and the MySQL plugin): the op code is
    // "t" (io.debezium.data.Envelope$Operation.TRUNCATE in debezium-core-2.7.4.Final.jar),
    // Envelope.truncate(source, ts) sets ONLY op/source/ts_ms/ts_us/ts_ns -- so both
    // before and after are null -- and both PostgresChangeRecordEmitter.emitTruncateRecord
    // and BinlogChangeRecordEmitter.emitTruncateRecord pass a null key, which
    // EventDispatcher$StreamingChangeRecordReceiver turns into a record with a null keySchema
    // AND a null key. pgoutput emits ONE such record per truncated table, and MySQL one per
    // TRUNCATE statement (from the binlog QUERY event), on that table's own topic, so `table`
    // above already names the diverged table. On MySQL the source block carries db/table and
    // no schema, so `table` resolves from source.db.
    //
    // Without this branch the record fell through `after == null` into buildDelete and
    // dead-lettered as "no primary key in record key or before-image": loud, but naming the
    // wrong problem, so the operator could not tell a TRUNCATE from a broken REPLICA
    // IDENTITY. Unreachable unless the source connector is configured to emit truncates
    // (Debezium's `skipped.operations` defaults to "t", i.e. truncate skipped), which the
    // cdc-stack does for both source engines.
    if ("t".equals(op)) {
      throw truncateNotApplicable(table);
    }

    List<String> composite =
        targetKeys.isEmpty() ? null : sourceKeyedComposite(targetKeys, table, pkColumns);
    if (composite != null) {
      return parseSourceKeyed(
          envelope, op, table, after, composite, pkColumns, pkValues, sourceTsMs, engine);
    }

    if ("d".equals(op) || after == null) {
      if (pkColumns.isEmpty()) {
        // No message key: fall back to the before-image for the PK.
        Struct before = optStruct(envelope, "before");
        if (before != null) {
          extractStruct(before, pkColumns, pkValues, engine);
        }
      }
      return buildDelete(table, pkColumns, pkValues, sourceTsMs);
    }

    List<String> columns = new ArrayList<>();
    List<Object> values = new ArrayList<>();
    extractAfterImage(after, columns, values, engine);
    if (pkColumns.isEmpty()) {
      throw new DataException(
          "Cannot build upsert for table " + table + ": record has no key (pk) fields");
    }
    // Classify for the applied-ops monitor metrics (InsertsApplied / UpdatesApplied):
    // c (create) / r (snapshot read) are inserts; u (update) is an update. Both apply
    // identically (idempotent ON CONFLICT upsert).
    boolean isInsert = "c".equals(op) || "r".equals(op);
    return isInsert
        ? ChangeEvent.insert(table, columns, values, pkColumns, pkValues, sourceTsMs)
        : ChangeEvent.upsert(table, columns, values, pkColumns, pkValues, sourceTsMs);
  }

  /**
   * A source-keyed record of a re-keyed table (see the class javadoc), parsed by its composite
   * key. {@code keyColumns}/{@code keyValues} are the record key (the source primary key).
   */
  private static ChangeEvent parseSourceKeyed(
      Struct envelope,
      String op,
      String table,
      Struct after,
      List<String> composite,
      List<String> keyColumns,
      List<Object> keyValues,
      long sourceTsMs,
      Engine engine) {
    if ("d".equals(op) || after == null) {
      Struct before = optStruct(envelope, "before");
      if (before == null) {
        throw new DataException(
            "Cannot build DELETE for table "
                + table
                + ": the change record has no before-image, so the row of its composite primary"
                + " key ("
                + String.join(", ", composite)
                + ") cannot be located");
      }
      // The EXACT composite key of the row being deleted. Under REPLICA IDENTITY FULL (and
      // MySQL's FULL row image) the before-image carries the real leading value; below FULL
      // Debezium puts a placeholder there, which matches nothing -- DsqlSinkTask then deletes
      // by the source key once Aurora DSQL's unique index on it is valid.
      List<Object> exact = project(before, composite, engine);
      requireNoNullKeyComponent(table, composite, exact, "DELETE");
      return ChangeEvent.delete(table, composite, exact, sourceTsMs)
          .withSourceKey(keyColumns, keyValues);
    }
    List<String> columns = new ArrayList<>();
    List<Object> values = new ArrayList<>();
    boolean complete = extractAfterImage(after, columns, values, engine);
    List<Object> pk = new ArrayList<>(composite.size());
    for (String column : composite) {
      int i = columns.indexOf(column);
      if (i < 0) {
        throw new DataException(
            "Cannot build upsert for table "
                + table
                + ": the after-image has no value for composite primary-key column '"
                + column
                + "'");
      }
      pk.add(values.get(i));
    }
    boolean isInsert = "c".equals(op) || "r".equals(op);
    ChangeEvent event =
        (isInsert
                ? ChangeEvent.insert(table, columns, values, composite, pk, sourceTsMs)
                : ChangeEvent.upsert(table, columns, values, composite, pk, sourceTsMs))
            .withSourceKey(keyColumns, keyValues);
    if (isInsert) {
      return event;
    }
    // An UPDATE of a composite-key column: Debezium keeps it ONE op=u because the record key
    // (the source primary key) did not change, and its before-image holds the old value. A
    // primary-key column is never updated in place: the old row is deleted and the new image
    // inserted, in one transaction. No before-image (REPLICA IDENTITY DEFAULT on PostgreSQL
    // sends none for an UPDATE that leaves the source key alone): whether the composite key
    // moved is unknown, so the task replaces the row holding the source key once Aurora DSQL's
    // unique index on it is valid -- only for an after-image with every column, since the
    // re-insert would drop an unchanged TOASTed value the partial upsert keeps. Else (and
    // until then) a plain upsert.
    Struct before = optStruct(envelope, "before");
    if (before == null) {
      return complete ? event.withOldKeyUnknown() : event;
    }
    List<Object> old = project(before, composite, engine);
    if (sameKey(old, pk) && !scaleChanged(before.schema(), composite, old, pk)) {
      return event;
    }
    requireNoNullKeyComponent(table, composite, old, "UPDATE");
    return event.withMovedFrom(old);
  }

  /**
   * The composite columns {@code targetKeys} lists for {@code table} when {@code keyColumns}
   * (the record key) are a STRICT subset of them -- a record keyed on the source primary key
   * -- else {@code null}: an unlisted table, a record keyed on the composite key itself (an
   * older pipeline's in-flight record), an unrelated or empty key. The table is matched
   * exactly (see {@link #compositeFor}).
   */
  static List<String> sourceKeyedComposite(
      Map<String, List<String>> targetKeys, String table, List<String> keyColumns) {
    if (keyColumns.isEmpty()) {
      return null;
    }
    List<String> composite = compositeFor(targetKeys, table);
    if (composite == null) {
      return null;
    }
    Set<String> key = new HashSet<>(keyColumns);
    if (key.size() != keyColumns.size()) {
      return null;
    }
    Set<String> all = new HashSet<>(composite);
    return all.size() > key.size() && all.containsAll(key) ? composite : null;
  }

  /**
   * {@code targetKeys}' entry for {@code table}, matched EXACTLY, or null. Both sides spell the
   * name from the same source catalog (the control plane's table name; Debezium's source
   * db/schema + table), so a table whose name differs only in case is a different table -- one
   * that is not listed keeps its own record key.
   */
  private static List<String> compositeFor(Map<String, List<String>> targetKeys, String table) {
    return table == null ? null : targetKeys.get(table);
  }

  /**
   * {@code struct}'s values of {@code columns}, by name, converted as any value is; a column the
   * struct does not have projects to {@code null} (so the null-key guard names it).
   */
  private static List<Object> project(Struct struct, List<String> columns, Engine engine) {
    List<Object> out = new ArrayList<>(columns.size());
    for (String column : columns) {
      Field field = fieldOf(struct.schema(), column);
      out.add(field == null ? null : convertField(field, rawFieldValue(struct, field), engine));
    }
    return out;
  }

  /**
   * Whether two projected keys address the same row: numbers by value ({@code 5.0} equals
   * {@code 5.00}), bytes by content, anything else by {@code equals}. Never treats an
   * unchanged key as a move.
   *
   * <p>One of the sink's three row-key equality rules, kept apart because each errs to its own
   * safe side. This one decides whether an update moved its composite key, and says "same" only
   * for keys Aurora DSQL sees as one row (anything else is a move: the old key's delete, then
   * the upsert). {@code DsqlSinkTask.rowIdentity} decides whether two moves can share a
   * group, and {@link DsqlSinkTask#dedupeRunByPk} and {@link DsqlSinkTask#replaces} fold or skip
   * a change only for a key of equal values (bytes by content, {@code 5.0} not {@code 5.00}).
   */
  static boolean sameKey(List<Object> a, List<Object> b) {
    if (a.size() != b.size()) {
      return false;
    }
    for (int i = 0; i < a.size(); i++) {
      Object x = a.get(i);
      Object y = b.get(i);
      boolean same;
      if (x instanceof BigDecimal bx && y instanceof BigDecimal by) {
        same = bx.compareTo(by) == 0;
      } else if (x instanceof byte[] bx && y instanceof byte[] by) {
        same = Arrays.equals(bx, by);
      } else {
        same = Objects.equals(x, y);
      }
      if (!same) {
        return false;
      }
    }
    return true;
  }

  /**
   * Whether a key's {@code numeric} that arrives with its own scale has another one now. Its
   * column holds text on Aurora DSQL, where {@code 1.5} and {@code 1.50} are two keys.
   */
  private static boolean scaleChanged(
      Schema row, List<String> columns, List<Object> old, List<Object> now) {
    for (int i = 0; i < columns.size(); i++) {
      Field field = fieldOf(row, columns.get(i));
      if (field != null
          && DebeziumTypeConverter.isDecimalWithOwnScale(field.schema())
          && !Objects.equals(old.get(i), now.get(i))) {
        return true;
      }
    }
    return false;
  }

  /**
   * The named dead-letter for a source {@code TRUNCATE} (op {@code t}).
   *
   * <p>Aurora DSQL has no {@code TRUNCATE} statement, so there is NO correct apply -- and the
   * sink must not invent one: a blanket {@code DELETE FROM <table>} is unbounded (the 3,000
   * row / 10 MiB per-transaction limits make it unexecutable on a large table) and would
   * destroy target rows on the strength of a single un-keyed event. So the event is
   * quarantined with its cause named, which is what the operator actually needs: the
   * divergence is already created (the source dropped its rows, the target kept them) and the
   * remedy is per-TABLE, not per-row.
   *
   * <p>The wording is load-bearing in two directions. It states what happened, that no apply
   * exists, which way source and target now differ, and the recovery -- and it is also the
   * string the control plane classifies on: {@code cdc_dlq.parse_dlq_log_message} matches
   * "Cannot apply a source TRUNCATE" to assign the synthetic {@code SOURCE_TRUNCATE} code
   * (there is no SQLSTATE -- nothing was sent to DSQL), which
   * {@code cdc.classify_schema_drift} maps to the {@code source-truncate} banner kind. Keep
   * the leading phrase byte-identical if this message is ever reworded.
   */
  private static DataException truncateNotApplicable(String table) {
    return new DataException(
        "Cannot apply a source TRUNCATE of table "
            + table
            + ": Aurora DSQL has no TRUNCATE statement, so there is no correct apply and this"
            + " event is quarantined rather than guessed at. The target still holds the rows"
            + " the source truncated, so the two now differ by exactly those rows (Validation"
            + " reports them as extra). Recovery: reload this table on the Full Load step with"
            + " 'Drop & reload', which recreates it and re-reads the source -- an upsert-only"
            + " reload cannot remove rows the source no longer has.");
  }

  private static ChangeEvent buildDelete(
      String table, List<String> pkColumns, List<Object> pkValues, long sourceTsMs) {
    if (pkColumns.isEmpty()) {
      throw new DataException(
          "Cannot build DELETE for table " + table + ": no primary key in record key or before-image");
    }
    requireNoNullKeyComponent(table, pkColumns, pkValues, "DELETE");
    return ChangeEvent.delete(table, pkColumns, pkValues, sourceTsMs);
  }

  /**
   * Refuse a delete whose key has a NULL component, instead of applying it to zero rows.
   *
   * <p>The emptiness checks above ask "is there a key at all"; this asks whether the key can
   * actually locate a row. The delete SQL renders {@code "col" = ?} per component, so a NULL
   * makes the predicate UNKNOWN and the statement removes nothing -- and the affected-row
   * count is not inspected, so the record was acknowledged, its offset committed, and the
   * delete lost with no error, no log and no dead-letter. Live-observed on a PostgreSQL
   * source: a deleted row stayed on the target while rows from the same transaction that were
   * keyed on the source primary key deleted correctly.
   *
   * <p>It fires only for a Java {@code null} component, i.e. a NULLABLE key column the record
   * genuinely carries as null. It does NOT catch the case it was first written for -- a table
   * whose record key is the target's composite key (a leading column added to the source
   * primary key) under source {@code REPLICA IDENTITY} DEFAULT, so the added column is absent
   * from the DELETE before-image. Debezium's key generator converts the absent value with no
   * null check, and for a NOT NULL column (a composite key's leading column always is) yields
   * a placeholder -- 0, {@code ""} or the column's DEFAULT -- so the key arrives non-null and
   * addresses a row that is not there. Live-confirmed on PostgreSQL 17 (2026-10-03): a DELETE
   * of {@code id=2} (row {@code lead=5}) reached this sink keyed {@code {lead: 7, id: 2}} -- 7
   * the column's DEFAULT -- matched 0 rows, and nothing was dead-lettered. On infrastructure
   * deployed with sink plugin v51 or later such a table is SOURCE-keyed instead (see the class
   * javadoc): its deletes are keyed on the source primary key once Aurora DSQL's unique index
   * on it is valid ({@code SourceKeyIndex}). The control plane's Start prerequisite still
   * blocks a weak identity and its runtime REPLICA IDENTITY re-check still holds cut over,
   * because the composite-keyed path below remains for older infrastructure and for the index
   * build window. This guard stays for the case it does see: a key the sink cannot use must be
   * LOUD (dead-lettered, like any other unusable record) rather than silently dropped, because
   * a silent drop is indistinguishable from success.
   */
  private static void requireNoNullKeyComponent(
      String table, List<String> pkColumns, List<Object> pkValues, String opName) {
    for (int i = 0; i < pkColumns.size(); i++) {
      if (i >= pkValues.size() || pkValues.get(i) == null) {
        throw new DataException(
            "Cannot build "
                + opName
                + " for table "
                + table
                + ": key column '"
                + pkColumns.get(i)
                + "' is null, so the target row cannot be located and the "
                + opName
                + " would be applied to 0 rows. On a PostgreSQL source this means the"
                + " UPDATE/DELETE before-image does not carry that column: run"
                + " ALTER TABLE "
                + DsqlDialect.quoteQualified(table)
                + " REPLICA IDENTITY FULL.");
      }
    }
  }

  /**
   * Read one field's RAW value without letting the schema's default stand in for a NULL.
   *
   * <p>{@code Struct.get(Field)} SUBSTITUTES the schema's default value when the slot is
   * null (verified in connect-api 3.7.0's bytecode), and Debezium's
   * {@code TableSchemaBuilder.addField} sets that default from the SOURCE COLUMN's own
   * {@code DEFAULT} clause. So for any nullable column that has a default, a genuine source
   * NULL arrived here as the default and was written to the target as though the row held
   * it -- with no error, no dead letter and no log line. Live-reproduced on Aurora
   * PostgreSQL 17.7: a row whose column IS NULL landed on Aurora DSQL holding the default.
   * This affected BOTH source engines.
   *
   * <p>{@code getWithoutDefault} returns the slot verbatim. It is the correct reading for a
   * Debezium sink because the record and its schema always come from the same schema
   * version, so a null slot means the source value genuinely IS NULL -- and Debezium puts
   * the real value even when it happens to EQUAL the default, so nothing that used to work
   * starts failing. It cannot throw for a field obtained from {@code struct.schema()
   * .fields()}, which is the only way this is called.
   *
   * <p>This also fixes the KEY path, for a NULLABLE key column: a re-keyed table's key schema
   * carries the same source default, so {@code Struct.get} fabricated a non-NULL key component
   * out of a null slot. Reading the slot verbatim keeps that NULL, so
   * {@link #requireNoNullKeyComponent} fires and dead-letters with its actionable message. It
   * cannot help a NOT NULL key column (a composite key's leading column): Debezium's key
   * generator already put a placeholder (0, {@code ""} or the column's DEFAULT) in the slot
   * when the before-image did not carry the column (live-confirmed on PostgreSQL 17: key
   * {@code {lead: 7, id: 2}}, 7 the DEFAULT), so there is no NULL to restore -- see
   * {@link #requireNoNullKeyComponent} for what handles that case instead.
   */
  private static Object rawFieldValue(Struct struct, Field field) {
    return struct.getWithoutDefault(field.name());
  }

  /**
   * The name of {@code field}'s column. Debezium's pgoutput decoder makes one char of each UTF-8
   * byte of a PostgreSQL column name, and sign-extends it (byte {@code 0xEC} is {@code U+FFEC}),
   * so a name with a character outside ASCII is read from those bytes again.
   */
  private static String columnName(Field field, Engine engine) {
    String name = field.name();
    if (engine != Engine.POSTGRES) {
      return name;
    }
    byte[] bytes = new byte[name.length()];
    boolean ascii = true;
    for (int i = 0; i < bytes.length; i++) {
      char c = name.charAt(i);
      bytes[i] = (byte) c;
      if ((char) bytes[i] != c) {
        return name;
      }
      ascii &= bytes[i] >= 0;
    }
    if (ascii) {
      return name;
    }
    try {
      return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    } catch (CharacterCodingException e) {
      return name;
    }
  }

  /** The field of a row's {@code column}, or {@code null}: the reverse of {@link #columnName}. */
  static Field fieldOf(Schema row, String column) {
    Field field = row.field(column);
    byte[] bytes = column.getBytes(StandardCharsets.UTF_8);
    if (field != null || bytes.length == column.length()) {
      return field;
    }
    StringBuilder name = new StringBuilder(bytes.length);
    for (byte b : bytes) {
      name.append((char) b);
    }
    return row.field(name.toString());
  }

  private static void extractStruct(
      Object maybeStruct, List<String> names, List<Object> values, Engine engine) {
    if (!(maybeStruct instanceof Struct struct)) {
      return;
    }
    for (Field field : struct.schema().fields()) {
      names.add(columnName(field, engine));
      // Convert the Debezium-encoded value to its canonical DSQL-target form
      // (e.g. MicroTimestamp Long -> java.time.LocalDateTime) so it matches the Full
      // Load bulk loader's encoding before it is bound.
      values.add(convertField(field, rawFieldValue(struct, field), engine));
    }
  }

  /**
   * Convert one field value to its DSQL-target form. Delegates to
   * {@link DebeziumTypeConverter#convert(String, Object)} except for a PostgreSQL source's
   * {@code io.debezium.data.Bits} (bit/varbit), which PostgreSQL treats as a bit STRING and
   * the Full Load path writes as such -- so it is rendered via
   * {@link DebeziumTypeConverter#pgBitString} (using the field schema's declared length)
   * rather than the MySQL-BIT integer mapping. MySQL Bits keeps the integer mapping. A MySQL
   * source's ENUM, SET and JSON values take MySQL's own text ({@link MySqlText}).
   */
  private static Object convertField(Field field, Object raw, Engine engine) {
    try {
      return convertFieldValue(field, raw, engine);
    } catch (DataException e) {
      throw e;
    } catch (RuntimeException e) {
      // A value encoded in a way the converter does not expect (a parse, cast or arithmetic
      // failure) must cost only its own record: put() dead-letters a DataException, but any
      // other exception escapes it and KILLS the task -- every table the task serves stops,
      // and a restart replays the same record.
      throw new DataException(
          "Cannot convert the value of column '" + columnName(field, engine) + "' ("
              + (field.schema().name() != null ? field.schema().name() : field.schema().type())
              + "): " + e,
          e);
    }
  }

  private static Object convertFieldValue(Field field, Object raw, Engine engine) {
    Schema fieldSchema = field.schema();
    if (engine == Engine.MYSQL && raw instanceof String text && fieldSchema.name() != null) {
      switch (fieldSchema.name()) {
        case ENUM_TYPE:
          return MySqlText.enumLabel(text);
        case ENUM_SET_TYPE:
          return MySqlText.setLabels(text);
        case DebeziumTypeConverter.JSON_TYPE:
          return DebeziumTypeConverter.convert(fieldSchema.name(), MySqlText.json(text));
        default:
          break;
      }
    }
    boolean pgSource = engine == Engine.POSTGRES;
    if (pgSource && DebeziumTypeConverter.BITS_TYPE.equals(fieldSchema.name())) {
      return DebeziumTypeConverter.pgBitString(raw, fieldSchema);
    }
    // A PostgreSQL point lands in a text column as its own text, as Full Load writes it; a
    // MySQL POINT keeps the WKB bytes its bytea column holds.
    if (pgSource && DebeziumTypeConverter.POINT_TYPE.equals(fieldSchema.name())) {
      return DebeziumTypeConverter.pgPointText(raw);
    }
    // A PostgreSQL ARRAY column. Schema Conversion stores it as jsonb (DSQL has no array
    // type) and the Full Load wrote PostgreSQL's own to_jsonb text, so render the same --
    // see DebeziumTypeConverter.pgArrayAsJsonb. Gated on ARRAY rather than on a schema NAME
    // because Debezium builds these with SchemaBuilder.array(...) and never names them,
    // which is precisely why convert() passed the List straight through to setObject and
    // every write for the table dead-lettered with SQLSTATE 07006.
    //
    // MySQL is untouched: its value converters emit no array schema at all (SET becomes a
    // String, JSON becomes io.debezium.data.Json), so this branch is unreachable there --
    // and it is gated on pgSource regardless.
    //
    // The ELEMENT schema (valueSchema()) is passed too: it carries the Debezium logical-type
    // name that decides each element's to_jsonb spelling. Without it the renderer saw only the
    // raw Java class and wrote a bare JSON number for timestamp[]/date[]/time[] where to_jsonb
    // writes a quoted ISO string -- valid jsonb, accepted by DSQL, silently unequal to the
    // Full Load bytes.
    if (pgSource && fieldSchema.type() == Schema.Type.ARRAY && raw != null) {
      return DebeziumTypeConverter.pgArrayAsJsonb(raw, fieldSchema.valueSchema());
    }
    if (pgSource && raw instanceof String text && isInet(fieldSchema)) {
      return withNetmask(text);
    }
    return DebeziumTypeConverter.convert(fieldSchema.name(), raw);
  }

  /**
   * The PostgreSQL type of a row field's column in upper case, with no schema ({@code INET},
   * {@code HSTORE}, {@code BPCHAR}), or {@code ""} when the event does not name it. The source
   * connector names it for the types the CDC stack's {@code datatype.propagate.source.type}
   * lists: {@code inet} on infrastructure deployed with plugin v60 or later, {@code hstore},
   * {@code bit} and {@code char(n)} since v62. A column of a domain has the domain's name.
   */
  static String sourceType(Schema schema) {
    String type =
        schema.parameters() == null ? null : schema.parameters().get(SOURCE_COLUMN_TYPE_PARAMETER);
    if (type == null) {
      return "";
    }
    // An extension's type outside the search path arrives as "EXT"."HSTORE".
    return type.substring(type.lastIndexOf('.') + 1)
        .replace("\"", "")
        .toUpperCase(java.util.Locale.ROOT);
  }

  private static boolean isInet(Schema schema) {
    return "INET".equals(sourceType(schema));
  }

  /**
   * An {@code inet} value as PostgreSQL's cast to {@code text} spells it, which is what Full
   * Load wrote into a {@code text} column: a single host with its netmask ({@code
   * 192.0.2.1/32}, {@code 2001:db8::1/128}). Debezium sends the type's output form, which
   * leaves that netmask out; an {@code inet} column stores either form as the same value.
   */
  private static String withNetmask(String text) {
    if (text.isEmpty() || text.indexOf('/') >= 0) {
      return text;
    }
    return text + (text.indexOf(':') >= 0 ? "/128" : "/32");
  }

  /**
   * Spells the {@code inet} columns of a record key as {@link #withNetmask}. A key schema does
   * not carry the source type parameter, so the column is looked up in the envelope's row
   * schema (present on every event, a delete's included).
   */
  private static void keyWithNetmask(
      Struct envelope, List<String> pkColumns, List<Object> pkValues) {
    Field before = envelope.schema().field("before");
    if (before == null || before.schema().type() != Schema.Type.STRUCT) {
      return;
    }
    for (int i = 0; i < pkColumns.size(); i++) {
      Field column = fieldOf(before.schema(), pkColumns.get(i));
      if (column != null && isInet(column.schema()) && pkValues.get(i) instanceof String text) {
        pkValues.set(i, withNetmask(text));
      }
    }
  }

  /**
   * Extract an UPSERT after-image, dropping any column whose value is the PostgreSQL TOAST
   * unavailable-value placeholder (see {@link #TOAST_UNAVAILABLE_PLACEHOLDER}) for a
   * PostgreSQL source (see {@link #parse}). For a MySQL source every column is kept (MySQL has
   * no TOAST, so the sentinel there would only ever be genuine user data that must NOT be
   * dropped).
   *
   * <p>An omitted column is simply absent from the rendered {@code INSERT ... ON CONFLICT
   * DO UPDATE SET ...}, so its existing DSQL value is preserved (a partial upsert) instead
   * of being overwritten with the sentinel. The primary key is never TOASTed, so it is
   * never dropped -- and the {@code ON CONFLICT} target comes from the record key, not this
   * after-image, so dropping a non-key column cannot affect conflict resolution.
   *
   * <p><b>Known limitation:</b> an UPDATE of the primary key arrives as a delete and an insert,
   * and the inserted row has no value to keep, so an omitted column is NULL there. The source
   * connector looks a text or JSON value up again first, but not a bytea or a uuid[]; the
   * prerequisite check names those columns.
   *
   * <p>Debezium marks an unchanged TOASTed value only in the types
   * {@link #isToastPlaceholder} reads. A {@code numeric} of thousands of digits, an array of any
   * other element type and a PostGIS value arrive as a plain {@code NULL}, which this method
   * cannot tell from an UPDATE that set NULL, so the upsert writes it over the real value. The
   * source connector's {@code ReselectColumnsPostProcessor} reads such a value again from the
   * source where it can; the prerequisite check names the columns it cannot cover.
   *
   * @return false when a placeholder column was omitted (the image is partial), else true
   */
  private static boolean extractAfterImage(
      Object after, List<String> names, List<Object> values, Engine engine) {
    if (!(after instanceof Struct struct)) {
      return true;
    }
    boolean complete = true;
    for (Field field : struct.schema().fields()) {
      Object raw = rawFieldValue(struct, field);
      if (engine == Engine.POSTGRES && isToastPlaceholder(raw)) {
        complete = false;
        continue; // unchanged TOAST value: omit so the existing target value is kept
      }
      names.add(columnName(field, engine));
      values.add(convertField(field, raw, engine));
    }
    return complete;
  }

  /** The columns that {@code event} leaves out of {@code record}'s after-image. */
  static List<String> leftOut(SinkRecord record, ChangeEvent event) {
    Struct envelope = (Struct) record.value();
    Struct after = optStruct(envelope, "after");
    if (after == null || after.schema().fields().size() == event.columns().size()) {
      return List.of();
    }
    Engine engine = engineOf(envelope);
    return after.schema().fields().stream()
        .map(field -> columnName(field, engine))
        .filter(column -> !event.columns().contains(column))
        .toList();
  }

  /**
   * True when a raw after-image value is Debezium's TOAST unavailable-value placeholder:
   *
   * <ul>
   *   <li>the sentinel string (text/varchar/char/json/jsonb), or its UTF-8 bytes (bytea);
   *   <li>an array holding only it (text[], varchar[], json[], jsonb[]) or only the UUID made
   *       from it (uuid[]);
   *   <li>an array of its 28 bytes as numbers (integer[], bigint[], date[]);
   *   <li>an hstore's JSON with it as the one key and value, also for a bit varying that the
   *       source plugin's converter sends as digits;
   *   <li>the text of a numeric that the converter sends ({@link
   *       DebeziumTypeConverter#decimalText}).
   * </ul>
   *
   * Checked on the RAW value BEFORE type conversion so a {@code json} sentinel is caught before
   * it would be wrapped in a {@code PGobject}. Only consulted for a PostgreSQL source (see
   * {@link #extractAfterImage}), so a MySQL row that happens to carry this exact string is
   * never affected.
   */
  private static boolean isToastPlaceholder(Object raw) {
    if (raw instanceof String s) {
      return TOAST_UNAVAILABLE_PLACEHOLDER.equals(s) || TOAST_PLACEHOLDER_HSTORE.equals(s);
    }
    if (raw instanceof byte[] b) {
      return Arrays.equals(b, TOAST_UNAVAILABLE_PLACEHOLDER_BYTES);
    }
    if (raw instanceof Struct struct) {
      return TOAST_UNAVAILABLE_PLACEHOLDER.equals(DebeziumTypeConverter.decimalText(struct));
    }
    if (!(raw instanceof List<?> elements)) {
      return false;
    }
    if (elements.size() == 1) {
      Object only = elements.get(0);
      return TOAST_UNAVAILABLE_PLACEHOLDER.equals(only) || TOAST_PLACEHOLDER_UUID.equals(only);
    }
    if (elements.size() != TOAST_UNAVAILABLE_PLACEHOLDER_BYTES.length) {
      return false;
    }
    for (int i = 0; i < elements.size(); i++) {
      if (!(elements.get(i) instanceof Number n)
          || n.doubleValue() != TOAST_UNAVAILABLE_PLACEHOLDER_BYTES[i]) {
        return false;
      }
    }
    return true;
  }

  /**
   * Resolve the schema-qualified target table ({@code schema.table}).
   *
   * <p>Debezium's {@code source} block carries the namespace separately from the
   * table: a MySQL source puts the database (which is the schema) in {@code db},
   * a PostgreSQL-style source in {@code schema}. The namespace MUST be preserved
   * so a captured {@code cdc_monitor.heartbeat} lands in DSQL's {@code cdc_monitor}
   * schema -- the same schema-qualified target the Full Load writes to. Dropping it
   * would silently route streamed changes to {@code public} (DSQL's default
   * {@code search_path}), splitting one table across two schemas and colliding any
   * two source databases that share a table name.
   *
   * <p>The result is read back at its FIRST '.' ({@link DsqlDialect#quoteQualified},
   * {@link ValueFit#catalogKey}), so a table name may hold a '.' ({@code shop.orders.v2} is
   * table {@code orders.v2} of {@code shop}) but the namespace may not. An event this cannot
   * name exactly is dead-lettered ({@code DsqlSinkTask.put} quarantines a
   * {@link DataException}) rather than written to a table guessed at: one with no
   * {@code source.table} (the topic is not read -- {@code <prefix>.<db>.<table>} cannot be
   * split when a name holds a '.'), one whose database or schema name holds a '.', and one
   * with no namespace whose table name holds a '.'.
   */
  private static String resolveTable(Struct envelope) {
    Struct source = optStruct(envelope, "source");
    String table = source == null ? null : optString(source, "table");
    if (table == null || table.isEmpty()) {
      throw new DataException(
          "Cannot resolve the target table: the change event has no source.table, and the sink"
              + " does not guess a table from its topic.");
    }
    String ns = optString(source, "schema");
    if (ns == null || ns.isEmpty()) {
      ns = optString(source, "db");
    }
    if (ns == null || ns.isEmpty()) {
      if (table.indexOf('.') >= 0) {
        throw new DataException(
            "Cannot apply a change to table "
                + table
                + ": the change event names no database or schema, and the table name holds a"
                + " '.', so the change is dead-lettered rather than written to a table read from"
                + " a split name.");
      }
      return table;
    }
    if (ns.indexOf('.') >= 0) {
      throw new DataException(
          "Cannot apply a change to table "
              + ns
              + "."
              + table
              + ": its database or schema name, "
              + ns
              + ", holds a '.', which the tool does not support (Evaluation reports it"
              + " Unsupported, DOTTED_SCHEMA_NAME), so the change is dead-lettered rather than"
              + " written to a table read from a split name.");
    }
    return ns + "." + table;
  }

  /** Whether a change envelope comes from a PostgreSQL source (its {@code source.connector}). */
  static boolean isPostgresSource(Struct envelope) {
    return engineOf(envelope) == Engine.POSTGRES;
  }

  /**
   * The source engine by the envelope's {@code source.connector}. A row Debezium read with a
   * query (op {@code r}) already has MySQL's own text, so it is {@link Engine#OTHER}.
   */
  private static Engine engineOf(Struct envelope) {
    Struct source = envelope != null ? optStruct(envelope, "source") : null;
    String connector = source == null ? null : optString(source, "connector");
    if ("postgresql".equals(connector)) {
      return Engine.POSTGRES;
    }
    return "mysql".equals(connector) && !"r".equals(optString(envelope, "op"))
        ? Engine.MYSQL
        : Engine.OTHER;
  }

  private static String optString(Struct struct, String field) {
    if (struct.schema().field(field) == null) {
      return null;
    }
    Object value = struct.get(field);
    return value == null ? null : value.toString();
  }

  private static Struct optStruct(Struct struct, String field) {
    if (struct.schema().field(field) == null) {
      return null;
    }
    Object value = struct.get(field);
    return value instanceof Struct nested ? nested : null;
  }

  /** Read an epoch-millis long field (e.g. source.ts_ms); 0 when absent/null. Null-safe. */
  private static long optLong(Struct struct, String field) {
    if (struct == null || struct.schema().field(field) == null) {
      return 0L;
    }
    Object value = struct.get(field);
    return value instanceof Number number ? number.longValue() : 0L;
  }
}
