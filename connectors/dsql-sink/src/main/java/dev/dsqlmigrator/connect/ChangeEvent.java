// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*
 * Custom Aurora DSQL Kafka Connect sink connector.
 */
package dev.dsqlmigrator.connect;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

/**
 * A parsed Debezium change event ready to apply to DSQL.
 *
 * <p>An upsert carries the full set of {@code columns}/{@code values} (the
 * after-image) plus the {@code pkColumns}/{@code pkValues} used for the
 * {@code ON CONFLICT} target. A delete carries only the PK. Built by
 * {@link DebeziumEvents#parse}.
 *
 * <p><b>Source-keyed records (re-keyed tables, G15).</b> For a table listed in
 * {@code target.key.columns} whose change record is keyed on the SOURCE primary key, the PK
 * is the Aurora DSQL COMPOSITE key, projected from the row image, and the event also carries
 * the record key as its {@link #sourceKeyColumns() source key}. An UPDATE that changes a
 * composite-key column is a {@link #isMove() move}: its old composite key (from the
 * before-image) is deleted before the new image is upserted, in one transaction
 * ({@link #moveDelete()}). Once the target's unique index on the source key is valid, a
 * delete (or a move's delete) is keyed on the source key instead ({@link #keyedBySourceKey()},
 * {@link #withMoveDeleteBySourceKey()}), and an UPDATE whose old composite key is unknown
 * ({@link #oldKeyUnknown()}) becomes a move that replaces the row holding its source key. Every
 * other event carries none of this and is unchanged.
 */
final class ChangeEvent {

  private final String table;
  private final boolean delete;
  // The op kind, as its effect on the target's row count: +1 for an insert (Debezium op c/r),
  // -1 for a delete (op d), 0 for an update (op u: an upsert of an existing row does not change
  // the count). isInsert / isUpdate / isDelete read it, and the per-table applied-ops monitor
  // metrics (InsertsApplied / UpdatesApplied / DeletesApplied) count each applied event by it.
  // The sink never sees a Debezium tombstone here: DsqlSinkTask.put skips each one, because
  // the op=d before it already applied the source DELETE.
  private final int netRowDelta;
  private final List<String> columns;
  private final List<Object> values;
  private final List<String> pkColumns;
  private final List<Object> pkValues;
  // Debezium source commit time (epoch millis, from the event's source.ts_ms).
  // The sink computes end-to-end replication lag = apply-wall-clock - sourceTsMs at
  // apply time and emits it as the ReplicationLagMs monitor metric. 0 when the event's source
  // block carried no ts_ms, in which case lag is not recorded.
  private final long sourceTsMs;
  // Source-keyed records only (see the class javadoc); null for every other event. The record
  // key -- the SOURCE primary key -- as its column names and type-converted values.
  private final List<String> sourceKeyColumns;
  private final List<Object> sourceKeyValues;
  // A move only: the OLD composite key, projected from the before-image. Null otherwise.
  private final List<Object> movedFromPkValues;
  // A move only: delete the old row by the source key (the unique index on it is valid).
  private final boolean moveBySourceKey;
  // A source-keyed UPDATE with no before-image and a complete after-image (see
  // withOldKeyUnknown); false for every other event, a move included.
  private final boolean oldKeyUnknown;
  // A delete only (the delete of a move whose old key was unknown, see moveDelete): the row
  // matched by the key is spared when these columns already hold these values. Null otherwise.
  private final List<String> unlessColumns;
  private final List<Object> unlessValues;

  private ChangeEvent(
      String table,
      boolean delete,
      int netRowDelta,
      List<String> columns,
      List<Object> values,
      List<String> pkColumns,
      List<Object> pkValues,
      long sourceTsMs) {
    this(
        table, delete, netRowDelta, columns, values, pkColumns, pkValues, sourceTsMs,
        null, null, null, false, false, null, null);
  }

  private ChangeEvent(
      String table,
      boolean delete,
      int netRowDelta,
      List<String> columns,
      List<Object> values,
      List<String> pkColumns,
      List<Object> pkValues,
      long sourceTsMs,
      List<String> sourceKeyColumns,
      List<Object> sourceKeyValues,
      List<Object> movedFromPkValues,
      boolean moveBySourceKey,
      boolean oldKeyUnknown,
      List<String> unlessColumns,
      List<Object> unlessValues) {
    this.table = table;
    this.delete = delete;
    this.netRowDelta = netRowDelta;
    this.columns = columns;
    this.values = values;
    this.pkColumns = pkColumns;
    this.pkValues = pkValues;
    this.sourceTsMs = sourceTsMs;
    this.sourceKeyColumns = sourceKeyColumns;
    this.sourceKeyValues = sourceKeyValues;
    this.movedFromPkValues = movedFromPkValues;
    this.moveBySourceKey = moveBySourceKey;
    this.oldKeyUnknown = oldKeyUnknown;
    this.unlessColumns = unlessColumns;
    this.unlessValues = unlessValues;
  }

  /** An UPDATE (op u): applied as an idempotent upsert; net row delta 0. */
  static ChangeEvent upsert(
      String table,
      List<String> columns,
      List<Object> values,
      List<String> pkColumns,
      List<Object> pkValues,
      long sourceTsMs) {
    return new ChangeEvent(
        table, false, 0, List.copyOf(columns), values,
        List.copyOf(pkColumns), pkValues, sourceTsMs);
  }

  /** An INSERT (op c / snapshot r): same upsert apply, but net row delta +1. */
  static ChangeEvent insert(
      String table,
      List<String> columns,
      List<Object> values,
      List<String> pkColumns,
      List<Object> pkValues,
      long sourceTsMs) {
    return new ChangeEvent(
        table, false, 1, List.copyOf(columns), values,
        List.copyOf(pkColumns), pkValues, sourceTsMs);
  }

  /** A DELETE from an {@code op=d} envelope: applied by key, net row delta -1. */
  static ChangeEvent delete(
      String table, List<String> pkColumns, List<Object> pkValues, long sourceTsMs) {
    return new ChangeEvent(
        table, true, -1, List.of(), List.of(), List.copyOf(pkColumns), pkValues, sourceTsMs);
  }

  /** This delete as a reset: it keeps the row, and sets its {@code columns} to their defaults. */
  ChangeEvent asReset(List<String> columns) {
    if (!delete) {
      throw new IllegalStateException("only a delete can be a reset");
    }
    return new ChangeEvent(
        table, true, netRowDelta, columns, List.of(), pkColumns, pkValues, sourceTsMs);
  }

  /** Whether this delete is a reset ({@link #asReset}) of its {@link #columns()}. */
  boolean isReset() {
    return delete && !columns.isEmpty();
  }

  String table() {
    return table;
  }

  boolean isDelete() {
    return delete;
  }

  /** An INSERT (Debezium op c / snapshot r): applied as an upsert, net row delta +1. */
  boolean isInsert() {
    return !delete && netRowDelta == 1;
  }

  /** An UPDATE (Debezium op u): applied as an idempotent upsert, net row delta 0. */
  boolean isUpdate() {
    return !delete && netRowDelta == 0;
  }

  /**
   * +1 insert / 0 update / -1 delete. Encodes the op kind (see {@link #isInsert()} /
   * {@link #isUpdate()} / {@link #isDelete()}); summed it also gives a table's net
   * row-count change over a committed chunk.
   */
  int netRowDelta() {
    return netRowDelta;
  }

  /** Source commit time (epoch millis) from source.ts_ms; 0 if unknown. */
  long sourceTsMs() {
    return sourceTsMs;
  }

  List<String> columns() {
    return columns;
  }

  List<Object> values() {
    return values;
  }

  List<String> pkColumns() {
    return pkColumns;
  }

  List<Object> pkValues() {
    return pkValues;
  }

  /** Whether {@code column} is part of the target's key or of the source's. */
  boolean isKeyColumn(String column) {
    return pkColumns.contains(column)
        || (sourceKeyColumns != null && sourceKeyColumns.contains(column));
  }

  /** This event with {@code f(column, value)} for every value it holds, its keys' included. */
  ChangeEvent mapValues(BiFunction<String, Object, Object> f) {
    return new ChangeEvent(
        table, delete, netRowDelta, columns, map(columns, values, f), pkColumns,
        map(pkColumns, pkValues, f), sourceTsMs, sourceKeyColumns,
        map(sourceKeyColumns, sourceKeyValues, f), map(pkColumns, movedFromPkValues, f),
        moveBySourceKey, oldKeyUnknown, unlessColumns, map(unlessColumns, unlessValues, f));
  }

  /** {@code values} itself when {@code f} changes none (or it is null). */
  private static List<Object> map(
      List<String> columns, List<Object> values, BiFunction<String, Object, Object> f) {
    List<Object> out = values;
    for (int i = 0; values != null && i < values.size(); i++) {
      Object mapped = f.apply(columns.get(i), values.get(i));
      if (mapped != values.get(i)) {
        if (out == values) {
          out = new ArrayList<>(values);
        }
        out.set(i, mapped);
      }
    }
    return out;
  }

  // --- Source-keyed records (re-keyed tables, G15) ---------------------------------------

  /** This event, carrying the record key ({@code columns}/{@code values}) as its source key. */
  ChangeEvent withSourceKey(List<String> columns, List<Object> values) {
    return new ChangeEvent(
        table, delete, netRowDelta, this.columns, this.values, pkColumns, pkValues,
        sourceTsMs, List.copyOf(columns), values, movedFromPkValues, moveBySourceKey,
        oldKeyUnknown, null, null);
  }

  /** This upsert as a move from the old composite key {@code oldPkValues}; null: as no move. */
  ChangeEvent withMovedFrom(List<Object> oldPkValues) {
    if (delete) {
      throw new IllegalStateException("a delete cannot be a move");
    }
    return new ChangeEvent(
        table, delete, netRowDelta, columns, values, pkColumns, pkValues, sourceTsMs,
        sourceKeyColumns, sourceKeyValues, oldPkValues, moveBySourceKey, false, null, null);
  }

  /**
   * This source-keyed UPDATE, its old composite key unknown: the change record has no
   * before-image (PostgreSQL REPLICA IDENTITY DEFAULT sends none for an UPDATE that leaves the
   * source key alone), so whether a composite-key column changed cannot be told. Set only for an
   * after-image that carries every column -- a re-insert of one missing an unchanged TOASTed
   * value would lose it. DsqlSinkTask makes it a move by the source key once Aurora DSQL's unique
   * index on it is valid ({@link #withMoveDeleteBySourceKey()}); until then it stays the plain
   * upsert it is.
   */
  ChangeEvent withOldKeyUnknown() {
    if (delete || isInsert() || movedFromPkValues != null || !hasSourceKey()) {
      throw new IllegalStateException("only a source-keyed update can have an unknown old key");
    }
    return new ChangeEvent(
        table, delete, netRowDelta, columns, values, pkColumns, pkValues, sourceTsMs,
        sourceKeyColumns, sourceKeyValues, null, moveBySourceKey, true, null, null);
  }

  /** True for a source-keyed UPDATE whose old composite key is unknown (see above). */
  boolean oldKeyUnknown() {
    return oldKeyUnknown;
  }

  /** True when the record was keyed on the source primary key (a source-keyed record). */
  boolean hasSourceKey() {
    return sourceKeyColumns != null && !sourceKeyColumns.isEmpty();
  }

  /** The record key's columns (the source primary key); null unless {@link #hasSourceKey()}. */
  List<String> sourceKeyColumns() {
    return sourceKeyColumns;
  }

  /** The record key's values; null unless {@link #hasSourceKey()}. */
  List<Object> sourceKeyValues() {
    return sourceKeyValues;
  }

  /**
   * True for an UPDATE that changed a composite-key column -- or, once its delete is keyed on
   * the source key, one whose old composite key is unknown: delete old, then upsert new.
   */
  boolean isMove() {
    return !delete && (movedFromPkValues != null || moveBySourceKey);
  }

  /**
   * A move's OLD composite key (from the before-image); null unless {@link #isMove()}, and for
   * a move whose old key was unknown.
   */
  List<Object> movedFromPkValues() {
    return movedFromPkValues;
  }

  /** True when a move's delete is keyed on the source key (see {@link #moveDelete()}). */
  boolean movesBySourceKey() {
    return moveBySourceKey;
  }

  /**
   * This source-keyed DELETE keyed on the SOURCE key instead of the composite key. Used only
   * once the target's unique index on exactly those columns is valid (DsqlSinkTask).
   */
  ChangeEvent keyedBySourceKey() {
    if (!delete || !hasSourceKey()) {
      throw new IllegalStateException("only a source-keyed delete can be keyed on its source key");
    }
    return new ChangeEvent(
        table, true, netRowDelta, List.of(), List.of(), sourceKeyColumns,
        sourceKeyValues, sourceTsMs, sourceKeyColumns, sourceKeyValues, null, false, false, null,
        null);
  }

  /**
   * This move -- or this UPDATE whose old composite key is unknown, which becomes one: the row
   * holding its source key is replaced by the new image -- its delete keyed on the SOURCE key
   * (see {@link #keyedBySourceKey()}).
   */
  ChangeEvent withMoveDeleteBySourceKey() {
    if (!(isMove() || oldKeyUnknown) || !hasSourceKey()) {
      throw new IllegalStateException("only a source-keyed move can delete by its source key");
    }
    return new ChangeEvent(
        table, delete, netRowDelta, columns, values, pkColumns, pkValues, sourceTsMs,
        sourceKeyColumns, sourceKeyValues, movedFromPkValues, true, false, null, null);
  }

  /**
   * The DELETE a move runs before its upsert, in the same transaction: by the source key when
   * {@link #movesBySourceKey()}, else by the exact OLD composite key. For a move whose old key
   * was unknown, the delete by the source key spares a row that already holds the NEW composite
   * key ({@link #unlessColumns()}), so the upsert then updates it in place and keeps every column
   * the image does not carry -- an excluded column, an unchanged TOASTed value.
   */
  ChangeEvent moveDelete() {
    if (!isMove()) {
      throw new IllegalStateException("not a move");
    }
    if (!moveBySourceKey) {
      return ChangeEvent.delete(table, pkColumns, movedFromPkValues, sourceTsMs);
    }
    ChangeEvent bySourceKey =
        ChangeEvent.delete(table, sourceKeyColumns, sourceKeyValues, sourceTsMs);
    if (movedFromPkValues != null) {
      return bySourceKey;
    }
    List<String> columns = new ArrayList<>();
    List<Object> values = new ArrayList<>();
    for (int i = 0; i < pkColumns.size(); i++) {
      if (!sourceKeyColumns.contains(pkColumns.get(i))) {
        columns.add(pkColumns.get(i));
        values.add(pkValues.get(i));
      }
    }
    if (columns.isEmpty()) {
      return bySourceKey; // no column outside the source key: nothing to compare
    }
    return new ChangeEvent(
        table, true, -1, List.of(), List.of(), bySourceKey.pkColumns, sourceKeyValues,
        sourceTsMs, null, null, null, false, false, List.copyOf(columns), values);
  }

  /**
   * A delete's spared columns: the row matched by its key is kept when these columns already
   * hold {@link #unlessValues()} ({@link #moveDelete()}); null for every other event.
   */
  List<String> unlessColumns() {
    return unlessColumns;
  }

  /** The values {@link #unlessColumns()} are compared with; null for every other event. */
  List<Object> unlessValues() {
    return unlessValues;
  }

  /** The values a delete binds, in placeholder order: its key, then any spared columns. */
  List<Object> deleteBindValues() {
    if (unlessValues == null) {
      return pkValues;
    }
    List<Object> out = new ArrayList<>(pkValues.size() + unlessValues.size());
    out.addAll(pkValues);
    out.addAll(unlessValues);
    return out;
  }
}
