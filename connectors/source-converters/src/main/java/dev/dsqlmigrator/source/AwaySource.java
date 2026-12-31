// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import java.sql.SQLException;
import java.time.Duration;
import org.apache.kafka.connect.errors.RetriableException;

/**
 * Lets a source task that starts while its database is away try again, for {@link #LIMIT}. Debezium
 * notices a reboot or a failover as a lost connection and starts the task again, and for it a
 * database that is still away then is a final error: CDC would stop for good. After the limit the
 * error is final, so that the alarm and the app show it.
 */
final class AwaySource {

  static final Duration LIMIT = Duration.ofMinutes(30);

  private boolean away;
  private long since;

  /** What to throw for a start that failed with {@code error} at {@code now} (nanoseconds). */
  RuntimeException failed(RuntimeException error, long now) {
    if (!isConnectionError(error)) {
      return error;
    }
    if (!away) {
      away = true;
      since = now;
    }
    return now - since < LIMIT.toNanos()
        ? new RetriableException("The source database does not answer: it is tried again.", error)
        : error;
  }

  void started() {
    away = false;
  }

  /**
   * A lost or refused connection (08), or a PostgreSQL server that stops or starts up (57P0) or
   * has no connection left, as when all clients return after a reboot (53300).
   */
  static boolean isConnectionError(Throwable error) {
    for (Throwable e = error; e != null; e = e.getCause()) {
      if (e instanceof SQLException sql
          && sql.getSQLState() != null
          && (sql.getSQLState().startsWith("08")
              || sql.getSQLState().startsWith("57P0")
              || sql.getSQLState().equals("53300"))) {
        return true;
      }
    }
    return false;
  }
}
