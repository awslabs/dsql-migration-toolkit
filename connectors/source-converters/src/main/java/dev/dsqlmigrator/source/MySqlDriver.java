// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dev.dsqlmigrator.source;

import com.mysql.cj.MysqlConnection;
import com.mysql.cj.Query;
import com.mysql.cj.ServerVersion;
import com.mysql.cj.interceptors.QueryInterceptor;
import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.jdbc.NonRegisteringDriver;
import com.mysql.cj.log.Log;
import com.mysql.cj.protocol.Resultset;
import com.mysql.cj.protocol.ServerSession;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.function.Supplier;

/**
 * MySQL's JDBC driver for Debezium 2.7, which asks for the binary log position with a statement
 * that MySQL 8.4 does not have. The driver then sends {@code SHOW BINARY LOG STATUS}, whose result
 * has the same columns.
 *
 * <p>Without it a connector cannot start on MySQL 8.4 when the source uses GTIDs, or without a
 * position.
 */
public final class MySqlDriver extends NonRegisteringDriver {

  public MySqlDriver() throws SQLException {}

  // Debezium removes queryInterceptors from its configuration, so it is added here.
  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    Properties properties = new Properties();
    properties.putAll(info);
    properties.setProperty("queryInterceptors", BinaryLogStatus.class.getName());
    return super.connect(url, properties);
  }

  /** Answers the one statement; every other one goes to the server as it is. */
  public static final class BinaryLogStatus implements QueryInterceptor {

    private static final String SENT = "SHOW MASTER STATUS";
    private static final String MYSQL_8_4 = "SHOW BINARY LOG STATUS";

    private JdbcConnection connection;

    @Override
    public QueryInterceptor init(MysqlConnection conn, Properties props, Log log) {
      connection = (JdbcConnection) conn;
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends Resultset> T preProcess(Supplier<String> sql, Query query) {
      if (sql == null || !SENT.equals(sql.get())) {
        return null;
      }
      ServerVersion version = connection.getSession().getServerSession().getServerVersion();
      if (!version.meetsMinimum(new ServerVersion(8, 4, 0))) {
        return null;
      }
      try {
        Statement statement = connection.createStatement();
        statement.closeOnCompletion();
        return (T) statement.executeQuery(MYSQL_8_4);
      } catch (SQLException e) {
        throw new IllegalStateException(MYSQL_8_4 + " failed: " + e.getMessage(), e);
      }
    }

    @Override
    public <T extends Resultset> T postProcess(
        Supplier<String> sql, Query query, T result, ServerSession session) {
      return null;
    }

    @Override
    public boolean executeTopLevelOnly() {
      return false;
    }

    @Override
    public void destroy() {}
  }
}
