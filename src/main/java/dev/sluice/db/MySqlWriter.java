package dev.sluice.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.sluice.config.SluiceConfig;
import dev.sluice.model.WriteCommand;
import dev.sluice.sql.SqlBuilder;
import dev.sluice.sql.SqlStatement;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.util.List;

/** Applies write commands to MySQL in transactions. */
public final class MySqlWriter implements AutoCloseable {

    private final HikariDataSource ds;

    public MySqlWriter(SluiceConfig cfg) {
        HikariConfig hc = new HikariConfig();
        hc.setPoolName("sluice-mysql");
        hc.setJdbcUrl(cfg.jdbcUrl());
        hc.setUsername(cfg.dbUser());
        hc.setPassword(cfg.dbPassword());
        hc.setMaximumPoolSize(cfg.dbPoolSize());
        hc.setAutoCommit(false);
        // Don't fail startup if the DB is briefly unavailable; the drain loop backs off instead.
        hc.setInitializationFailTimeout(-1);
        hc.setConnectionTimeout(10_000);
        hc.addDataSourceProperty("cachePrepStmts", "true");
        hc.addDataSourceProperty("useServerPrepStmts", "true");
        hc.addDataSourceProperty("prepStmtCacheSize", "256");
        hc.addDataSourceProperty("rewriteBatchedStatements", "true");
        this.ds = new HikariDataSource(hc);
    }

    /** Applies all commands in one transaction (all or nothing), batching inserts where possible. */
    public void writeBatch(List<WriteCommand> commands) throws SQLException {
        execute(SqlBuilder.plan(commands));
    }

    /** Applies one command in its own transaction. */
    public void writeOne(WriteCommand command) throws SQLException {
        execute(List.of(SqlBuilder.single(command)));
    }

    private void execute(List<SqlStatement> statements) throws SQLException {
        try (Connection conn = ds.getConnection()) {
            try {
                for (SqlStatement s : statements) {
                    try (PreparedStatement ps = conn.prepareStatement(s.sql())) {
                        List<Object> params = s.params();
                        for (int i = 0; i < params.size(); i++) ps.setObject(i + 1, params.get(i));
                        ps.executeUpdate();
                    }
                }
                conn.commit();
            } catch (SQLException e) {
                rollbackQuietly(conn, e);
                throw e;
            }
        }
    }

    private static void rollbackQuietly(Connection conn, SQLException cause) {
        try {
            conn.rollback();
        } catch (SQLException re) {
            cause.addSuppressed(re);
        }
    }

    /**
     * True when the failure is about reaching the database (down, network, pool timeout, deadlock/lock wait),
     * not about the data. Such failures should be retried later instead of counted against a message.
     */
    public static boolean isTransient(SQLException e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof SQLTransientConnectionException
                    || t instanceof SQLNonTransientConnectionException
                    || t instanceof SQLRecoverableException) {
                return true;
            }
            if (t instanceof SQLException se) {
                String state = se.getSQLState();
                if (state != null && state.startsWith("08")) return true; // connection exception class
                int code = se.getErrorCode();
                if (code == 1213 || code == 1205) return true;            // deadlock, lock wait timeout
            }
        }
        return false;
    }

    @Override
    public void close() {
        ds.close();
    }
}
