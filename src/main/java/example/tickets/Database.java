package example.tickets;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.pool.HikariPool.PoolInitializationException;
import example.tickets.Settings.DatabaseSettings;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * One side's connection pool and tables. Every operation runs in its own transaction.
 *
 * <p>Both sides use the same PostgreSQL database here, but different schemas and pools. They never share a
 * transaction, so they could just as well use separate databases.
 */
public final class Database implements AutoCloseable {

    private final HikariDataSource dataSource;

    private Database(DatabaseSettings settings, String... schema) {
        var config = new HikariConfig();
        config.setJdbcUrl(settings.url());
        config.setUsername(settings.user());
        config.setPassword(settings.password());
        config.setMaximumPoolSize(5);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(3_000);
        config.addDataSourceProperty("socketTimeout", "10"); // seconds; a dead server must not block us forever
        try {
            dataSource = new HikariDataSource(config);
        } catch (PoolInitializationException e) {
            throw new InfrastructureException("Cannot connect to " + settings.url(), e);
        }
        try {
            for (String statement : schema) {
                execute(statement);
            }
        } catch (RuntimeException e) {
            dataSource.close();
            throw e;
        }
    }

    /** The producer side. The scans table is also the outbox. */
    public static Database gateSide(DatabaseSettings settings) {
        return new Database(settings, "CREATE SCHEMA IF NOT EXISTS gate", """
                CREATE TABLE IF NOT EXISTS gate.scans (
                    event_id   UUID PRIMARY KEY,
                    seq        BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
                    ticket_id  VARCHAR(100) NOT NULL,
                    gate       VARCHAR(100) NOT NULL,
                    scanned_at TIMESTAMPTZ NOT NULL,
                    status     TEXT DEFAULT 'PENDING' NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED'))
                )""", """
                CREATE INDEX IF NOT EXISTS scans_pending ON gate.scans (seq) WHERE status = 'PENDING'""");
    }

    /** The consumer side. Its primary keys are what makes processing idempotent. */
    public static Database entrySide(DatabaseSettings settings) {
        return new Database(settings, "CREATE SCHEMA IF NOT EXISTS entry", """
                CREATE TABLE IF NOT EXISTS entry.processed_events (
                    event_id UUID PRIMARY KEY
                )""", """
                CREATE TABLE IF NOT EXISTS entry.consumed_tickets (
                    ticket_id TEXT PRIMARY KEY,
                    event_id  UUID NOT NULL,
                    gate      TEXT NOT NULL
                )""", """
                CREATE TABLE IF NOT EXISTS entry.rejected_entries (
                    event_id  UUID PRIMARY KEY,
                    ticket_id TEXT NOT NULL,
                    gate      TEXT NOT NULL
                )""");
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    /** Commits if the work returns normally; rolls back if it throws. */
    public <T> T inTransaction(Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure); // the first error says what went wrong
                }
                throw e;
            }
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    public void execute(String sql) {
        inTransaction(connection -> {
            try (var statement = connection.createStatement()) {
                return statement.execute(sql);
            }
        });
    }

    @Override
    public void close() {
        dataSource.close();
    }

    public static final class DatabaseException extends RuntimeException {
        DatabaseException(SQLException cause) {
            super(cause.getMessage(), cause);
        }

        /**
         * True if PostgreSQL refused the data itself: SQLSTATE class 22 (data exception) or 23 (constraint violation).
         * Anything else, such as a lost connection, says nothing about the data.
         */
        public boolean isCausedByData() {
            String state = ((SQLException) getCause()).getSQLState();
            return state != null && (state.startsWith("22") || state.startsWith("23"));
        }
    }
}
