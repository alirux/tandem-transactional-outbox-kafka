package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;

/**
 * Base for the JDBC integration tests: the shared PostgreSQL container of
 * {@code TandemInboxTestContainer}, with the baseline applied and the mark and operation tables emptied before each
 * test. Tagged {@code integration} so it runs under {@code integrationTest} (needs Docker), not the Docker-free {@code test} task.
 *
 * <p>The image is {@code postgres:16-alpine} unless the {@code tandem.inbox.test.postgres.image}
 * system property names another one, which is how the suite runs on the other supported majors.
 */
@Tag("integration")
abstract class AbstractPostgresIT {

    private static final DataSource DATA_SOURCE = TandemInboxTestContainer.dataSource();

    @BeforeEach
    void emptyTheMarkTable() {
        // Never tandem_inbox_meta: it carries the schema version.
        execute("TRUNCATE tandem_inbox_mark, tandem_inbox_operation");
    }

    /** A new connection in auto commit mode; the caller closes it. */
    static Connection connect() throws SQLException {
        return DATA_SOURCE.getConnection();
    }

    /** A new connection with a transaction open at {@code READ COMMITTED}; the caller closes it. */
    static Connection begin() throws SQLException {
        Connection connection = connect();
        connection.setAutoCommit(false);
        return connection;
    }

    /** Runs each statement in its own transaction, on a connection of its own. */
    static void execute(String... statements) {
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("test SQL failed", e);
        }
    }

    /** The backend process id of a connection, to find it in {@code pg_stat_activity}. */
    static int backendPid(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT pg_backend_pid()")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    /**
     * Returns once the backend {@code pid} waits on a lock, so an interleaving is driven by what the
     * database reports and not by a sleep. Fails after ten seconds.
     */
    static void awaitBlockedOnALock(int pid) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (Connection connection = connect(); Statement statement = connection.createStatement()) {
            while (true) {
                try (ResultSet rs = statement.executeQuery("SELECT count(*) FROM pg_stat_activity"
                        + " WHERE pid = " + pid + " AND wait_event_type = 'Lock'")) {
                    rs.next();
                    if (rs.getInt(1) == 1) {
                        return;
                    }
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("backend " + pid + " never waited on a lock");
                }
                Thread.sleep(10);
            }
        }
    }
}
