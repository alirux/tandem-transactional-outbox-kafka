package com.codingful.tandem.inbox.jdbc;

import com.mysql.cj.jdbc.MysqlDataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.testcontainers.containers.MySQLContainer;

/**
 * A MySQL with the Tandem Inbox baseline applied, started on first use and shared by the JVM (LLD-mysql §8). It
 * lives in the tests of this module, and not in {@code TandemInboxTestContainer}, as long as the stores do not run
 * on MySQL: that class is published.
 */
final class MySqlTestDatabase {

    private static final String BASELINE = "tandem/inbox/schema/mysql/tandem-inbox-baseline.sql";

    private static MySQLContainer<?> mysql;

    private MySqlTestDatabase() {
    }

    /** @param options Connector/J properties, as {@code name=value} pairs */
    static DataSource dataSource(String... options) {
        return dataSource(container(), container().getDatabaseName(), container().getUsername(), options);
    }

    /** A new connection in auto commit mode; the caller closes it. The options are those of {@link #dataSource}. */
    static Connection connect(String... options) throws SQLException {
        return dataSource(options).getConnection();
    }

    /** A new connection with a transaction open at {@code isolation}; the caller closes it. */
    static Connection begin(int isolation) throws SQLException {
        Connection connection = connect();
        connection.setTransactionIsolation(isolation);
        connection.setAutoCommit(false);
        return connection;
    }

    /** Runs each statement in its own transaction, on a connection of its own. */
    static void execute(String... statements) throws SQLException {
        execute(dataSource(), statements);
    }

    static void execute(DataSource dataSource, String... statements) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    static void emptyTheTables() throws SQLException {
        // Never tandem_inbox_meta: it carries the schema version.
        execute("DELETE FROM tandem_inbox_mark", "DELETE FROM tandem_inbox_operation");
    }

    /** Another database of the same server, dropped first when it exists, to change its schema. */
    static DataSource database(String name, boolean baseline) throws SQLException {
        execute(administrator(), "DROP DATABASE IF EXISTS " + name, "CREATE DATABASE " + name);
        if (baseline) {
            applyBaseline(container(), name);
        }
        return dataSource(container(), name, "root");
    }

    /** The id of a connection, to find it with {@link #awaitBlockedOnALock}. */
    static long connectionId(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT CONNECTION_ID()")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /**
     * Returns once the connection waits on a row lock, so an interleaving is driven by what the database reports and
     * not by a sleep. Fails after ten seconds.
     */
    static void awaitBlockedOnALock(long connectionId) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (Connection connection = administrator().getConnection();
             Statement statement = connection.createStatement()) {
            while (true) {
                try (ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM performance_schema.data_lock_waits w"
                        + " JOIN performance_schema.threads t ON t.thread_id = w.requesting_thread_id"
                        + " WHERE t.processlist_id = " + connectionId)) {
                    rs.next();
                    if (rs.getInt(1) > 0) {
                        return;
                    }
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("connection " + connectionId + " never waited on a lock");
                }
                Thread.sleep(10);
            }
        }
    }

    private static DataSource administrator() {
        return dataSource(container(), container().getDatabaseName(), "root");
    }

    private static synchronized MySQLContainer<?> container() {
        if (mysql == null) {
            MySQLContainer<?> container =
                    new MySQLContainer<>(System.getProperty("tandem.inbox.test.mysql.image", "mysql:8.4"));
            container.start();
            applyBaseline(container, container.getDatabaseName());
            mysql = container;
        }
        return mysql;
    }

    private static DataSource dataSource(MySQLContainer<?> container, String database, String user,
            String... options) {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl("jdbc:mysql://" + container.getHost() + ":"
                + container.getMappedPort(MySQLContainer.MYSQL_PORT) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + (options.length == 0 ? "" : "&" + String.join("&", options)));
        dataSource.setUser(user);
        // The container gives the root user the password of its own user.
        dataSource.setPassword(container.getPassword());
        return dataSource;
    }

    private static void applyBaseline(MySQLContainer<?> container, String database) {
        try (InputStream in = MySqlTestDatabase.class.getClassLoader().getResourceAsStream(BASELINE)) {
            if (in == null) {
                throw new IllegalStateException("baseline not on the classpath: " + BASELINE);
            }
            String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            // The script is several statements, which the driver sends together only when asked to.
            try (Connection connection = dataSource(container, database, "root", "allowMultiQueries=true")
                    .getConnection();
                 Statement statement = connection.createStatement()) {
                boolean rows = statement.execute(sql);
                // An error in a later statement of the script is raised only when its result is reached.
                while (rows || statement.getUpdateCount() != -1) {
                    rows = statement.getMoreResults();
                }
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("could not apply the baseline", e);
        }
    }
}
