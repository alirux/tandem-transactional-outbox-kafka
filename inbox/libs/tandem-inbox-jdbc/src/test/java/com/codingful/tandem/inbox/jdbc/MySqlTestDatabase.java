package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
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
 * What the tests need of the MySQL of {@code TandemInboxTestContainer}: connections with driver settings, other
 * databases on the same server, and what waits on a lock (LLD-mysql §8).
 */
final class MySqlTestDatabase {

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
            run(name, TandemInboxTestContainer.MYSQL_BASELINE);
        }
        return dataSource(container(), name, "root");
    }

    /** A database made by {@link #database}, through a new user with these privileges on its tables, and no other. */
    static DataSource restrictedTo(String database, String... privileges) throws SQLException {
        execute(administrator(), "DROP USER IF EXISTS restricted",
                "CREATE USER restricted IDENTIFIED BY '" + container().getPassword() + "'");
        for (String privilege : privileges) {
            String[] onTable = privilege.split(" ON ");
            execute(administrator(), "GRANT " + onTable[0] + " ON " + database + "." + onTable[1] + " TO restricted");
        }
        return dataSource(container(), database, "restricted");
    }

    /** Ends the session of a connection, as a server that restarts does. */
    static void drop(Connection connection) throws SQLException {
        execute(administrator(), "KILL " + connectionId(connection));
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

    private static MySQLContainer<?> container() {
        return TandemInboxTestContainer.mysql();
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

    /** Runs an SQL script of the classpath as it is, the way a tool that knows nothing of Liquibase does. */
    static void run(String database, String script) {
        try {
            String sql = resource(script);
            // The script is several statements, which the driver sends together only when asked to.
            try (Connection connection = dataSource(container(), database, "root", "allowMultiQueries=true")
                    .getConnection();
                 Statement statement = connection.createStatement()) {
                boolean rows = statement.execute(sql);
                // An error in a later statement of the script is raised only when its result is reached.
                while (rows || statement.getUpdateCount() != -1) {
                    rows = statement.getMoreResults();
                }
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("could not run " + script, e);
        }
    }

    static String resource(String name) throws IOException {
        try (InputStream in = MySqlTestDatabase.class.getClassLoader().getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException(name + " is not on the classpath");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
