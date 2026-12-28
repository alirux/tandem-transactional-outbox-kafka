package com.codingful.tandem.inbox.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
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

    /**
     * A new connection in auto commit mode; the caller closes it.
     *
     * @param options Connector/J properties, as {@code name=value} pairs
     */
    static Connection connect(String... options) throws SQLException {
        return open(container(), options);
    }

    private static synchronized MySQLContainer<?> container() {
        if (mysql == null) {
            MySQLContainer<?> container =
                    new MySQLContainer<>(System.getProperty("tandem.inbox.test.mysql.image", "mysql:8.4"));
            container.start();
            applyBaseline(container);
            mysql = container;
        }
        return mysql;
    }

    private static Connection open(MySQLContainer<?> container, String... options) throws SQLException {
        String url = container.getJdbcUrl();
        if (options.length > 0) {
            url += (url.contains("?") ? "&" : "?") + String.join("&", options);
        }
        return DriverManager.getConnection(url, container.getUsername(), container.getPassword());
    }

    private static void applyBaseline(MySQLContainer<?> container) {
        try (InputStream in = MySqlTestDatabase.class.getClassLoader().getResourceAsStream(BASELINE)) {
            if (in == null) {
                throw new IllegalStateException("baseline not on the classpath: " + BASELINE);
            }
            String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            // The script is several statements, which the driver sends together only when asked to.
            try (Connection connection = open(container, "allowMultiQueries=true");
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
