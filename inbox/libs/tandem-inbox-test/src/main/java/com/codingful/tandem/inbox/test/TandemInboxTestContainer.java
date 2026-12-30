package com.codingful.tandem.inbox.test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Containers for integration tests (LLD-test §6): a PostgreSQL and a MySQL, each with the Tandem Inbox baseline
 * applied, and a Kafka (KRaft). Each starts on first use and is shared by the JVM; the Testcontainers reaper
 * removes them at exit.
 *
 * <p>The images of the databases are {@link #postgresImage()} and {@link #mysqlImage()}, so one property moves every
 * suite to another version.
 */
public final class TandemInboxTestContainer {

    /** The classpath location of the baseline, in {@code tandem-inbox-jdbc} (LLD-jdbc §7). */
    public static final String BASELINE = "tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";

    /**
     * The classpath location of the MySQL baseline, in {@code tandem-inbox-jdbc} (LLD-mysql §6).
     *
     * @since 0.2
     */
    public static final String MYSQL_BASELINE = "tandem/inbox/schema/mysql/tandem-inbox-baseline.sql";

    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";

    private static PostgreSQLContainer<?> postgres;
    private static MySQLContainer<?> mysql;
    private static KafkaContainer kafka;

    private TandemInboxTestContainer() {
    }

    /**
     * @return the {@code tandem.inbox.test.postgres.image} system property, else
     *         {@code postgres:16-alpine}
     */
    public static String postgresImage() {
        return System.getProperty("tandem.inbox.test.postgres.image", "postgres:16-alpine");
    }

    /** @return the PostgreSQL container, started with the baseline applied */
    public static synchronized PostgreSQLContainer<?> postgres() {
        if (postgres == null) {
            PostgreSQLContainer<?> container = new PostgreSQLContainer<>(postgresImage());
            container.start();
            postgres = container;
            applyBaseline(BASELINE, () -> dataSource().getConnection());
        }
        return postgres;
    }

    /** @return a {@code DataSource} on {@link #postgres()}; each call opens new connections */
    public static DataSource dataSource() {
        PostgreSQLContainer<?> container = postgres();
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(container.getJdbcUrl());
        dataSource.setUser(container.getUsername());
        dataSource.setPassword(container.getPassword());
        return dataSource;
    }

    /**
     * @return the {@code tandem.inbox.test.mysql.image} system property, else {@code mysql:8.4}
     * @since 0.2
     */
    public static String mysqlImage() {
        return System.getProperty("tandem.inbox.test.mysql.image", "mysql:8.4");
    }

    /**
     * The driver, {@code com.mysql:mysql-connector-j}, is not a dependency of this module: the application's tests
     * bring it.
     *
     * @return the MySQL container, started with the baseline applied
     * @throws IllegalStateException when MySQL's driver is not on the classpath
     * @since 0.2
     */
    public static synchronized MySQLContainer<?> mysql() {
        if (mysql == null) {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver");
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException("add com.mysql:mysql-connector-j to the test classpath", e);
            }
            MySQLContainer<?> container =
                    new MySQLContainer<>(mysqlImage()).withConfigurationOverride("tandem/inbox/test/mysql-conf");
            container.start();
            // The script is several statements, which MySQL's driver sends together only when asked to.
            applyBaseline(MYSQL_BASELINE, () -> container.createConnection("?allowMultiQueries=true"));
            mysql = container;
        }
        return mysql;
    }

    /** @return the Kafka container, started */
    public static synchronized KafkaContainer kafka() {
        if (kafka == null) {
            KafkaContainer container = new KafkaContainer(KAFKA_IMAGE);
            container.start();
            kafka = container;
        }
        return kafka;
    }

    /** @return the bootstrap servers of {@link #kafka()} */
    public static String bootstrapServers() {
        return kafka().getBootstrapServers();
    }

    /** Opens a connection on a started container. */
    private interface Connector {
        Connection connect() throws SQLException;
    }

    private static void applyBaseline(String baseline, Connector connector) {
        try (InputStream in = TandemInboxTestContainer.class.getClassLoader().getResourceAsStream(baseline)) {
            if (in == null) {
                throw new IllegalStateException("baseline not on the classpath: " + baseline);
            }
            String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            try (Connection connection = connector.connect(); Statement statement = connection.createStatement()) {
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
