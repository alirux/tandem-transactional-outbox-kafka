package com.codingful.tandem.inbox.test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Containers for integration tests (LLD-test §6): a PostgreSQL with the Tandem Inbox baseline applied,
 * and a Kafka (KRaft). Each starts on first use and is shared by the JVM; the Testcontainers reaper
 * removes them at exit.
 *
 * <p>The PostgreSQL image is {@link #postgresImage()}, so one property moves every suite to another
 * major.
 */
public final class TandemInboxTestContainer {

    /** The classpath location of the baseline, in {@code tandem-inbox-jdbc} (LLD-jdbc §7). */
    public static final String BASELINE = "tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";

    private static final String KAFKA_IMAGE = "apache/kafka:3.9.1";

    private static PostgreSQLContainer<?> postgres;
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
            applyBaseline();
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

    private static void applyBaseline() {
        try (InputStream in = TandemInboxTestContainer.class.getClassLoader().getResourceAsStream(BASELINE)) {
            if (in == null) {
                throw new IllegalStateException("baseline not on the classpath: " + BASELINE);
            }
            String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            try (Connection connection = dataSource().getConnection(); Statement statement = connection.createStatement()) {
                statement.execute(sql);
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("could not apply the baseline", e);
        }
    }
}
