package com.codingful.tandem.inbox.sample.spring;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * <b>[DEMO-ONLY]</b> The infrastructure of the example: one PostgreSQL container with two databases,
 * {@code orders} and {@code billing}, and one Kafka container with the topic of the order events.
 *
 * <p>Neither service reads the other's database. Nothing here ships with Tandem or Tandem Inbox; a real
 * deployment has its own databases, its own Kafka and its own way to apply the schemas.
 */
public final class Infrastructure implements AutoCloseable {

    /** The topic of the order events: where Tandem's default router publishes the aggregate type Order. */
    public static final String TOPIC = "order-topic";

    private static final String TANDEM_SCHEMA = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final String INBOX_SCHEMA = "/tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";
    private static final int PARTITIONS = 3;

    private final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>(System.getProperty("tandem.inbox.test.postgres.image", "postgres:16-alpine"));
    private final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");

    private DataSource billing;

    /**
     * Starts the containers, creates the two databases, applies each schema in its database (Tandem's in
     * {@code orders}, Tandem Inbox's in {@code billing}), creates the services' own tables and the topic.
     *
     * @return this
     * @throws Exception when a container or a statement fails
     */
    public Infrastructure start() throws Exception {
        postgres.start();
        kafka.start();
        try (Connection connection = dataSource(postgres.getDatabaseName()).getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE orders");
            statement.execute("CREATE DATABASE billing");
        }
        DataSource orders = dataSource("orders");
        billing = dataSource("billing");
        apply(orders, resource(TANDEM_SCHEMA));
        apply(orders, "CREATE TABLE orders (id VARCHAR(64) PRIMARY KEY, customer VARCHAR(64) NOT NULL,"
                + " amount BIGINT NOT NULL, status VARCHAR(16) NOT NULL)");
        apply(billing, resource(INBOX_SCHEMA));
        apply(billing, "CREATE TABLE balance (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL);"
                // Only for step 5: the same shape, written by a listener that does not use the inbox.
                + "CREATE TABLE balance_contrast (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL)");
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("could not create the topic " + TOPIC, e);
        }
        return this;
    }

    /** @return the database of the billing service, for the narration to read the balances */
    public DataSource billing() {
        return billing;
    }

    /**
     * @param database {@code orders} or {@code billing}
     * @return the JDBC URL of that database in the PostgreSQL container
     */
    public String jdbcUrl(String database) {
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database;
    }

    /** @return the host port of the PostgreSQL container */
    public int postgresPort() {
        return postgres.getMappedPort(5432);
    }

    /** @return the user of the PostgreSQL container */
    public String username() {
        return postgres.getUsername();
    }

    /** @return the password of the PostgreSQL container */
    public String password() {
        return postgres.getPassword();
    }

    /** @return the bootstrap servers of the Kafka container */
    public String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    @Override
    public void close() {
        kafka.stop();
        postgres.stop();
    }

    private DataSource dataSource(String database) {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(jdbcUrl(database));
        dataSource.setUser(username());
        dataSource.setPassword(password());
        return dataSource;
    }

    private static String resource(String name) throws IOException {
        try (InputStream in = Infrastructure.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Runs a script, as a migration tool would. */
    private static void apply(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);   // the PostgreSQL driver runs a multi statement script in one call
        }
    }
}
