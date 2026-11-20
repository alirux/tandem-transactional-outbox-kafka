package com.codingful.tandem.inbox.sample;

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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * <b>[DEMO-ONLY]</b> The infrastructure of the example: one PostgreSQL container with two databases,
 * {@code orders} and {@code billing}, and one Kafka container with the topic of the order events.
 *
 * <p>Neither service reads the other's database: each is given its own {@link DataSource}. Nothing here
 * ships with Tandem or Tandem Inbox; a real deployment has its own databases, its own Kafka and its own
 * way to apply the two schemas.
 */
public final class Infrastructure implements AutoCloseable {

    /** The topic of the order events. */
    public static final String TOPIC = "orders";

    private static final String TANDEM_SCHEMA = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final String INBOX_SCHEMA = "/tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";
    private static final int PARTITIONS = 3;

    private final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>(System.getProperty("tandem.inbox.test.postgres.image", "postgres:16-alpine"));
    private final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");

    private DataSource orders;
    private DataSource billing;

    /**
     * Starts the containers, creates the two databases and applies each schema in its database: Tandem's
     * in {@code orders}, Tandem Inbox's in {@code billing}. Then creates the topic.
     *
     * @return this
     * @throws Exception when a container or a statement fails
     */
    public Infrastructure start() throws Exception {
        postgres.start();
        kafka.start();
        DataSource admin = dataSource(postgres.getDatabaseName());
        try (Connection connection = admin.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE orders");
            statement.execute("CREATE DATABASE billing");
        }
        orders = dataSource("orders");
        billing = dataSource("billing");
        apply(orders, TANDEM_SCHEMA);
        apply(billing, INBOX_SCHEMA);
        try (Admin kafkaAdmin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            kafkaAdmin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("could not create the topic " + TOPIC, e);
        }
        return this;
    }

    /** @return the database of the orders service, with Tandem's schema */
    public DataSource orders() {
        return orders;
    }

    /** @return the database of the billing service, with Tandem Inbox's schema */
    public DataSource billing() {
        return billing;
    }

    /** @return the bootstrap servers of the Kafka container */
    public String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    /** @return the JDBC URL of the PostgreSQL container, for a SQL client (the databases are orders and billing) */
    public String jdbcUrl() {
        return postgres.getJdbcUrl();
    }

    /** @return the user of the PostgreSQL container */
    public String username() {
        return postgres.getUsername();
    }

    /** @return the password of the PostgreSQL container */
    public String password() {
        return postgres.getPassword();
    }

    /**
     * Waits until the topic holds {@code records} records: the relay has published them all.
     *
     * @param records how many records to wait for
     * @throws InterruptedException when interrupted
     * @throws IllegalStateException when the topic does not get there in 30 seconds
     */
    public void awaitPublished(int records) throws InterruptedException {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = consumer.partitionsFor(TOPIC).stream()
                    .map(info -> new TopicPartition(TOPIC, info.partition())).toList();
            long deadline = System.nanoTime() + 30_000_000_000L;
            while (consumer.endOffsets(partitions).values().stream().mapToLong(Long::longValue).sum() < records) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("the relay did not publish " + records + " events in time");
                }
                Thread.sleep(100);
            }
        }
    }

    @Override
    public void close() {
        kafka.stop();
        postgres.stop();
    }

    private DataSource dataSource(String database) {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl("jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database);
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        return dataSource;
    }

    /** Runs a schema script, as a migration tool would. */
    private static void apply(DataSource dataSource, String resource) throws SQLException, IOException {
        try (InputStream in = Infrastructure.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + resource);
            }
            String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
                statement.execute(sql);   // the PostgreSQL driver runs a multi statement script in one call
            }
        }
    }
}
