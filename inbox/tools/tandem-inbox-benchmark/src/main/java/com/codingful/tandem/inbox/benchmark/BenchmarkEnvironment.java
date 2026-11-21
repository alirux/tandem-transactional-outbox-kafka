package com.codingful.tandem.inbox.benchmark;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The containers and the pools of a run (docs/LLD-benchmark.md §2): one PostgreSQL with two databases,
 * {@code orders} (Tandem's outbox, end to end only) and {@code billing} (the marks, the effect, the
 * classic inbox table), one single broker Kafka. PostgreSQL is not tuned: default configuration,
 * {@code synchronous_commit} on.
 */
public final class BenchmarkEnvironment implements AutoCloseable {

    private static final String TANDEM_SCHEMA = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final String INBOX_SCHEMA = "/tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";

    private static final String BENCH_SCHEMA = """
            CREATE TABLE bench_balance (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL);
            CREATE TABLE bench_effect (
                source VARCHAR(255) NOT NULL, stream VARCHAR(255) NOT NULL,
                subject VARCHAR(255) NOT NULL, event_id BIGINT NOT NULL,
                PRIMARY KEY (source, stream, subject, event_id));
            CREATE TABLE bench_processed (
                source VARCHAR(255) NOT NULL, stream VARCHAR(255) NOT NULL,
                subject VARCHAR(255) NOT NULL, event_id BIGINT NOT NULL,
                received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (source, stream, subject, event_id));
            """;

    private final int connections;
    private final PostgreSQLContainer<?> postgres;
    private final KafkaContainer kafka;
    private HikariDataSource billing;
    private HikariDataSource orders;

    private BenchmarkEnvironment(int connections) {
        this.connections = connections;
        this.postgres = new PostgreSQLContainer<>(System.getProperty("tandem.inbox.test.postgres.image", "postgres:16-alpine"));
        this.kafka = new KafkaContainer("apache/kafka:3.9.1");
    }

    /**
     * Starts the containers, creates the databases and applies the schemas.
     *
     * @param connections the size of each pool
     * @return the running environment
     * @throws Exception when a container or a statement fails
     */
    public static BenchmarkEnvironment start(int connections) throws Exception {
        BenchmarkEnvironment environment = new BenchmarkEnvironment(connections);
        try {
            environment.postgres.start();
            environment.kafka.start();
            try (HikariDataSource admin = pool(environment.postgres, environment.postgres.getDatabaseName(), 2)) {
                execute(admin, "CREATE DATABASE orders");
                execute(admin, "CREATE DATABASE billing");
            }
            environment.billing = pool(environment.postgres, "billing", connections);
            environment.orders = pool(environment.postgres, "orders", connections);
            executeResource(environment.billing, INBOX_SCHEMA);
            execute(environment.billing, BENCH_SCHEMA);
            executeResource(environment.orders, TANDEM_SCHEMA);
            environment.resetBilling();
            return environment;
        } catch (Exception | Error e) {
            environment.close();
            throw e;
        }
    }

    private static HikariDataSource pool(PostgreSQLContainer<?> postgres, String database, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database);
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(size);
        config.setMinimumIdle(Math.min(size, 4));
        config.setPoolName("bench-" + database);
        return new HikariDataSource(config);
    }

    private static void execute(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void executeResource(DataSource dataSource, String resource) throws SQLException, IOException {
        try (InputStream in = BenchmarkEnvironment.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + resource);
            }
            execute(dataSource, new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    /** @return the consumer's database: the marks, the effect, the classic inbox table */
    public DataSource billing() {
        return billing;
    }

    /** @return the producer's database: Tandem's outbox */
    public DataSource orders() {
        return orders;
    }

    /** @return the size of the pools */
    public int connections() {
        return connections;
    }

    /** @return the bootstrap servers of the Kafka container */
    public String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    /** @return the id of the Kafka container, for {@code docker pause} */
    public String kafkaContainerId() {
        return kafka.getContainerId();
    }

    /** @return the host of the PostgreSQL container */
    public String postgresHost() {
        return postgres.getHost();
    }

    /** @return the mapped port of the PostgreSQL container */
    public int postgresPort() {
        return postgres.getMappedPort(5432);
    }

    /** @return the user of the PostgreSQL container */
    public String postgresUser() {
        return postgres.getUsername();
    }

    /** @return the password of the PostgreSQL container */
    public String postgresPassword() {
        return postgres.getPassword();
    }

    /**
     * Creates a topic.
     *
     * @param name       the name
     * @param partitions the partitions
     */
    public void createTopic(String name, int partitions) {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1))).all().get();
            // The topic exists before its leaders do: wait for them, so the first send does not meet an election.
            long deadline = System.nanoTime() + 30_000_000_000L;
            while (System.nanoTime() < deadline) {
                var description = admin.describeTopics(List.of(name)).allTopicNames().get().get(name);
                if (description.partitions().stream().allMatch(partition -> partition.leader() != null)) {
                    return;
                }
                Thread.sleep(50);
            }
            throw new IllegalStateException("the topic " + name + " has no leaders after 30 s");
        } catch (ExecutionException e) {
            throw new IllegalStateException("could not create the topic " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while creating the topic " + name, e);
        }
    }

    /**
     * Empties the tables of {@code billing} and seeds the customers (docs/LLD-benchmark.md §2: state is
     * reset between scenarios).
     */
    public void resetBilling() {
        try {
            execute(billing, "TRUNCATE tandem_inbox_mark, tandem_inbox_operation, bench_effect, bench_balance, bench_processed");
            execute(billing, "INSERT INTO bench_balance SELECT 'c' || g, 0 FROM generate_series(0, "
                    + (Payloads.CUSTOMERS - 1) + ") g");
        } catch (SQLException e) {
            throw new IllegalStateException("could not reset the billing database", e);
        }
    }

    /** Empties the ledger and puts the balances back to zero, and leaves the marks as they are. */
    public void resetEffects() {
        try {
            execute(billing, "TRUNCATE bench_effect, bench_balance");
            execute(billing, "INSERT INTO bench_balance SELECT 'c' || g, 0 FROM generate_series(0, "
                    + (Payloads.CUSTOMERS - 1) + ") g");
        } catch (SQLException e) {
            throw new IllegalStateException("could not reset the effects", e);
        }
    }

    /** Empties Tandem's outbox. The relay must be stopped. */
    public void resetOrders() {
        try {
            execute(orders, "TRUNCATE tandem_outbox");
        } catch (SQLException e) {
            throw new IllegalStateException("could not reset the orders database", e);
        }
    }

    /**
     * Runs a statement that returns a number, outside a transaction.
     *
     * @param sql the query
     * @return the first column of its first row
     * @throws SQLException when it fails
     */
    public long scalar(String sql) throws SQLException {
        try (Connection connection = billing.getConnection(); Statement statement = connection.createStatement();
             java.sql.ResultSet rows = statement.executeQuery(sql)) {
            rows.next();
            return rows.getLong(1);
        }
    }

    /**
     * Runs a statement outside a transaction, as {@code VACUUM} needs.
     *
     * @param sql the statement
     * @throws SQLException when it fails
     */
    public void autocommit(String sql) throws SQLException {
        execute(billing, sql);
    }

    @Override
    public void close() {
        if (billing != null) {
            billing.close();
        }
        if (orders != null) {
            orders.close();
        }
        kafka.stop();
        postgres.stop();
    }
}
