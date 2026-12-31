package com.codingful.tandem.inbox.benchmark;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The containers and the pools of a run (docs/LLD-benchmark.md §2): one PostgreSQL with two databases,
 * {@code orders} (Tandem's outbox, end to end only) and {@code billing} (the marks, the effect, the
 * classic inbox table), one single broker Kafka. PostgreSQL is not tuned, but durable: {@code fsync},
 * {@code synchronous_commit} and {@code full_page_writes} are set on its command line, because Testcontainers
 * starts it with {@code fsync=off}, and read back from {@code pg_settings} before anything runs; a run on a
 * database that does not wait for its disk fails (docs/LLD-benchmark.md §7). On MySQL there is no {@code orders},
 * and the same holds of {@code innodb_flush_log_at_trx_commit}, {@code sync_binlog} and the doublewrite buffer.
 */
public final class BenchmarkEnvironment implements AutoCloseable {

    private static final String TANDEM_SCHEMA = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final String INBOX_SCHEMA = "/tandem/inbox/schema/postgres/tandem-inbox-baseline.sql";

    /** More options of the server, for a diagnosis: such as {@code --skip-log-bin}. */
    private static final String MYSQL_ARGS = "tandem.inbox.benchmark.mysql.args";
    /** Text compares by byte, as in the tables of the inbox and as on PostgreSQL. */
    private static final String MYSQL_TEXT = " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin";
    private static final String MYSQL_INBOX_SCHEMA = "/tandem/inbox/schema/mysql/tandem-inbox-baseline.sql";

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
            CREATE TABLE bench_chain (
                subject VARCHAR(255) PRIMARY KEY, last_id BIGINT NOT NULL, gaps BIGINT NOT NULL);
            """;

    /** The same tables; {@code bench_number} stands for {@code generate_series}, which MySQL does not have. */
    private static final List<String> MYSQL_BENCH_SCHEMA = List.of(
            "CREATE TABLE bench_balance (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL)" + MYSQL_TEXT,
            "CREATE TABLE bench_effect (source VARCHAR(255) NOT NULL, stream VARCHAR(255) NOT NULL, "
                    + "subject VARCHAR(255) NOT NULL, event_id BIGINT NOT NULL, "
                    + "PRIMARY KEY (source, stream, subject, event_id))" + MYSQL_TEXT,
            "CREATE TABLE bench_processed (source VARCHAR(255) NOT NULL, stream VARCHAR(255) NOT NULL, "
                    + "subject VARCHAR(255) NOT NULL, event_id BIGINT NOT NULL, "
                    + "received_at DATETIME(6) NOT NULL DEFAULT (UTC_TIMESTAMP(6)), "
                    + "PRIMARY KEY (source, stream, subject, event_id))" + MYSQL_TEXT,
            "CREATE TABLE bench_chain (subject VARCHAR(255) PRIMARY KEY, last_id BIGINT NOT NULL, gaps BIGINT NOT NULL)"
                    + MYSQL_TEXT,
            "CREATE TABLE bench_number (n INT PRIMARY KEY)",
            "INSERT INTO bench_number WITH d AS (SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 "
                    + "UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 "
                    + "UNION ALL SELECT 9) SELECT a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 10000 * f.d + 100000 * g.d "
                    + "FROM d a, d b, d c, d e, d f, d g",
            "ANALYZE TABLE bench_number");

    /** The durability every run asserts: the settings, and the value each must have. */
    static final Map<String, String> DURABLE = Map.of("fsync", "on", "synchronous_commit", "on",
            "full_page_writes", "on");

    /** The same of MySQL; its binary log is on by default, so a commit waits for it too. */
    static final Map<String, String> MYSQL_DURABLE = Map.of("innodb_flush_log_at_trx_commit", "1", "sync_binlog", "1",
            "innodb_doublewrite", "ON");

    private static final List<String> MYSQL_RECORDED = List.of("version", "innodb_flush_log_at_trx_commit",
            "sync_binlog", "innodb_doublewrite", "log_bin", "binlog_format", "innodb_flush_method",
            "innodb_buffer_pool_size", "innodb_redo_log_capacity", "innodb_log_writer_threads",
            "innodb_io_capacity", "transaction_isolation",
            "max_connections");

    private static final List<String> RECORDED = List.of("server_version", "fsync", "synchronous_commit",
            "full_page_writes", "wal_level", "wal_sync_method", "shared_buffers", "max_wal_size", "checkpoint_timeout",
            "autovacuum_naptime", "max_connections");

    private final Database database;
    private final int connections;
    private final JdbcDatabaseContainer<?> server;
    private final int serverPort;
    private String settings = "";
    private final KafkaContainer kafka;
    private HikariDataSource billing;
    private HikariDataSource orders;
    private final Timeline timeline = new Timeline();
    private volatile ContainerCpu serverCpu;
    private ContainerCpu kafkaCpu;

    private BenchmarkEnvironment(Database database, int connections) {
        this.database = database;
        this.connections = connections;
        if (database == Database.MYSQL) {
            // The empty configuration of the test container: Testcontainers' own cuts the buffer pool to 16 MiB.
            this.server = new MySQLContainer<>(TandemInboxTestContainer.mysqlImage())
                    .withConfigurationOverride("tandem/inbox/test/mysql-conf")
                    .withCommand(("--innodb-flush-log-at-trx-commit=1 --sync-binlog=1 --innodb-doublewrite=ON "
                            + System.getProperty(MYSQL_ARGS, "")).trim().split(" +"));
        } else {
            this.server = new PostgreSQLContainer<>(TandemInboxTestContainer.postgresImage())
                    .withCommand("postgres", "-c", "fsync=on", "-c", "synchronous_commit=on", "-c", "full_page_writes=on");
        }
        // A fixed port of the host, so that the pools find the server again after killServer().
        this.serverPort = freePort();
        this.server.withCreateContainerCmdModifier(command -> command.getHostConfig().withPortBindings(
                new PortBinding(Ports.Binding.bindPort(serverPort), new ExposedPort(internalPort()))));
        this.kafka = new KafkaContainer("apache/kafka:3.9.1");
    }

    /**
     * Starts the containers, creates the databases and applies the schemas.
     *
     * @param database    the consumer's database
     * @param connections the size of each pool
     * @return the running environment
     * @throws Exception when a container or a statement fails
     */
    public static BenchmarkEnvironment start(Database database, int connections) throws Exception {
        BenchmarkEnvironment environment = new BenchmarkEnvironment(database, connections);
        try {
            environment.server.start();
            environment.kafka.start();
            environment.serverCpu = new ContainerCpu(environment.server.getContainerId());
            environment.kafkaCpu = new ContainerCpu(environment.kafka.getContainerId());
            if (database == Database.MYSQL) {
                environment.billing = environment.pool(environment.server.getDatabaseName(), connections);
                environment.settings = checkMySqlDurable(environment.billing);
                environment.applyMySqlSchemas();
                environment.resetBilling();
                return environment;
            }
            try (HikariDataSource admin = environment.pool(environment.server.getDatabaseName(), 2)) {
                environment.settings = checkDurable(admin);
                execute(admin, "CREATE DATABASE orders");
                execute(admin, "CREATE DATABASE billing");
            }
            environment.billing = environment.pool("billing", connections);
            environment.orders = environment.pool("orders", connections);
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

    /**
     * Reads the settings that shape a figure from {@code pg_settings} and fails unless the database is durable.
     *
     * @return the settings, as one line of {@code name=value}
     */
    private static String checkDurable(DataSource admin) throws SQLException {
        Map<String, String> read = new java.util.LinkedHashMap<>();
        try (Connection connection = admin.getConnection();
             java.sql.PreparedStatement statement = connection.prepareStatement(
                     "SELECT name, current_setting(name) FROM pg_settings WHERE name = ANY (?)")) {
            statement.setArray(1, connection.createArrayOf("text", RECORDED.toArray()));
            try (java.sql.ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    read.put(rows.getString(1), rows.getString(2));
                }
            }
        }
        return requireDurable("postgres", read, DURABLE, RECORDED);
    }

    /** The same on MySQL, from its global variables. */
    private static String checkMySqlDurable(DataSource billing) throws SQLException {
        Map<String, String> read = new java.util.LinkedHashMap<>();
        try (Connection connection = billing.getConnection(); Statement statement = connection.createStatement();
             java.sql.ResultSet rows = statement.executeQuery("SHOW GLOBAL VARIABLES")) {
            while (rows.next()) {
                read.put(rows.getString(1), rows.getString(2));
            }
        }
        return requireDurable("mysql", read, MYSQL_DURABLE, MYSQL_RECORDED);
    }

    private static String requireDurable(String label, Map<String, String> read, Map<String, String> durable,
                                         List<String> recorded) {
        durable.forEach((name, value) -> {
            if (!value.equals(read.get(name))) {
                throw new IllegalStateException(label + " is not durable: " + name + "=" + read.get(name)
                        + ", the benchmark needs " + name + "=" + value);
            }
        });
        StringBuilder line = new StringBuilder(label);
        for (String name : recorded) {
            line.append(' ').append(name).append('=').append(read.getOrDefault(name, "?"));
        }
        return line.toString();
    }

    /**
     * @return the settings of the database read at the start, one line of {@code name=value} (durability,
     *         WAL, checkpoints, memory), for the log of the run
     */
    public String settings() {
        return settings;
    }

    private int internalPort() {
        return database == Database.MYSQL ? MySQLContainer.MYSQL_PORT : PostgreSQLContainer.POSTGRESQL_PORT;
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void applyMySqlSchemas() throws SQLException, IOException {
        // The scripts are several statements, which MySQL's driver sends together only when asked to.
        try (Connection connection = java.sql.DriverManager.getConnection(
                url(server.getDatabaseName()) + "&allowMultiQueries=true", server.getUsername(), server.getPassword());
             Statement statement = connection.createStatement()) {
            boolean rows = statement.execute(read(MYSQL_INBOX_SCHEMA));
            while (rows || statement.getUpdateCount() != -1) {
                rows = statement.getMoreResults();
            }
            for (String sql : MYSQL_BENCH_SCHEMA) {
                statement.execute(sql);
            }
        }
    }

    /** Neither database encrypts: PostgreSQL's image has no certificate, and MySQL's driver would by default. */
    private String url(String name) {
        return database == Database.MYSQL
                ? "jdbc:mysql://" + server.getHost() + ":" + serverPort + "/" + name
                        + "?sslMode=DISABLED&allowPublicKeyRetrieval=true"
                : "jdbc:postgresql://" + server.getHost() + ":" + serverPort + "/" + name;
    }

    private HikariDataSource pool(String name, int size) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url(name));
        config.setUsername(server.getUsername());
        config.setPassword(server.getPassword());
        config.setMaximumPoolSize(size);
        config.setMinimumIdle(Math.min(size, 4));
        config.setPoolName("bench-" + name);
        return new HikariDataSource(config);
    }

    private static void execute(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void executeResource(DataSource dataSource, String resource) throws SQLException, IOException {
        execute(dataSource, read(resource));
    }

    private static String read(String resource) throws IOException {
        try (InputStream in = BenchmarkEnvironment.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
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

    /** @return the consumer's database of this run */
    public Database database() {
        return database;
    }

    /** @return the JDBC URL of {@link #billing()} */
    public String billingUrl() {
        return url(database == Database.MYSQL ? server.getDatabaseName() : "billing");
    }

    /** @return the size of the pools */
    public int connections() {
        return connections;
    }

    /** @return the bootstrap servers of the Kafka container */
    public String bootstrapServers() {
        return kafka.getBootstrapServers();
    }

    /** @return the labels and the counter of the time series ({@link Timeline}) */
    public Timeline timeline() {
        return timeline;
    }

    /**
     * Marks an instant of the run: the harness's CPU and the records handled, to be resolved against the
     * containers' counters by {@link #window}.
     *
     * @param events the records handled so far by what is measured
     * @return the mark
     */
    public CpuUsage.Mark mark(long events) {
        return new CpuUsage.Mark(System.nanoTime(), CpuUsage.processCpuNanos(), events);
    }

    /**
     * The CPU between two marks. Waits up to a few seconds for the container statistics that follow the
     * second one (they arrive every second).
     *
     * @param from the first mark
     * @param to   the second mark
     * @return what the harness, the database and Kafka used between them
     * @throws InterruptedException when interrupted
     */
    public CpuUsage.Window window(CpuUsage.Mark from, CpuUsage.Mark to) throws InterruptedException {
        Duration wait = Duration.ofSeconds(5);
        return CpuUsage.between(
                new CpuUsage.Snapshot(from.wallNanos(), from.harnessNanos(), serverCpu.usageAt(from.wallNanos(), wait),
                        kafkaCpu.usageAt(from.wallNanos(), wait), from.events()),
                new CpuUsage.Snapshot(to.wallNanos(), to.harnessNanos(), serverCpu.usageAt(to.wallNanos(), wait),
                        kafkaCpu.usageAt(to.wallNanos(), wait), to.events()));
    }

    /** @return the memory of the container of the database, in bytes */
    public long databaseMemory() {
        return serverCpu.latestMemory();
    }

    /** @return the memory of the Kafka container, in bytes */
    public long kafkaMemory() {
        return kafkaCpu.latestMemory();
    }

    /**
     * @param from the first mark of a window
     * @param to   the second
     * @return the most memory the container of the database used between them, in bytes
     */
    public long databasePeakMemory(CpuUsage.Mark from, CpuUsage.Mark to) {
        return serverCpu.peakMemory(from.wallNanos(), to.wallNanos());
    }

    /**
     * Ends every connection of the consumer from the server's side, whatever its transaction was doing.
     *
     * @return how many
     * @throws SQLException when the server does not answer
     */
    public int killConnections() throws SQLException {
        boolean mysql = database == Database.MYSQL;
        int killed = 0;
        try (Connection connection = java.sql.DriverManager.getConnection(billingUrl(), databaseUser(), databasePassword());
             Statement statement = connection.createStatement()) {
            List<Long> ids = new java.util.ArrayList<>();
            try (java.sql.ResultSet rows = statement.executeQuery(mysql
                    ? "SELECT id FROM performance_schema.processlist WHERE id <> CONNECTION_ID() AND user = 'test'"
                    : "SELECT pid FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND datname = 'billing' "
                            + "AND backend_type = 'client backend'")) {
                while (rows.next()) {
                    ids.add(rows.getLong(1));
                }
            }
            for (long id : ids) {
                try {
                    statement.execute(mysql ? "KILL " + id : "SELECT pg_terminate_backend(" + id + ")");
                    killed++;
                } catch (SQLException e) {
                    // It ended by itself in the meantime.
                }
            }
        }
        return killed;
    }

    /**
     * Kills the server with {@code SIGKILL} and starts it again on its data, as after a crash of its process.
     *
     * @throws Exception when it does not come back within two minutes
     */
    public void killServer() throws Exception {
        String id = server.getContainerId();
        var docker = org.testcontainers.DockerClientFactory.lazyClient();
        serverCpu.close();
        docker.killContainerCmd(id).exec();
        while (Boolean.TRUE.equals(docker.inspectContainerCmd(id).exec().getState().getRunning())) {
            Thread.sleep(100);
        }
        docker.startContainerCmd(id).exec();
        long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (true) {
            try (Connection connection = java.sql.DriverManager.getConnection(billingUrl(), databaseUser(),
                    databasePassword()); Statement statement = connection.createStatement()) {
                statement.execute("SELECT 1");
                break;
            } catch (SQLException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
        serverCpu = new ContainerCpu(id);
    }

    /** @return the cores the database used in the last second */
    public double databaseCores() {
        return serverCpu.latestCores();
    }

    /** @return the cores Kafka used in the last second */
    public double kafkaCores() {
        return kafkaCpu.latestCores();
    }

    /** @return the id of the Kafka container, for {@code docker pause} */
    public String kafkaContainerId() {
        return kafka.getContainerId();
    }

    /** @return the host of the container of the database */
    public String databaseHost() {
        return server.getHost();
    }

    /** @return what the container of the database has logged so far */
    public String databaseLogs() {
        return server.getLogs();
    }

    /** @return the port of the database on the host */
    public int databasePort() {
        return serverPort;
    }

    /** @return the user of the database */
    public String databaseUser() {
        return server.getUsername();
    }

    /** @return the password of the database */
    public String databasePassword() {
        return server.getPassword();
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
                try {
                    var description = admin.describeTopics(List.of(name)).allTopicNames().get().get(name);
                    if (description.partitions().stream().allMatch(partition -> partition.leader() != null)) {
                        return;
                    }
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                        throw e;
                    }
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
            truncate("tandem_inbox_mark", "tandem_inbox_operation", "bench_effect", "bench_balance", "bench_processed",
                    "bench_chain");
            seedBalances();
            execute(billing, (database == Database.MYSQL ? "ANALYZE TABLE " : "ANALYZE ") + "bench_balance");
        } catch (SQLException e) {
            throw new IllegalStateException("could not reset the billing database", e);
        }
    }

    /** Empties the ledger and puts the balances back to zero, and leaves the marks as they are. */
    public void resetEffects() {
        try {
            truncate("bench_effect", "bench_balance");
            seedBalances();
        } catch (SQLException e) {
            throw new IllegalStateException("could not reset the effects", e);
        }
    }

    private void truncate(String... tables) throws SQLException {
        if (database == Database.POSTGRES) {
            execute(billing, "TRUNCATE " + String.join(", ", tables));
            return;
        }
        for (String table : tables) {
            execute(billing, "TRUNCATE TABLE " + table);
        }
    }

    private void seedBalances() throws SQLException {
        execute(billing, database == Database.MYSQL
                ? "INSERT INTO bench_balance SELECT CONCAT('c', n), 0 FROM bench_number WHERE n < " + Payloads.CUSTOMERS
                : "INSERT INTO bench_balance SELECT 'c' || g, 0 FROM generate_series(0, " + (Payloads.CUSTOMERS - 1)
                        + ") g");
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
     * Gathers the statistics of the outbox, which {@link #resetOrders()} leaves empty. Until the first
     * {@code ANALYZE}, PostgreSQL claims with a bitmap scan of the index of pending rows, which never marks
     * the entries of delivered rows as dead, so every claim walks all of them; autovacuum analyzes the table
     * at a moment that depends on its one minute cycle. An outbox in production has its statistics; this
     * gives the run the same plan (docs/LLD-benchmark.md §8, decision 11).
     */
    public void analyzeOrders() {
        try {
            execute(orders, "ANALYZE tandem_outbox");
        } catch (SQLException e) {
            throw new IllegalStateException("could not analyze the outbox", e);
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
        timeline.close();
        if (serverCpu != null) {
            serverCpu.close();
        }
        if (kafkaCpu != null) {
            kafkaCpu.close();
        }
        if (billing != null) {
            billing.close();
        }
        if (orders != null) {
            orders.close();
        }
        kafka.stop();
        server.stop();
    }
}
