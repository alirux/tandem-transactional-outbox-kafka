package com.codingful.tandem.inbox.sample.billing;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * <b>[CONSUMER]</b> The billing service: it reads the order events from Kafka and adds each paid order's
 * amount to its customer's balance, in its own database.
 *
 * <p>Nothing here imports a Tandem class. Billing knows Kafka, JDBC and Tandem Inbox, as a service of
 * another team would: it never sees how the events were written. A test of the module checks the imports.
 *
 * <p>The effect is not idempotent on purpose: it adds to the balance, so an event applied twice would show
 * as a wrong balance. What keeps it right is the inbox, one call in {@link #applyWithInbox}:
 *
 * <pre>{@code
 * transactions.call(connection -> inbox.apply(event, () -> credit(connection, "balance", record)));
 * }</pre>
 *
 * <p>The poll loop is the application's, as in the user guide's Getting Started: one transaction per
 * record, the offsets committed after the transactions, a failed record retried in place.
 */
public final class BillingService {

    /** What one pass over the topic did, counted from the outcomes of the inbox. */
    public record Counts(int applied, int duplicates, int orderViolations) {
    }

    /** One event as the pass handled it, for the narration. */
    public record Observed(boolean viaInbox, String aggregate, long id, String type, String outcome) {
    }

    private static final String GROUP = "billing";
    private static final Duration DEADLINE = Duration.ofSeconds(60);
    private static final Pattern CUSTOMER = Pattern.compile("\"customer\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern AMOUNT = Pattern.compile("\"amount\"\\s*:\\s*(\\d+)");

    private final String bootstrapServers;
    private final String topic;
    private final Consumer<Observed> observer;
    private final JdbcTransactions transactions;
    private final Inbox inbox;
    private final EnvelopeReader reader = new CloudEventsReader();

    /**
     * @param dataSource       the billing database, where the balances and the marks are
     * @param bootstrapServers the Kafka cluster
     * @param topic            the topic of the order events
     * @param observer         told of every event handled, for the narration
     */
    public BillingService(DataSource dataSource, String bootstrapServers, String topic, Consumer<Observed> observer) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.observer = observer;
        this.transactions = new JdbcTransactions(dataSource);
        // The consumer name "billing" owns the marks: choose it once, renaming it starts over.
        this.inbox = MarkInbox.builder("billing", new JdbcMarkStore(transactions), transactions).build();
    }

    /**
     * Creates the service's own tables. A real service applies its migrations with its own tool; the
     * inbox's two tables come from the schema that Tandem Inbox ships.
     *
     * @param dataSource the billing database
     * @throws SQLException when a statement fails
     */
    public static void createTables(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS balance (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL)");
            // Only for step 5: the same shape, written by a handler that does not use the inbox.
            statement.execute("CREATE TABLE IF NOT EXISTS balance_contrast (customer VARCHAR(64) PRIMARY KEY, amount BIGINT NOT NULL)");
        }
    }

    // ------------------------------------------------------------------ the passes

    /**
     * Starts a billing process: joins the consumer group and applies every record until it has caught up
     * with the end of the topic, then stops. This is an ordinary start or restart of the service: with
     * {@code subscribe}, Kafka hands it the partitions and each one resumes from the offset the group
     * committed on the broker, so only the records not yet committed come back after a stop.
     *
     * @param killBeforeLastOffsetCommit when {@code true} the process dies right after the transaction of
     *                                   the last record commits, before its offset is committed
     * @return what the pass did
     * @throws Exception when the pass fails or does not finish in time
     */
    public Counts consume(boolean killBeforeLastOffsetCommit) throws Exception {
        try (KafkaConsumer<String, byte[]> consumer = consumer()) {
            consumer.subscribe(List.of(topic));
            return run(consumer, true, true, killBeforeLastOffsetCommit);
        }
    }

    /**
     * Reads the whole topic again from its first record, applying each record through the inbox. The
     * group's offsets are neither read nor touched. In production the same happens after a reset of the
     * offsets to the earliest, or with a new consumer group that starts from the earliest record.
     *
     * @return what the pass did
     * @throws Exception when the pass fails or does not finish in time
     */
    public Counts replayWithInbox() throws Exception {
        return replay(true);
    }

    /**
     * Reads the whole topic again from its first record with a handler that does not use the inbox, and
     * writes to {@code balance_contrast}. This is what an application without Tandem Inbox does.
     *
     * @return what the pass did, every record counted as applied
     * @throws Exception when the pass fails or does not finish in time
     */
    public Counts replayWithoutInbox() throws Exception {
        return replay(false);
    }

    /**
     * Starts the contrast table from the balances as they stand.
     *
     * @throws SQLException when a statement fails
     */
    public void copyBalancesToContrast() throws SQLException {
        transactions.run(connection -> {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate("DELETE FROM balance_contrast");
                statement.executeUpdate("INSERT INTO balance_contrast SELECT customer, amount FROM balance");
            }
        });
    }

    /**
     * @return the balance of each customer, by customer name
     * @throws SQLException when the query fails
     */
    public Map<String, Long> balances() throws SQLException {
        return read("balance");
    }

    /**
     * @return the balances written by the handler that does not use the inbox
     * @throws SQLException when the query fails
     */
    public Map<String, Long> contrastBalances() throws SQLException {
        return read("balance_contrast");
    }

    // ------------------------------------------------------------------ the poll loop

    private Counts replay(boolean viaInbox) throws Exception {
        try (KafkaConsumer<String, byte[]> consumer = consumer()) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            // assign, not subscribe: the consumer takes the partitions without joining the group, so the
            // group's committed offsets do not decide where it starts; the seek does.
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            // Nothing is committed on this pass: the group's offsets stay as step 3 left them.
            return run(consumer, viaInbox, false, false);
        }
    }

    private KafkaConsumer<String, byte[]> consumer() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // the loop commits, after the transaction
        // [DEMO-ONLY] One record per poll, so that the stop of step 3 leaves exactly one record uncommitted.
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");
        return new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private Counts run(KafkaConsumer<String, byte[]> consumer, boolean viaInbox, boolean commitOffsets,
                       boolean killBeforeLastOffsetCommit) throws Exception {
        int applied = 0;
        int duplicates = 0;
        int violations = 0;
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        while (true) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("billing did not catch up with the topic in " + DEADLINE);
            }
            ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(200));
            Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();
            for (TopicPartition partition : batch.partitions()) {
                for (ConsumerRecord<String, byte[]> record : batch.records(partition)) {
                    try {
                        Outcome outcome = viaInbox ? applyWithInbox(record) : applyWithoutInbox(record);
                        // Every outcome is final: the transaction committed, the offset may move on.
                        if (!viaInbox || outcome == Outcome.APPLIED) {
                            applied++;
                        } else if (outcome == Outcome.DUPLICATE) {
                            duplicates++;
                        } else {
                            violations++;
                        }
                        done.put(partition, new OffsetAndMetadata(record.offset() + 1));
                    } catch (Exception failure) {
                        // Retry in place: the next poll starts again at this record, nothing after it is read.
                        consumer.seek(partition, record.offset());
                        break;
                    }
                }
            }
            boolean caughtUp = caughtUp(consumer);
            if (killBeforeLastOffsetCommit && caughtUp && !batch.isEmpty()) {
                // [DEMO-ONLY] The process dies here: its last transaction is committed, its offset is not.
                return new Counts(applied, duplicates, violations);
            }
            if (commitOffsets && !done.isEmpty()) {
                consumer.commitSync(done);   // after the transactions, never before
            }
            if (caughtUp) {
                return new Counts(applied, duplicates, violations);
            }
        }
    }

    private boolean caughtUp(KafkaConsumer<String, byte[]> consumer) {
        List<TopicPartition> assigned = List.copyOf(consumer.assignment());
        if (assigned.isEmpty()) {
            return false;   // the group has not handed out the partitions yet
        }
        Map<TopicPartition, Long> ends = consumer.endOffsets(assigned);
        return assigned.stream().allMatch(partition -> consumer.position(partition) >= ends.get(partition));
    }

    // ------------------------------------------------------------------ the effect

    /** The handler of the example, with the inbox: the effect is applied once per event. */
    private Outcome applyWithInbox(ConsumerRecord<String, byte[]> record) throws Exception {
        InboxEvent event = reader.read(KafkaDelivery.of(record));
        Outcome outcome = transactions.call(connection ->
                inbox.apply(event, () -> credit(connection, "balance", record)));
        observer.accept(new Observed(true, event.aggregateId(), event.id(), type(record), outcome.name()));
        return outcome;
    }

    /** The same effect without the inbox, for the contrast of step 5. */
    private Outcome applyWithoutInbox(ConsumerRecord<String, byte[]> record) throws Exception {
        transactions.run(connection -> credit(connection, "balance_contrast", record));
        // Only an OrderPaid moves money; an OrderPlaced is handled again but adds nothing.
        String what = type(record).endsWith("OrderPaid") ? "ADDED AGAIN" : "HANDLED AGAIN";
        observer.accept(new Observed(false, record.key(), ceId(record), type(record), what));
        return Outcome.APPLIED;
    }

    /** Adds the amount of a paid order to its customer's balance. Not idempotent. */
    private static void credit(Connection connection, String table, ConsumerRecord<String, byte[]> record)
            throws SQLException {
        if (!type(record).endsWith("OrderPaid")) {
            return;   // an OrderPlaced event moves no money
        }
        String payload = new String(record.value(), StandardCharsets.UTF_8);
        Matcher customer = CUSTOMER.matcher(payload);
        Matcher amount = AMOUNT.matcher(payload);
        if (!customer.find() || !amount.find()) {
            throw new IllegalStateException("not an OrderPaid payload: " + payload);
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + table + " (customer, amount) VALUES (?, ?)"
                        + " ON CONFLICT (customer) DO UPDATE SET amount = " + table + ".amount + EXCLUDED.amount")) {
            statement.setString(1, customer.group(1));
            statement.setLong(2, Long.parseLong(amount.group(1)));
            statement.executeUpdate();
        }
    }

    private Map<String, Long> read(String table) throws SQLException {
        Map<String, Long> balances = new TreeMap<>();
        transactions.run(connection -> {
            try (Statement statement = connection.createStatement();
                 ResultSet rows = statement.executeQuery("SELECT customer, amount FROM " + table)) {
                while (rows.next()) {
                    balances.put(rows.getString(1), rows.getLong(2));
                }
            }
        });
        return balances;
    }

    private static String type(ConsumerRecord<String, byte[]> record) {
        return header(record, "ce_type");
    }

    private static long ceId(ConsumerRecord<String, byte[]> record) {
        return Long.parseLong(header(record, "ce_id"));
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? "" : new String(header.value(), StandardCharsets.UTF_8);
    }
}
