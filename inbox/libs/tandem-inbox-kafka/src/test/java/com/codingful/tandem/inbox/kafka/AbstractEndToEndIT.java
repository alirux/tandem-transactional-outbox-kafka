package com.codingful.tandem.inbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.TopicRouter;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.BucketSource;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import com.codingful.tandem.jdbc.JdbcOutboxStore;
import com.codingful.tandem.jdbc.RelayConfig;
import com.codingful.tandem.jdbc.WorkerPool;
import com.codingful.tandem.kafka.KafkaRelay;
import com.codingful.tandem.kafka.KafkaRelayConfig;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

/**
 * Tandem (a released rc.3) writes events with its outbox and publishes them with its relay; a plain
 * poll loop applies them through {@code MarkInbox} to an effect table (LLD-kafka §2.1).
 */
@SuppressWarnings("try")   // the relay is a resource kept running, never referenced
abstract class AbstractEndToEndIT {

    private static final int BUCKETS = 16;
    private static final int AGGREGATES = 3;
    private static final int PER_AGGREGATE = 6;
    private static final int TOTAL = AGGREGATES * PER_AGGREGATE;
    private static final String TANDEM_BASELINE = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final Duration DEADLINE = Duration.ofSeconds(90);
    private static final Pattern PAYLOAD_N = Pattern.compile("\"n\"\\s*:\\s*(\\d+)");

    /** Tandem's outbox, always on PostgreSQL: the producer's database, whatever the consumer's is. */
    private static DataSource outbox;
    /** The consumer's database: the marks and the effects. */
    private static DataSource dataSource;
    private static String bootstrapServers;

    /**
     * Prepares the two databases.
     *
     * @param consumer    the consumer's database, with the inbox's schema
     * @param effectTable the statement that creates the table of the effects
     */
    static void infrastructure(DataSource consumer, String effectTable) throws Exception {
        dataSource = consumer;
        bootstrapServers = TandemInboxTestContainer.bootstrapServers();
        prepareOutbox();
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(effectTable);
        }
    }

    /** Once per JVM: the suites of the two databases share the outbox, and its script does not run twice. */
    private static void prepareOutbox() throws Exception {
        if (outbox != null) {
            return;
        }
        TandemInboxTestContainer.postgres();
        DataSource postgres = TandemInboxTestContainer.dataSource();
        try (Connection connection = postgres.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(resource(TANDEM_BASELINE));
        }
        BucketCountGuard.check(postgres, BUCKETS);
        outbox = postgres;
    }

    // ------------------------------------------------------------------ scenarios

    @Test
    void GIVEN_events_of_several_aggregates_WHEN_consumed_THEN_every_effect_is_applied_once_in_ce_id_order() throws Exception {
        Run run = new Run("steady");
        try (Run.Relay relay = run.produce(); KafkaConsumer<String, byte[]> consumer = run.consumer()) {
            run.loop.run(consumer, () -> run.metrics.applied() >= TOTAL);

            assertThat(run.metrics.applied()).isEqualTo(TOTAL);
            assertThat(run.metrics.duplicates()).isZero();
            assertThat(run.metrics.orderViolations()).isZero();
            run.assertEffectsEqualTopicContent();
        }
    }

    @Test
    void GIVEN_everything_consumed_WHEN_the_offsets_are_rewound_THEN_every_record_is_a_duplicate_and_no_order_violation() throws Exception {
        Run run = new Run("rewind");
        try (Run.Relay relay = run.produce()) {
            try (KafkaConsumer<String, byte[]> consumer = run.consumer()) {
                run.loop.run(consumer, () -> run.metrics.applied() >= TOTAL);
            }
            try (KafkaConsumer<String, byte[]> again = run.rawConsumer()) {
                List<TopicPartition> partitions = new ArrayList<>();
                again.partitionsFor(run.topic).forEach(p -> partitions.add(new TopicPartition(run.topic, p.partition())));
                again.assign(partitions);
                again.seekToBeginning(partitions);
                new Loop(run).run(again, () -> run.metrics.duplicates() >= TOTAL);
            }

            assertThat(run.metrics.applied()).isEqualTo(TOTAL);
            assertThat(run.metrics.duplicates()).isEqualTo(TOTAL);
            assertThat(run.metrics.orderViolations()).isZero();
            run.assertEffectsEqualTopicContent();
        }
    }

    @Test
    void GIVEN_a_handler_that_fails_once_after_its_effect_WHEN_consumed_THEN_the_record_is_retried_in_place() throws Exception {
        Run run = new Run("crash-before-commit");
        AtomicBoolean fired = new AtomicBoolean();
        String victim = run.prefix + "a1";
        run.loop.failing = record -> victim.equals(record.key()) && payloadN(record) == 3 && fired.compareAndSet(false, true);
        try (Run.Relay relay = run.produce(); KafkaConsumer<String, byte[]> consumer = run.consumer()) {
            run.loop.run(consumer, () -> run.metrics.applied() >= TOTAL);

            assertThat(fired).isTrue();
            assertThat(run.metrics.handlerFailures()).isEqualTo(1);
            assertThat(run.metrics.applied()).isEqualTo(TOTAL);
            assertThat(run.metrics.duplicates()).isZero();
            assertThat(run.metrics.unrecordedSkips()).isZero();
            assertThat(run.loop.polled).hasSize(TOTAL + 1);
            run.assertEffectsEqualTopicContent();
        }
    }

    @Test
    void GIVEN_a_loop_that_stops_between_the_commit_and_the_offset_commit_WHEN_a_new_consumer_resumes_THEN_only_duplicates_repeat() throws Exception {
        Run run = new Run("crash-before-offsets");
        int stopAfter = TOTAL / 2;
        try (Run.Relay relay = run.produce()) {
            run.loop.commit = false;
            try (KafkaConsumer<String, byte[]> first = run.consumer()) {
                run.loop.run(first, () -> run.metrics.applied() >= stopAfter);
            }
            long appliedBeforeCrash = run.metrics.applied();
            assertThat(appliedBeforeCrash).isEqualTo(stopAfter);

            try (KafkaConsumer<String, byte[]> second = run.consumer()) {
                new Loop(run).run(second, () -> run.metrics.applied() >= TOTAL);
            }

            assertThat(run.metrics.applied()).isEqualTo(TOTAL);
            assertThat(run.metrics.duplicates()).isEqualTo(appliedBeforeCrash);
            assertThat(run.metrics.orderViolations()).isZero();
            run.assertEffectsEqualTopicContent();
        }
    }

    @Test
    void GIVEN_a_failed_record_the_loop_passes_over_WHEN_the_next_record_arrives_THEN_an_unrecorded_skip_is_counted() throws Exception {
        Run run = new Run("unrecorded-skip");
        AtomicBoolean fired = new AtomicBoolean();
        String victim = run.prefix + "a0";
        long[] skippedId = {-1};
        run.loop.onFailure = Failure.SKIP;
        run.loop.failing = record -> {
            boolean fail = victim.equals(record.key()) && payloadN(record) == 1 && fired.compareAndSet(false, true);
            if (fail) {
                skippedId[0] = ceId(record);
            }
            return fail;
        };
        try (Run.Relay relay = run.produce(); KafkaConsumer<String, byte[]> consumer = run.consumer()) {
            run.loop.run(consumer, () -> run.metrics.applied() >= TOTAL - 1);

            assertThat(run.metrics.handlerFailures()).isEqualTo(1);
            assertThat(run.metrics.unrecordedSkips()).isEqualTo(1);
            assertThat(run.metrics.applied()).isEqualTo(TOTAL - 1);
            Map<String, List<Long>> expected = run.topicContent();
            expected.get(victim).remove(skippedId[0]);
            assertThat(run.effects()).isEqualTo(expected);
        }
    }

    @Test
    void GIVEN_a_producer_without_serialization_WHEN_ids_arrive_out_of_order_THEN_each_reorder_is_an_order_violation_and_not_applied() throws Exception {
        Run run = new Run("unserialized");
        String a = run.prefix + "a";
        String b = run.prefix + "b";
        String c = run.prefix + "c";
        createTopic(run.topic);
        // a: 2 then 1 (one reorder); c: 10, 12, 11 (one reorder); b: in order.
        String[][] events = {{a, "2"}, {b, "5"}, {a, "1"}, {c, "10"}, {c, "12"}, {b, "6"}, {c, "11"}, {b, "7"}};
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers, ProducerConfig.ACKS_CONFIG, "all"),
                new StringSerializer(), new ByteArraySerializer())) {
            for (String[] event : events) {
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(run.topic, event[0], "{}".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_specversion", "1.0".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_type", "com.acme.order.changed".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_source", "/test/unserialized".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_id", event[1].getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_subject", event[0].getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();   // one at a time: the order of the topic is the order written
            }
        }
        try (KafkaConsumer<String, byte[]> consumer = run.consumer()) {
            run.loop.run(consumer, () -> run.metrics.applied() + run.metrics.orderViolations() >= events.length);

            assertThat(run.metrics.orderViolations()).isEqualTo(2);
            assertThat(run.metrics.applied()).isEqualTo(events.length - 2);
            assertThat(run.metrics.duplicates()).isZero();
            Map<String, List<Long>> expected = new LinkedHashMap<>();
            expected.put(a, List.of(2L));
            expected.put(b, List.of(5L, 6L, 7L));
            expected.put(c, List.of(10L, 12L));
            assertThat(run.effects()).isEqualTo(expected);
        }
    }

    // ------------------------------------------------------------------ one scenario's state

    private enum Failure { RETRY, SKIP }

    private static final class Run {
        final String topic;
        final String group;
        final String prefix;
        final RecordingMetrics metrics = new RecordingMetrics();
        /** Every record any loop of this run read, duplicates included. */
        final List<ConsumerRecord<String, byte[]>> polled = new ArrayList<>();
        final JdbcTransactions transactions = new JdbcTransactions(dataSource);
        final Inbox inbox;
        final Loop loop;

        Run(String name) {
            String id = UUID.randomUUID().toString().substring(0, 8);
            this.topic = name + "-" + id;
            this.group = "group-" + name + "-" + id;
            this.prefix = name + "-" + id + "-";
            this.inbox = MarkInbox.builder("consumer-" + name + "-" + id, new JdbcMarkStore(transactions), transactions)
                    .metrics(metrics).build();
            this.loop = new Loop(this);
        }

        /** Tandem writes the events (interleaved across aggregates) and its relay publishes them. */
        Relay produce() throws Exception {
            createTopic(topic);
            OutboxRepository repository = new JdbcOutboxRepository(outbox, BUCKETS);
            for (long n = 1; n <= PER_AGGREGATE; n++) {
                for (int a = 0; a < AGGREGATES; a++) {
                    String aggregate = prefix + "a" + a;
                    repository.insert(OutboxMessage.builder()
                            .aggregateId(aggregate).aggregateType(topic).type("com.acme.order.changed").seq(n)
                            .payload(("{\"agg\":\"" + aggregate + "\",\"n\":" + n + "}").getBytes(StandardCharsets.UTF_8))
                            .contentType("application/json").build());
                }
            }
            return new Relay();
        }

        KafkaConsumer<String, byte[]> rawConsumer() {
            Map<String, Object> config = new HashMap<>();
            config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            return new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
        }

        KafkaConsumer<String, byte[]> consumer() {
            KafkaConsumer<String, byte[]> consumer = rawConsumer();
            consumer.subscribe(List.of(topic));
            return consumer;
        }

        /** What the effect table holds for this run, per aggregate, in application order. */
        Map<String, List<Long>> effects() throws SQLException {
            Map<String, List<Long>> effects = new LinkedHashMap<>();
            try (Connection connection = dataSource.getConnection();
                 PreparedStatement statement = connection.prepareStatement(
                         "SELECT aggregate_id, id FROM effect WHERE aggregate_id LIKE ? ORDER BY seq")) {
                statement.setString(1, prefix + "%");
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        effects.computeIfAbsent(rows.getString(1), k -> new ArrayList<>()).add(rows.getLong(2));
                    }
                }
            }
            return effects;
        }

        /** The ce_ids the topic carried, per aggregate, ascending (the order Tandem wrote them in). */
        Map<String, List<Long>> topicContent() {
            Map<String, TreeSet<Long>> ids = new LinkedHashMap<>();
            for (ConsumerRecord<String, byte[]> record : loop.polled) {
                ids.computeIfAbsent(record.key(), k -> new TreeSet<>()).add(ceId(record));
            }
            Map<String, List<Long>> content = new LinkedHashMap<>();
            ids.forEach((aggregate, set) -> content.put(aggregate, new ArrayList<>(set)));
            return content;
        }

        /** Every event of the topic applied exactly once, in ce_id order per aggregate. */
        void assertEffectsEqualTopicContent() throws SQLException {
            Map<String, List<Long>> content = topicContent();
            assertThat(content).hasSize(AGGREGATES);
            content.values().forEach(ids -> assertThat(ids).hasSize(PER_AGGREGATE));
            assertThat(effects()).isEqualTo(content);
        }

        /** Tandem's relay for this JVM's outbox, running until closed. */
        final class Relay implements AutoCloseable {
            private final KafkaRelay dispatcher;
            private final WorkerPool pool;

            Relay() {
                RelayConfig config = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2)
                        .pollInterval(Duration.ofMillis(50)).build();
                TopicRouter router = record -> record.aggregateType();
                this.dispatcher = new KafkaRelay(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers),
                        router, KafkaRelayConfig.of("/tandem/orders"));
                this.pool = WorkerPool.builder(new JdbcOutboxStore(outbox, config.maxAttempts()), dispatcher, config)
                        .bucketSource(BucketSource.forCoordination(config, outbox)).build();
                pool.start();
            }

            @Override
            public void close() {
                pool.stop();
                dispatcher.close();
            }
        }
    }

    // ------------------------------------------------------------------ the plain poll loop

    private static final class Loop {
        private final Run run;
        private final CloudEventsReader reader = new CloudEventsReader();
        final List<ConsumerRecord<String, byte[]>> polled;
        boolean commit = true;
        Failure onFailure = Failure.RETRY;
        /** True for a record whose handler must fail (after its effect); stateful, so a test makes it fire once. */
        Predicate<ConsumerRecord<String, byte[]>> failing = record -> false;

        Loop(Run run) {
            this.run = run;
            this.polled = run.polled;
        }

        void run(KafkaConsumer<String, byte[]> consumer, BooleanSupplier done) throws Exception {
            long deadline = System.nanoTime() + DEADLINE.toNanos();
            outer:
            while (!done.getAsBoolean()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("timed out: applied=" + run.metrics.applied() + " duplicates="
                            + run.metrics.duplicates() + " orderViolations=" + run.metrics.orderViolations());
                }
                ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(200));
                Map<TopicPartition, OffsetAndMetadata> next = new HashMap<>();
                for (TopicPartition partition : batch.partitions()) {
                    for (ConsumerRecord<String, byte[]> record : batch.records(partition)) {
                        if (done.getAsBoolean()) {
                            break outer;   // the process dies here: nothing more is committed
                        }
                        try {
                            process(record);
                            next.put(partition, new OffsetAndMetadata(record.offset() + 1));
                        } catch (Exception e) {
                            if (onFailure == Failure.RETRY) {
                                // Back to the failed record; what precedes it is committed.
                                consumer.seek(partition, record.offset());
                                next.putIfAbsent(partition, new OffsetAndMetadata(record.offset()));
                                break;
                            }
                            next.put(partition, new OffsetAndMetadata(record.offset() + 1));   // passes over it
                        }
                    }
                }
                if (commit && !next.isEmpty()) {
                    consumer.commitSync(next);
                }
            }
        }

        private void process(ConsumerRecord<String, byte[]> record) throws Exception {
            polled.add(record);
            InboxEvent event = reader.read(KafkaDelivery.of(record));
            run.transactions.run(connection -> run.inbox.apply(event, () -> {
                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO effect (aggregate_id, id) VALUES (?, ?)")) {
                    statement.setString(1, event.aggregateId());
                    statement.setLong(2, event.id());
                    statement.executeUpdate();
                }
                if (failing.test(record)) {
                    throw new IllegalStateException("injected failure after the effect");
                }
            }));
        }
    }

    // ------------------------------------------------------------------ helpers

    private static void createTopic(String topic) throws Exception {
        try (Admin admin = Admin.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get();
        }
    }

    private static long ceId(ConsumerRecord<String, byte[]> record) {
        return Long.parseLong(new String(record.headers().lastHeader("ce_id").value(), StandardCharsets.UTF_8));
    }

    private static long payloadN(ConsumerRecord<String, byte[]> record) {
        Matcher matcher = PAYLOAD_N.matcher(new String(record.value(), StandardCharsets.UTF_8));
        assertThat(matcher.find()).isTrue();
        return Long.parseLong(matcher.group(1));
    }

    private static String resource(String path) throws IOException {
        try (InputStream in = AbstractEndToEndIT.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
