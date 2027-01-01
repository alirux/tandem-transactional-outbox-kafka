package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.TopicRouter;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.spring.TransactionalInbox;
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
import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;

/**
 * A real Spring Boot context with Spring Kafka against Kafka and a real database (LLD-spring §5): events written
 * by a released Tandem (rc.3) and published by its relay in process are consumed by both tiers, the plain
 * tier with {@code @Transactional} and the annotation tier with {@code @TransactionalInbox}. Each effect is
 * applied once per tier, whatever happens to the records.
 */
@SuppressWarnings("try")   // the relay is a resource kept running, never referenced
abstract class AbstractSpringKafkaEndToEndIT {

    private static final int BUCKETS = 16;
    private static final int AGGREGATES = 3;
    private static final int PER_AGGREGATE = 6;
    private static final int TOTAL = AGGREGATES * PER_AGGREGATE;
    private static final String TANDEM_BASELINE = "/tandem/schema/postgres/tandem-baseline.sql";
    private static final Duration DEADLINE = Duration.ofSeconds(90);
    private static final Pattern PAYLOAD_N = Pattern.compile("\"n\"\\s*:\\s*(\\d+)");
    private static final List<String> TIERS = List.of("plain", "annotated");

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

    // ------------------------------------------------------------------ the application under test

    /** Both tiers on the same topics, a hook to make a record fail, and the metrics to count what happened. */
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class App {

        @Bean
        DataSource dataSource() {
            return dataSource;
        }

        @Bean
        RecordingMetrics metrics() {
            return new RecordingMetrics();
        }

        @Bean
        Faults faults() {
            return new Faults();
        }

        @Bean
        PlainListener plainListener(Inbox inbox, EnvelopeReader reader, JdbcTemplate jdbc, Faults faults) {
            return new PlainListener(inbox, reader, jdbc, faults);
        }

        @Bean
        AnnotatedListener annotatedListener(JdbcTemplate jdbc, Faults faults) {
            return new AnnotatedListener(jdbc, faults);
        }
    }

    /** What Spring Kafka's own {@code DefaultErrorHandler} does: no retry, the failed record is skipped. */
    @Configuration(proxyBeanMethods = false)
    static class SkippingErrorHandler {
        @Bean
        CommonErrorHandler skippingErrorHandler() {
            return new DefaultErrorHandler(new FixedBackOff(0L, 0L));
        }
    }

    /** The dead letter topic of the guide: the recoverer is a bean, and the error handler stays the default one. */
    @Configuration(proxyBeanMethods = false)
    static class DeadLetters {
        @Bean
        InboxSkipRecoverer skipRecoverer(InboxAdmin admin, PlatformTransactionManager transactionManager,
                KafkaTemplate<Object, Object> template) {
            return InboxSkipRecoverer.builder(admin, new TransactionTemplate(transactionManager))
                    // Spring Kafka's own name for the topic differs between 3.2 and the later lines.
                    .delegate(new DeadLetterPublishingRecoverer(template,
                            (record, failure) -> new TopicPartition(record.topic() + "-dlt", record.partition())))
                    .build();
        }
    }

    /** A listener whose marks are neither under its group nor under its topic. */
    @Configuration(proxyBeanMethods = false)
    static class RenamedMarks {
        @Bean
        RenamedListener renamedListener(JdbcTemplate jdbc, Faults faults) {
            return new RenamedListener(jdbc, faults);
        }
    }

    static class RenamedListener {
        static final String TIER = "renamed";
        static final String STREAM = "logical-stream";
        private final JdbcTemplate jdbc;
        private final Faults faults;

        RenamedListener(JdbcTemplate jdbc, Faults faults) {
            this.jdbc = jdbc;
            this.faults = faults;
        }

        @KafkaListener(topics = "${e2e.renamed}", groupId = "${e2e.group}-renamed")
        @TransactionalInbox(consumer = "${e2e.group}-own-name", stream = STREAM)
        public void on(ConsumerRecord<String, byte[]> record) throws Exception {
            effect(jdbc, TIER, record);
            faults.check(TIER, record);
        }
    }

    /** An observation registry that keeps every observation it saw stop, for Spring Kafka's listener observation. */
    @Configuration(proxyBeanMethods = false)
    static class Observed {
        static final List<Observation.Context> STOPPED = new CopyOnWriteArrayList<>();

        @Bean
        ObservationRegistry observationRegistry() {
            ObservationRegistry registry = ObservationRegistry.create();
            registry.observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {
                @Override
                public boolean supportsContext(Observation.Context context) {
                    return true;
                }

                @Override
                public void onStop(Observation.Context context) {
                    STOPPED.add(context);
                }
            });
            return registry;
        }
    }

    /** Makes chosen records fail, after their effect, and remembers when and what. */
    static class Faults {
        private volatile Predicate<ConsumerRecord<String, byte[]>> victim = record -> false;
        private volatile boolean checked;
        private volatile boolean always;
        private final Set<String> failed = ConcurrentHashMap.newKeySet();
        private final Map<String, List<Long>> deliveries = new ConcurrentHashMap<>();
        private final Map<String, Long> skipped = new ConcurrentHashMap<>();
        /** Per tier, whether the handler saw its record's ce_id in the MDC, one entry per run of the handler. */
        private final Map<String, List<Boolean>> mdc = new ConcurrentHashMap<>();

        void seeMdc(String tier, ConsumerRecord<String, byte[]> record) {
            mdc.computeIfAbsent(tier, k -> new CopyOnWriteArrayList<>())
                    .add(Long.toString(ceId(record)).equals(MDC.get("ce_id")));
        }

        /** The record of {@code victim} fails once per tier, with a checked exception when {@code checked}. */
        void failOnce(Predicate<ConsumerRecord<String, byte[]>> victim, boolean checked) {
            this.victim = victim;
            this.checked = checked;
        }

        /** The record of {@code victim} fails at every attempt: a poison event. */
        void failAlways(Predicate<ConsumerRecord<String, byte[]>> victim) {
            this.victim = victim;
            this.always = true;
        }

        void check(String tier, ConsumerRecord<String, byte[]> record) throws Exception {
            if (!victim.test(record)) {
                return;
            }
            deliveries.computeIfAbsent(tier, k -> new CopyOnWriteArrayList<>()).add(System.nanoTime());
            if (failed.add(tier) || always) {
                skipped.put(tier, ceId(record));
                throw checked ? new IOException("injected checked failure after the effect")
                        : new IllegalStateException("injected failure after the effect");
            }
        }
    }

    private static void effect(JdbcTemplate jdbc, String tier, ConsumerRecord<String, byte[]> record) {
        jdbc.update("INSERT INTO sk_effect (tier, aggregate_id, ce_id) VALUES (?, ?, ?)", tier, record.key(), ceId(record));
    }

    /** The plain tier: the inbox called from a {@code @Transactional} listener, as in the guide. */
    static class PlainListener {
        private final Inbox inbox;
        private final EnvelopeReader reader;
        private final JdbcTemplate jdbc;
        private final Faults faults;

        PlainListener(Inbox inbox, EnvelopeReader reader, JdbcTemplate jdbc, Faults faults) {
            this.inbox = inbox;
            this.reader = reader;
            this.jdbc = jdbc;
            this.faults = faults;
        }

        @KafkaListener(topics = {"${e2e.topic}", "${e2e.dlt}"}, groupId = "${e2e.group}-plain")
        @Transactional
        public void on(ConsumerRecord<String, byte[]> record) {
            InboxEvent event = reader.read(SpringKafkaDelivery.of(record));
            inbox.apply(event, () -> {
                faults.seeMdc("plain", record);
                effect(jdbc, "plain", record);
                faults.check("plain", record);
            });
        }
    }

    /** The annotation tier: nothing but the effect. */
    static class AnnotatedListener {
        private final JdbcTemplate jdbc;
        private final Faults faults;

        AnnotatedListener(JdbcTemplate jdbc, Faults faults) {
            this.jdbc = jdbc;
            this.faults = faults;
        }

        @KafkaListener(topics = {"${e2e.topic}", "${e2e.dlt}"}, groupId = "${e2e.group}-annotated")
        @TransactionalInbox
        public void on(ConsumerRecord<String, byte[]> record) throws Exception {
            faults.seeMdc("annotated", record);
            effect(jdbc, "annotated", record);
            faults.check("annotated", record);
        }
    }

    // ------------------------------------------------------------------ scenarios

    @Test
    void GIVEN_events_of_several_aggregates_WHEN_consumed_THEN_every_effect_is_applied_once_per_tier_in_ce_id_order() throws Exception {
        try (Scenario run = new Scenario("steady"); Scenario.Relay relay = run.produce()) {
            run.await(() -> run.metrics.applied() >= 2 * TOTAL);

            assertThat(run.metrics.applied()).isEqualTo(2 * TOTAL);
            assertThat(run.metrics.duplicates()).isZero();
            assertThat(run.metrics.orderViolations()).isZero();
            run.assertEveryEffectOncePerTier();
        }
    }

    @Test
    void GIVEN_everything_consumed_WHEN_the_offsets_are_moved_back_THEN_every_record_is_a_duplicate_and_no_effect_repeats() throws Exception {
        try (Scenario run = new Scenario("redelivery"); Scenario.Relay relay = run.produce()) {
            run.await(() -> run.metrics.applied() >= 2 * TOTAL);
            Map<String, Map<String, List<Long>>> before = run.effects();

            run.moveOffsetsBackToTheBeginning();
            run.await(() -> run.metrics.duplicates() >= 2 * TOTAL);

            assertThat(run.metrics.applied()).isEqualTo(2 * TOTAL);
            assertThat(run.metrics.duplicates()).isEqualTo(2 * TOTAL);
            assertThat(run.metrics.orderViolations()).isZero();
            assertThat(run.effects()).isEqualTo(before);
            run.assertEveryEffectOncePerTier();
        }
    }

    @Test
    void GIVEN_a_handler_that_fails_once_after_its_effect_WHEN_consumed_THEN_the_default_error_handler_retries_in_place() throws Exception {
        try (Scenario run = new Scenario("retry-in-place")) {
            run.faults().failOnce(run.victim("a1", 3), false);
            try (Scenario.Relay relay = run.produce()) {
                run.await(() -> run.metrics.applied() >= 2 * TOTAL);

                assertThat(run.metrics.handlerFailures()).isEqualTo(2);
                assertThat(run.metrics.handlerFailures(IllegalStateException.class.getName())).isEqualTo(2);
                assertThat(run.metrics.applied()).isEqualTo(2 * TOTAL);
                assertThat(run.metrics.duplicates()).isZero();
                assertThat(run.metrics.unrecordedSkips()).isZero();
                run.assertEveryEffectOncePerTier();
                for (String tier : TIERS) {
                    List<Long> times = run.faults().deliveries.get(tier);
                    assertThat(times).as(tier + " deliveries of the failed record").hasSize(2);
                    assertThat(Duration.ofNanos(times.get(1) - times.get(0)))
                            .as("the pause of tandem.inbox.retry.initial-interval").isGreaterThanOrEqualTo(Duration.ofMillis(80));
                }
            }
        }
    }

    @Test
    void GIVEN_a_checked_exception_after_the_effect_WHEN_consumed_THEN_it_rolls_back_and_the_record_is_retried() throws Exception {
        try (Scenario run = new Scenario("checked")) {
            run.faults().failOnce(run.victim("a2", 2), true);
            try (Scenario.Relay relay = run.produce()) {
                run.await(() -> run.metrics.applied() >= 2 * TOTAL);

                assertThat(run.metrics.handlerFailures()).isEqualTo(2);
                assertThat(run.metrics.handlerFailures(IOException.class.getName())).isEqualTo(2);
                assertThat(run.metrics.applied()).isEqualTo(2 * TOTAL);
                assertThat(run.metrics.duplicates()).isZero();
                run.assertEveryEffectOncePerTier();
            }
        }
    }

    @Test
    void GIVEN_springs_own_error_handler_that_skips_a_failed_record_WHEN_the_next_record_arrives_THEN_an_unrecorded_skip_is_counted() throws Exception {
        try (Scenario run = new Scenario("unrecorded-skip", SkippingErrorHandler.class)) {
            run.faults().failOnce(run.victim("a0", 1), false);
            try (Scenario.Relay relay = run.produce()) {
                run.await(() -> run.metrics.applied() >= 2 * (TOTAL - 1) && run.metrics.unrecordedSkips() >= 2);

                assertThat(run.metrics.handlerFailures()).isEqualTo(2);
                assertThat(run.metrics.unrecordedSkips()).isEqualTo(2);
                assertThat(run.metrics.applied()).isEqualTo(2 * (TOTAL - 1));
                for (String tier : TIERS) {
                    Map<String, List<Long>> expected = run.topicContent();
                    expected.get(run.prefix + "a0").remove(run.faults().skipped.get(tier));
                    assertThat(run.effects().get(tier)).as(tier).isEqualTo(expected);
                }
            }
        }
    }

    @Test
    void GIVEN_a_record_from_a_dead_letter_topic_WHEN_consumed_THEN_it_is_read_under_its_origin_stream() throws Exception {
        try (Scenario run = new Scenario("dead-letter")) {
            run.createTopics();
            String aggregate = run.prefix + "x";
            run.publish(run.topic, aggregate, 1, null);
            run.publish(run.topic, aggregate, 2, null);
            run.await(() -> run.metrics.applied() >= 4);

            // The dead letter copy of an applied event, and a new event, both on the origin stream of the topic.
            run.publish(run.dlt, aggregate, 2, run.topic);
            run.publish(run.dlt, aggregate, 3, run.topic);
            run.await(() -> run.metrics.applied() >= 6 && run.metrics.duplicates() >= 2);

            assertThat(run.metrics.applied()).isEqualTo(6);
            assertThat(run.metrics.duplicates()).isEqualTo(2);
            assertThat(run.metrics.orderViolations()).isZero();
            for (String tier : TIERS) {
                assertThat(run.effects().get(tier)).as(tier).containsEntry(aggregate, List.of(1L, 2L, 3L));
            }
        }
    }

    @Test
    void GIVEN_skip_after_attempts_WHEN_a_poison_record_keeps_failing_THEN_it_is_skipped_and_recorded_and_its_partition_moves_on() throws Exception {
        try (Scenario run = new Scenario("recorded-skip", List.of("tandem.inbox.retry.skip-after-attempts=3"))) {
            run.faults().failAlways(run.victim("a1", 2));
            try (Scenario.Relay relay = run.produce()) {
                run.await(() -> run.metrics.applied() >= 2 * (TOTAL - 1) && run.metrics.skipped() >= 2);

                assertThat(run.metrics.handlerFailures()).isEqualTo(2 * 3);
                assertThat(run.metrics.skipped()).isEqualTo(2);
                assertThat(run.metrics.unrecordedSkips()).isZero();
                assertThat(run.metrics.orderViolations()).isZero();
                assertThat(run.metrics.applied()).isEqualTo(2 * (TOTAL - 1));
                for (String tier : TIERS) {
                    assertThat(run.faults().deliveries.get(tier)).as(tier + " attempts").hasSize(3);
                    Map<String, List<Long>> expected = run.topicContent();
                    expected.get(run.prefix + "a1").remove(run.faults().skipped.get(tier));
                    assertThat(run.effects().get(tier)).as(tier).isEqualTo(expected);
                    assertThat(run.jdbc.queryForList("SELECT reason FROM tandem_inbox_operation"
                            + " WHERE kind = 'SKIP' AND consumer = ? AND event_id = ?", String.class,
                            run.group + "-" + tier, run.faults().skipped.get(tier)))
                            .as(tier + " skip record")
                            .containsExactly("skipped after failed attempts: " + IllegalStateException.class.getName());
                }
            }
        }
    }

    @Test
    void GIVEN_marks_under_a_name_and_a_stream_of_their_own_WHEN_a_poison_event_is_skipped_THEN_the_skip_is_recorded_on_those_marks() throws Exception {
        try (Scenario run = new Scenario("renamed-skip", List.of("tandem.inbox.retry.skip-after-attempts=2"),
                RenamedMarks.class)) {
            String aggregate = run.prefix + "x";
            run.faults().failAlways(record -> aggregate.equals(record.key()) && ceId(record) == 2);
            for (long id = 1; id <= 3; id++) {
                run.publish(run.renamed, aggregate, id, null);
            }
            run.await(() -> run.metrics.applied() >= 2);

            assertThat(run.metrics.skipped()).isEqualTo(1);
            assertThat(run.metrics.unrecordedSkips()).isZero();
            assertThat(run.effects().get(RenamedListener.TIER)).containsEntry(aggregate, List.of(1L, 3L));
            assertThat(run.jdbc.queryForList("SELECT stream FROM tandem_inbox_operation"
                    + " WHERE kind = 'SKIP' AND consumer = ? AND event_id = 2", String.class, run.group + "-own-name"))
                    .containsExactly(RenamedListener.STREAM);
        }
    }

    @Test
    void GIVEN_ordering_violations_that_stop_the_partition_WHEN_the_attempts_before_a_skip_are_over_THEN_the_event_is_still_held() throws Exception {
        try (Scenario run = new Scenario("held", List.of("tandem.inbox.retry.skip-after-attempts=2",
                "tandem.inbox.order-violation-policy=fail"))) {
            String aggregate = run.prefix + "x";
            for (long id : new long[] {10, 5, 11}) {
                run.publish(run.topic, aggregate, id, null);
            }
            run.await(() -> run.metrics.orderViolations() >= 2 * 4);   // two tiers, twice the attempts before a skip

            assertThat(run.metrics.skipped()).isZero();
            assertThat(run.metrics.unrecordedSkips()).isZero();
            for (String tier : TIERS) {
                assertThat(run.effects().get(tier)).as(tier).containsEntry(aggregate, List.of(10L));
            }
        }
    }

    @Test
    void GIVEN_springs_listener_observation_WHEN_consumed_THEN_it_carries_the_outcome_and_the_handler_logs_with_the_ids() throws Exception {
        try (Scenario run = new Scenario("observed", List.of("spring.kafka.listener.observation-enabled=true"),
                Observed.class); Scenario.Relay relay = run.produce()) {
            run.await(() -> run.metrics.applied() >= 2 * TOTAL);

            for (String tier : TIERS) {
                assertThat(run.faults().mdc.get(tier)).as(tier + " MDC").hasSize(TOTAL).containsOnly(true);
            }
            List<Observation.Context> ours = Observed.STOPPED.stream()
                    .filter(context -> {
                        KeyValue stream = context.getLowCardinalityKeyValue("tandem.inbox.stream");
                        return stream != null && stream.getValue().equals(run.topic);
                    })
                    .toList();
            assertThat(ours).hasSize(2 * TOTAL);
            assertThat(ours).allSatisfy(context -> {
                assertThat(context.getLowCardinalityKeyValue("tandem.inbox.outcome").getValue()).isEqualTo("applied");
                assertThat(context.getHighCardinalityKeyValue("tandem.inbox.event_id")).isNotNull();
            });
            assertThat(ours).extracting(context -> context.getLowCardinalityKeyValue("tandem.inbox.consumer").getValue())
                    .containsOnly(run.group + "-plain", run.group + "-annotated");
        }
    }

    @Test
    void GIVEN_a_dead_letter_topic_WHEN_a_poison_event_is_given_up_THEN_it_is_kept_there_and_skipped_while_the_other_partitions_move() throws Exception {
        try (Scenario run = new Scenario("kept", List.of("tandem.inbox.retry.skip-after-attempts=2",
                "tandem.inbox.retry.initial-interval=10s", "tandem.inbox.retry.max-interval=10s",
                "spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.ByteArraySerializer"),
                RenamedMarks.class, DeadLetters.class)) {
            String poisoned = run.prefix + "x";
            String healthy = run.aggregateOnAnotherPartitionThan(poisoned);
            run.faults().failAlways(record -> poisoned.equals(record.key()) && ceId(record) == 2);
            for (long id = 1; id <= 3; id++) {
                run.publish(run.renamed, poisoned, id, null);
            }
            run.await(() -> run.metrics.handlerFailures() == 1);

            // One thread reads every partition of this listener, and the poison event waits ten seconds.
            run.publish(run.renamed, healthy, 1, null);
            run.await(() -> run.effects().getOrDefault(RenamedListener.TIER, Map.of()).containsKey(healthy));
            assertThat(run.metrics.skipped()).as("skips during the pause").isZero();

            run.await(() -> run.metrics.applied() >= 3);
            assertThat(run.effects().get(RenamedListener.TIER)).containsEntry(poisoned, List.of(1L, 3L));
            assertThat(run.metrics.skipped()).isEqualTo(1);
            assertThat(run.metrics.unrecordedSkips()).isZero();
            assertThat(content(run.renamedDlt)).isEqualTo(Map.of(poisoned, List.of(2L)));
        }
    }

    /** The ce_ids a topic carries, per aggregate, ascending. */
    private static Map<String, List<Long>> content(String topic) {
        Map<String, List<Long>> content = new TreeMap<>();
        for (int partition = 0; partition < 3; partition++) {
            // read through a plain consumer, from the beginning, without a group
            try (KafkaConsumer<String, byte[]> consumer =
                         new KafkaConsumer<>(Map.of(
                                 ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                                 ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"),
                                 new StringDeserializer(),
                                 new ByteArrayDeserializer())) {
                TopicPartition tp = new TopicPartition(topic, partition);
                consumer.assign(List.of(tp));
                consumer.seekToBeginning(List.of(tp));
                long end = consumer.endOffsets(List.of(tp)).get(tp);
                while (consumer.position(tp) < end) {
                    for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(200))) {
                        content.computeIfAbsent(record.key(), k -> new ArrayList<>()).add(ceId(record));
                    }
                }
            }
        }
        content.values().forEach(ids -> ids.sort(Long::compare));
        return content;
    }

    // ------------------------------------------------------------------ one scenario's state

    private static final class Scenario implements AutoCloseable {
        final String topic;
        final String dlt;
        final String group;
        final String renamed;
        /** The dead letter topic of {@link #renamed}. */
        final String renamedDlt;
        final String prefix;
        final ConfigurableApplicationContext context;
        final RecordingMetrics metrics;
        final JdbcTemplate jdbc;
        private final List<ConsumerRecord<String, byte[]>> published = new ArrayList<>();

        Scenario(String name, Class<?>... more) throws Exception {
            this(name, List.of(), more);
        }

        Scenario(String name, List<String> properties, Class<?>... more) throws Exception {
            String id = UUID.randomUUID().toString().substring(0, 8);
            this.topic = name + "-" + id;
            this.dlt = name + "-" + id + "-dlt";
            this.renamed = name + "-" + id + "-renamed";
            this.renamedDlt = renamed + "-dlt";
            this.group = "group-" + name + "-" + id;
            this.prefix = name + "-" + id + "-";
            createTopics();
            List<Class<?>> sources = new ArrayList<>(List.of(App.class));
            sources.addAll(List.of(more));
            this.context = new SpringApplicationBuilder(sources.toArray(Class<?>[]::new))
                    .web(WebApplicationType.NONE)
                    .properties("spring.main.banner-mode=off",
                            "spring.kafka.bootstrap-servers=" + bootstrapServers,
                            "spring.kafka.consumer.auto-offset-reset=earliest",
                            "spring.kafka.consumer.enable-auto-commit=false",
                            "spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer",
                            "spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer",
                            "e2e.topic=" + topic, "e2e.dlt=" + dlt, "e2e.renamed=" + renamed, "e2e.group=" + group,
                            "tandem.inbox.consumer=" + group + "-plain",
                            "tandem.inbox.retry.initial-interval=100ms", "tandem.inbox.retry.max-interval=500ms")
                    .properties(properties.toArray(String[]::new))
                    .run();
            this.metrics = context.getBean(RecordingMetrics.class);
            this.jdbc = context.getBean(JdbcTemplate.class);
        }

        Faults faults() {
            return context.getBean(Faults.class);
        }

        void createTopics() throws Exception {
            try (Admin admin = Admin.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
                Set<String> existing = admin.listTopics().names().get();
                List<NewTopic> topics = new ArrayList<>();
                for (String name : List.of(topic, dlt, renamed, renamedDlt)) {
                    if (!existing.contains(name)) {
                        topics.add(new NewTopic(name, 3, (short) 1));
                    }
                }
                admin.createTopics(topics).all().get();
            }
        }

        /** The record of an aggregate and a payload number, to fail. */
        Predicate<ConsumerRecord<String, byte[]>> victim(String aggregate, long n) {
            return record -> (prefix + aggregate).equals(record.key()) && payloadN(record) == n;
        }

        void await(BooleanSupplier done) throws InterruptedException {
            long deadline = System.nanoTime() + DEADLINE.toNanos();
            while (!done.getAsBoolean()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("timed out: applied=" + metrics.applied() + " duplicates="
                            + metrics.duplicates() + " orderViolations=" + metrics.orderViolations()
                            + " unrecordedSkips=" + metrics.unrecordedSkips() + " failures=" + metrics.handlerFailures());
                }
                Thread.sleep(100);
            }
        }

        String aggregateOnAnotherPartitionThan(String aggregate) {
            return IntStream.range(0, 100).mapToObj(i -> prefix + "h" + i)
                    .filter(other -> partitionOf(other) != partitionOf(aggregate)).findFirst().orElseThrow();
        }

        /** Where the producer puts a key, on the three partitions of every topic. */
        private static int partitionOf(String key) {
            return Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % 3;
        }

        /** Tandem writes the events (interleaved across aggregates) and its relay publishes them. */
        Relay produce() {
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

        /** One hand made event, as Tandem would publish it; on a dead letter topic when {@code origin} is given. */
        void publish(String to, String aggregate, long id, String origin) throws Exception {
            try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(
                    Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers, ProducerConfig.ACKS_CONFIG, "all"),
                    new StringSerializer(), new ByteArraySerializer())) {
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(to, aggregate, "{}".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_specversion", "1.0".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_type", "com.acme.order.changed".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_source", "/test/dead-letter".getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_id", Long.toString(id).getBytes(StandardCharsets.UTF_8));
                record.headers().add("ce_subject", aggregate.getBytes(StandardCharsets.UTF_8));
                if (origin != null) {
                    record.headers().add("kafka_dlt-original-topic", origin.getBytes(StandardCharsets.UTF_8));
                }
                producer.send(record).get();
            }
        }

        /** Stops the listeners, sets both groups back to offset 0 of every partition, starts them again. */
        void moveOffsetsBackToTheBeginning() throws Exception {
            KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
            registry.stop();
            try (Admin admin = Admin.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
                Map<TopicPartition, OffsetAndMetadata> beginning = new HashMap<>();
                for (int partition = 0; partition < 3; partition++) {
                    beginning.put(new TopicPartition(topic, partition), new OffsetAndMetadata(0));
                }
                for (String tier : TIERS) {
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    while (true) {
                        try {
                            admin.alterConsumerGroupOffsets(group + "-" + tier, beginning).all().get();
                            break;
                        } catch (ExecutionException e) {
                            if (System.nanoTime() > deadline) {
                                throw e;
                            }
                            Thread.sleep(200);   // the group is still leaving
                        }
                    }
                }
            }
            registry.start();
        }

        /** What the effect table holds for this run: per tier, per aggregate, in application order. */
        Map<String, Map<String, List<Long>>> effects() {
            Map<String, Map<String, List<Long>>> effects = new TreeMap<>();
            jdbc.query("SELECT tier, aggregate_id, ce_id FROM sk_effect WHERE aggregate_id LIKE ? ORDER BY seq",
                    rows -> {
                        effects.computeIfAbsent(rows.getString(1), k -> new TreeMap<>())
                                .computeIfAbsent(rows.getString(2), k -> new ArrayList<>()).add(rows.getLong(3));
                    }, prefix + "%");
            return effects;
        }

        /** The ce_ids the topic carried, per aggregate, ascending (the order Tandem wrote them in). */
        Map<String, List<Long>> topicContent() {
            return content(topic);
        }

        /** Every event of the topic applied exactly once per tier, in ce_id order per aggregate. */
        void assertEveryEffectOncePerTier() throws Exception {
            Map<String, List<Long>> content = topicContent();
            assertThat(content).hasSize(AGGREGATES);
            content.values().forEach(ids -> assertThat(ids).hasSize(PER_AGGREGATE));
            for (String tier : TIERS) {
                assertThat(effects().get(tier)).as(tier).isEqualTo(content);
            }
        }

        @Override
        public void close() {
            context.close();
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

    // ------------------------------------------------------------------ helpers

    private static long ceId(ConsumerRecord<String, byte[]> record) {
        return Long.parseLong(new String(record.headers().lastHeader("ce_id").value(), StandardCharsets.UTF_8));
    }

    private static long payloadN(ConsumerRecord<String, byte[]> record) {
        Matcher matcher = PAYLOAD_N.matcher(new String(record.value(), StandardCharsets.UTF_8));
        return matcher.find() ? Long.parseLong(matcher.group(1)) : -1;
    }

    private static String resource(String path) throws IOException {
        try (InputStream in = AbstractSpringKafkaEndToEndIT.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("not on the classpath: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
