package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.spring.Inboxes;
import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;

/**
 * What the stuck gauge says when a partition moves between two instances of a group (LLD-observability §7),
 * on a real broker, with the containers of Spring Boot's factory. Each instance has an inbox of its own on the
 * in memory store: what moves here is the partition, not the marks. The build runs it on Spring Boot 4 too.
 */
@Tag("integration")
class RebalanceIT {

    private static final Duration DEADLINE = Duration.ofSeconds(40);
    private static final String CONSUMER = "billing";

    private final String topic = "rebalance-" + UUID.randomUUID();

    @BeforeEach
    void twoPartitionsWithAnEventEach() throws Exception {
        String servers = TandemInboxTestContainer.bootstrapServers();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", servers))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get();
        }
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers), new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(topic, 0, "a", "a")).get();
            producer.send(new ProducerRecord<>(topic, 1, "b", "b")).get();
        }
    }

    @Test
    void GIVEN_two_stuck_partitions_WHEN_one_moves_to_an_instance_that_applies_its_event_THEN_only_the_other_is_stuck() {
        Instance first = new Instance(true);
        Instance second = new Instance(false);
        first.run(() -> {
            await(() -> first.metrics.stuck().size() == 2);
            Map<String, Instant> before = first.metrics.stuck();

            second.run(() -> {
                await(() -> second.applied.size() == 1);
                int moved = second.applied.iterator().next();
                int kept = 1 - moved;
                int attempts = first.attempts(kept);
                await(() -> first.attempts(kept) >= attempts + 3);   // the first instance goes on retrying what it kept

                assertThat(first.metrics.stuck()).containsExactly(Map.entry(name(kept), before.get(name(kept))));
                assertThat(second.metrics.stuck()).isEmpty();
            });
        });
    }

    @Test
    void GIVEN_an_event_that_fails_everywhere_WHEN_its_partition_comes_back_THEN_its_age_counts_from_the_first_failure() {
        Instance first = new Instance(true);
        Instance second = new Instance(true);
        first.run(() -> {
            await(() -> first.metrics.stuck().size() == 2);
            Map<String, Instant> before = first.metrics.stuck();

            second.run(() -> {
                await(() -> second.metrics.stuck().size() == 1 && first.metrics.stuck().size() == 1);
                assertThat(second.metrics.stuck().keySet()).doesNotContainAnyElementsOf(first.metrics.stuck().keySet());
            });

            await(() -> first.metrics.stuck().size() == 2);
            assertThat(first.metrics.stuck()).isEqualTo(before);
            assertThat(second.metrics.stuck()).as("of the stopped instance").isEmpty();
        });
    }

    private String name(int partition) {
        return CONSUMER + "/" + topic + "/" + partition;
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("in %s", DEADLINE).isLessThan(deadline);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    /** One instance of the application: a context with Spring Boot's Kafka beans, its inbox and one container. */
    private final class Instance {
        private final boolean failing;
        private final RecordingMetrics metrics = new RecordingMetrics();
        private final Set<Integer> applied = ConcurrentHashMap.newKeySet();
        private final Map<Integer, Integer> attempts = new ConcurrentHashMap<>();
        private final InMemoryTransactions transactions = new InMemoryTransactions();
        private final MarkInbox inbox = MarkInbox.builder(CONSUMER, new InMemoryMarkStore(transactions), transactions)
                .metrics(metrics)
                .build();

        private Instance(boolean failing) {
            this.failing = failing;
        }

        private int attempts(int partition) {
            return attempts.getOrDefault(partition, 0);
        }

        /** Runs the scenario while this instance consumes, then stops it. */
        private void run(Runnable scenario) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class,
                            TandemInboxKafkaAutoConfiguration.class, TandemInboxKafkaAutoConfigurationTest.bootKafka()))
                    .withBean(DataSource.class, UnusedDataSource::new)
                    .withBean(Inboxes.class, () -> new OneInbox(inbox))
                    .withPropertyValues(
                            "spring.kafka.bootstrap-servers=" + TandemInboxTestContainer.bootstrapServers(),
                            "spring.kafka.consumer.auto-offset-reset=earliest",
                            "spring.kafka.consumer.properties[heartbeat.interval.ms]=300",   // a rebalance is seen sooner
                            "tandem.inbox.retry.initial-interval=200ms",
                            "tandem.inbox.retry.max-interval=200ms")
                    .run(context -> {
                        ConcurrentMessageListenerContainer<Object, Object> container = container(context);
                        container.start();
                        try {
                            scenario.run();
                        } finally {
                            container.stop();
                        }
                    });
        }

        @SuppressWarnings("unchecked")
        private ConcurrentMessageListenerContainer<Object, Object> container(ApplicationContext context) {
            ConcurrentKafkaListenerContainerFactory<Object, Object> factory = context.getBean(
                    "kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
            ConcurrentMessageListenerContainer<Object, Object> container = factory.createContainer(topic);
            container.getContainerProperties().setGroupId(topic);
            container.getContainerProperties().setMessageListener((MessageListener<Object, Object>) this::on);
            return container;
        }

        private void on(ConsumerRecord<Object, Object> record) {
            attempts.merge(record.partition(), 1, Integer::sum);
            InboxEvent event = InboxEvent.of("orders", 1, "order-" + record.partition(), record.topic(),
                    new Position(record.partition(), record.offset()));
            transactions.run(() -> inbox.apply(event, () -> {
                if (failing) {
                    throw new IllegalStateException("injected failure");
                }
            }));
            applied.add(record.partition());
        }
    }

    private record OneInbox(Inbox inbox) implements Inboxes {
        @Override
        public Inbox named(String consumer) {
            return inbox;
        }

        @Override
        public Inbox named(String consumer, OrderViolationPolicy policy) {
            return inbox;
        }

        @Override
        public void released(String stream, int partition) {
            inbox.released(stream, partition);
        }
    }

    /** The autoconfiguration asks for one; the marks of this test are in memory. */
    private static final class UnusedDataSource extends AbstractDataSource {
        @Override
        public Connection getConnection() {
            throw new UnsupportedOperationException("not used by this test");
        }

        @Override
        public Connection getConnection(String username, String password) {
            return getConnection();
        }
    }
}
