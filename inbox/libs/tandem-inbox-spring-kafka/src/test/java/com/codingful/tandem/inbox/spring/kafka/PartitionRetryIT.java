package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListener;

/**
 * What a failed record holds back while the default error handler waits to retry it (LLD-spring §3.4): its
 * own partition and nothing else, on a real broker and with a single consumer thread for every partition.
 * It uses nothing but Spring Kafka, so the build runs it on Spring Boot 4 as well.
 */
@Tag("integration")
class PartitionRetryIT {

    private static final Duration DEADLINE = Duration.ofSeconds(40);
    /** A pause no scenario waits for: what happens before it ends happens during it. */
    private static final Duration LONG_PAUSE = Duration.ofMinutes(5);
    private static final Duration SOON = Duration.ofSeconds(20);
    private static final int POISONED = 0;
    private static final int HEALTHY = 1;

    private static String bootstrapServers;

    @BeforeAll
    static void broker() {
        bootstrapServers = TandemInboxTestContainer.bootstrapServers();
    }

    @Test
    void GIVEN_one_thread_for_two_partitions_WHEN_an_event_of_one_keeps_failing_THEN_the_other_keeps_moving() throws Exception {
        try (Scenario run = new Scenario(2, LONG_PAUSE)) {
            run.poison("poison");
            run.send(POISONED, "poison", "behind");
            run.start();
            run.await(DEADLINE, () -> run.deliveries("poison") >= 1);

            run.send(HEALTHY, "h1", "h2", "h3");

            run.await(SOON, () -> run.delivered(HEALTHY).size() >= 3);
            assertThat(run.delivered(HEALTHY)).containsExactly("h1", "h2", "h3");
            assertThat(run.delivered(POISONED)).containsExactly("poison");
        }
    }

    @Test
    void GIVEN_an_event_that_fails_WHEN_its_pause_ends_THEN_it_is_retried_before_the_events_behind_it() throws Exception {
        Duration pause = Duration.ofMillis(700);
        try (Scenario run = new Scenario(2, pause)) {
            run.poison("poison");
            run.send(POISONED, "poison", "behind-1", "behind-2");
            run.start();
            run.await(DEADLINE, () -> run.deliveries("poison") >= 3);

            run.heal("poison");

            run.await(DEADLINE, () -> run.delivered(POISONED).contains("behind-2"));
            List<String> order = run.delivered(POISONED);
            int attempts = run.deliveries("poison");
            assertThat(order.subList(0, attempts)).containsOnly("poison");
            assertThat(order.subList(attempts, order.size())).containsExactly("behind-1", "behind-2");
            List<Long> times = run.times.get("poison");
            for (int i = 1; i < times.size(); i++) {
                assertThat(Duration.ofNanos(times.get(i) - times.get(i - 1))).as("pause %d", i).isGreaterThanOrEqualTo(pause);
            }
        }
    }

    @Test
    void GIVEN_two_partitions_each_with_a_failing_event_WHEN_one_is_healed_THEN_it_moves_and_the_other_keeps_retrying() throws Exception {
        try (Scenario run = new Scenario(3, Duration.ofMillis(500))) {
            run.poison("poison-a");
            run.poison("poison-b");
            run.send(0, "poison-a", "behind-a");
            run.send(1, "poison-b", "behind-b");
            run.send(2, "h1");
            run.start();
            run.await(DEADLINE, () -> run.deliveries("poison-a") >= 2 && run.deliveries("poison-b") >= 2
                    && run.delivered(2).contains("h1"));

            run.heal("poison-a");

            run.await(DEADLINE, () -> run.delivered(0).contains("behind-a"));
            int before = run.deliveries("poison-b");
            run.await(DEADLINE, () -> run.deliveries("poison-b") > before + 1);
            assertThat(run.delivered(1)).containsOnly("poison-b");
        }
    }

    @Test
    void GIVEN_two_events_retried_in_quick_succession_WHEN_both_keep_failing_THEN_the_other_partition_keeps_moving() throws Exception {
        // Shorter than the time a read may wait on the broker (fetch.max.wait.ms, 500 ms): each retry would fall
        // due before the healthy partition is read again.
        try (Scenario run = new Scenario(3, Duration.ofMillis(100))) {
            run.poison("poison-a");
            run.poison("poison-b");
            run.send(0, "poison-a");
            run.send(1, "poison-b");
            run.start();
            run.await(DEADLINE, () -> run.deliveries("poison-a") >= 2 && run.deliveries("poison-b") >= 2);

            for (String value : List.of("h1", "h2", "h3")) {
                run.send(2, value);
                run.await(SOON, () -> run.delivered(2).contains(value));
            }

            int before = run.deliveries("poison-a");
            run.await(DEADLINE, () -> run.deliveries("poison-a") > before);
        }
    }

    @Test
    void GIVEN_a_pause_longer_than_the_time_between_polls_WHEN_an_event_fails_THEN_the_consumer_stays_in_its_group() throws Exception {
        try (Scenario run = new Scenario(2, Duration.ofSeconds(9))) {
            run.maxPollInterval = Duration.ofSeconds(4);
            run.poison("poison");
            run.send(POISONED, "poison");
            run.start();

            run.await(DEADLINE, () -> run.deliveries("poison") >= 2);

            assertThat(run.assignments.get()).as("assignments of the group").isEqualTo(1);
        }
    }

    @Test
    void GIVEN_a_partition_waiting_for_its_retry_WHEN_another_consumer_joins_THEN_the_event_is_retried_by_its_owner_in_order() throws Exception {
        try (Scenario run = new Scenario(4, Duration.ofSeconds(2))) {
            for (int partition = 0; partition < 4; partition++) {
                run.poison("poison-" + partition);
                run.send(partition, "poison-" + partition, "behind-" + partition);
            }
            run.start();
            run.await(DEADLINE, () -> run.times.size() == 4);

            run.start();
            run.await(DEADLINE, () -> run.assignments.get() >= 3);
            for (int partition = 0; partition < 4; partition++) {
                run.heal("poison-" + partition);
            }

            for (int partition = 0; partition < 4; partition++) {
                int p = partition;
                run.await(DEADLINE, () -> run.delivered(p).contains("behind-" + p));
                assertThat(run.delivered(p).indexOf("behind-" + p)).isGreaterThan(run.delivered(p).lastIndexOf("poison-" + p));
            }
        }
    }

    @Test
    void GIVEN_a_consumer_the_application_paused_WHEN_a_retry_falls_due_THEN_it_waits_for_the_application_to_resume() throws Exception {
        try (Scenario run = new Scenario(2, Duration.ofSeconds(1))) {
            run.poison("poison");
            run.send(POISONED, "poison");
            ConcurrentMessageListenerContainer<String, String> container = run.start();
            run.await(DEADLINE, () -> run.deliveries("poison") >= 1);

            container.pause();
            run.await(DEADLINE, container::isContainerPaused);
            int paused = run.deliveries("poison");
            Thread.sleep(3000);
            assertThat(run.deliveries("poison")).isEqualTo(paused);

            container.resume();
            run.await(DEADLINE, () -> run.deliveries("poison") > paused);
        }
    }

    @Test
    void GIVEN_a_partition_waiting_for_its_retry_WHEN_the_consumer_is_stopped_THEN_it_stops_at_once() throws Exception {
        try (Scenario run = new Scenario(2, LONG_PAUSE)) {
            run.poison("poison");
            run.send(POISONED, "poison");
            ConcurrentMessageListenerContainer<String, String> container = run.start();
            run.await(DEADLINE, () -> run.deliveries("poison") >= 1);

            long start = System.nanoTime();
            container.stop();

            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void GIVEN_an_event_that_just_failed_WHEN_the_consumer_is_stopped_before_its_partition_waits_THEN_it_stops_at_once() throws Exception {
        try (Scenario run = new Scenario(1, LONG_PAUSE)) {
            CompletableFuture<Duration> stopped = new CompletableFuture<>();
            // The stop takes the container's lock between the failure and the pause of the partition.
            run.beforePause = container -> {
                new Thread(() -> {
                    long start = System.nanoTime();
                    container.stop();
                    stopped.complete(Duration.ofNanos(System.nanoTime() - start));
                }).start();
                while (container.isRunning()) {
                    Thread.onSpinWait();
                }
            };
            run.poison("poison");
            run.send(0, "poison", "behind");
            run.start();

            assertThat(stopped.get(DEADLINE.toSeconds(), TimeUnit.SECONDS)).isLessThan(Duration.ofSeconds(5));
            assertThat(run.delivered(0)).containsExactly("poison");

            // The same container started again is not left with the partition paused.
            run.beforePause = container -> { };
            run.heal("poison");
            run.containers.get(0).start();
            run.await(DEADLINE, () -> run.delivered(0).contains("behind"));
            assertThat(run.delivered(0)).containsExactly("poison", "poison", "behind");
        }
    }

    @Test
    void GIVEN_a_partition_that_cannot_be_paused_WHEN_an_event_fails_THEN_it_is_still_retried_before_the_events_behind_it() throws Exception {
        try (Scenario run = new Scenario(1, Duration.ofMillis(500))) {
            run.beforePause = container -> {
                throw new IllegalStateException("injected: no pause");
            };
            run.poison("poison");
            run.send(0, "poison", "behind");
            run.start();
            run.await(DEADLINE, () -> run.deliveries("poison") >= 3);

            run.heal("poison");

            run.await(DEADLINE, () -> run.delivered(0).contains("behind"));
            assertThat(run.delivered(0).subList(0, run.deliveries("poison"))).containsOnly("poison");
            assertThat(run.times.get("poison").get(1) - run.times.get("poison").get(0))
                    .as("the pause, asleep").isGreaterThanOrEqualTo(Duration.ofMillis(500).toNanos());
        }
    }

    @Test
    void GIVEN_an_event_being_handled_WHEN_the_consumer_is_stopped_and_the_event_then_fails_THEN_it_stops_and_the_event_is_not_lost() throws Exception {
        try (Scenario run = new Scenario(1, LONG_PAUSE)) {
            CountDownLatch finish = new CountDownLatch(1);
            run.holdUntil = finish;
            run.poison("slow");
            run.send(0, "slow", "behind");
            ConcurrentMessageListenerContainer<String, String> container = run.start();
            run.await(DEADLINE, () -> run.deliveries("slow") == 1);

            CompletableFuture<Void> stopped = CompletableFuture.runAsync(container::stop);
            run.await(SOON, () -> !container.isRunning());
            finish.countDown();

            // Neither the pause of five minutes nor the lock the stopping container holds keeps it alive.
            stopped.get(5, TimeUnit.SECONDS);
            assertThat(run.delivered(0)).containsExactly("slow");

            run.heal("slow");
            run.start();
            run.await(DEADLINE, () -> run.delivered(0).contains("behind"));
            assertThat(run.delivered(0)).containsExactly("slow", "slow", "behind");
        }
    }

    /** The autoconfiguration asks for one; the listeners of this test have no effect to store. */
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

    /** A topic, the default error handler with a fixed pause, and what its consumers were handed. */
    private static final class Scenario implements AutoCloseable {
        private final String topic = "partition-retry-" + UUID.randomUUID();
        private final Duration pause;
        private final Set<String> poisoned = ConcurrentHashMap.newKeySet();
        private final Map<Integer, List<String>> delivered = new ConcurrentHashMap<>();
        private final Map<String, List<Long>> times = new ConcurrentHashMap<>();
        private final AtomicInteger assignments = new AtomicInteger();
        private final List<ConcurrentMessageListenerContainer<String, String>> containers = new ArrayList<>();
        private final KafkaProducer<String, String> producer = new KafkaProducer<>(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers), new StringSerializer(), new StringSerializer());
        private Duration maxPollInterval = Duration.ofMinutes(5);
        /** Holds every event in its handler until it opens; open unless a scenario sets one. */
        private volatile CountDownLatch holdUntil = new CountDownLatch(0);
        /** Runs when the error handler asks for the pause of a partition, before the container takes its lock. */
        private volatile Consumer<ConcurrentMessageListenerContainer<String, String>> beforePause = container -> { };

        private Scenario(int partitions, Duration pause) throws Exception {
            this.pause = pause;
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers))) {
                admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
            }
        }

        private void poison(String value) {
            poisoned.add(value);
        }

        private void heal(String value) {
            poisoned.remove(value);
        }

        private void send(int partition, String... values) throws Exception {
            for (String value : values) {
                producer.send(new ProducerRecord<>(topic, partition, value, value)).get();
            }
        }

        /** Starts one more consumer of the group, with one thread. */
        private ConcurrentMessageListenerContainer<String, String> start() {
            ContainerProperties properties = new ContainerProperties(topic);
            properties.setGroupId(topic);
            properties.setMessageListener((MessageListener<String, String>) this::on);
            properties.setConsumerRebalanceListener(new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    assignments.incrementAndGet();
                }
            });
            ConcurrentMessageListenerContainer<String, String> container = new ConcurrentMessageListenerContainer<>(
                    new DefaultKafkaConsumerFactory<>(Map.of(
                            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                            ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) maxPollInterval.toMillis()),
                            new StringDeserializer(), new StringDeserializer()),
                    properties) {
                @Override
                public void pausePartition(TopicPartition partition) {
                    beforePause.accept(this);
                    super.pausePartition(partition);
                }
            };
            container.setCommonErrorHandler(defaultErrorHandler());
            containers.add(container);
            container.start();
            return container;
        }

        private void on(ConsumerRecord<String, String> record) {
            delivered.computeIfAbsent(record.partition(), p -> new CopyOnWriteArrayList<>()).add(record.value());
            times.computeIfAbsent(record.value(), v -> new CopyOnWriteArrayList<>()).add(System.nanoTime());
            try {
                holdUntil.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (poisoned.contains(record.value())) {
                throw new IllegalStateException("injected failure");
            }
        }

        /** The handler the autoconfiguration gives an application that has none. */
        private CommonErrorHandler defaultErrorHandler() {
            CommonErrorHandler[] handler = new CommonErrorHandler[1];
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class, TandemInboxKafkaAutoConfiguration.class))
                    .withBean(DataSource.class, UnusedDataSource::new)
                    .withPropertyValues("tandem.inbox.retry.initial-interval=" + pause.toMillis() + "ms",
                            "tandem.inbox.retry.max-interval=" + pause.toMillis() + "ms")
                    .run(context -> handler[0] = context.getBean(CommonErrorHandler.class));
            return handler[0];
        }

        private List<String> delivered(int partition) {
            return List.copyOf(delivered.getOrDefault(partition, List.of()));
        }

        private int deliveries(String value) {
            return times.getOrDefault(value, List.of()).size();
        }

        private void await(Duration atMost, BooleanSupplier condition) throws InterruptedException {
            long deadline = System.nanoTime() + atMost.toNanos();
            while (!condition.getAsBoolean()) {
                assertThat(System.nanoTime()).as("in %s, delivered so far: %s", atMost, delivered).isLessThan(deadline);
                Thread.sleep(20);
            }
        }

        @Override
        public void close() {
            containers.forEach(ConcurrentMessageListenerContainer::stop);
            producer.close();
        }
    }
}
