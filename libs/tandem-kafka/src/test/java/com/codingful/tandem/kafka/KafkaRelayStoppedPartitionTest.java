package com.codingful.tandem.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.port.StoppedDestination;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What the relay is told about a partition that stops answering (LLD-kafka §2.1): when it counts as stopped, for how
 * long, and what must never count.
 */
class KafkaRelayStoppedPartitionTest {

    private static final String TOPIC = "orders";
    private static final int PARTITIONS = 4;
    private static final int STOPPED = 1;
    private static final int HEALTHY = 2;
    private static final Duration ONE_SECOND = Duration.ofSeconds(1);
    private static final TimeoutException NOT_DELIVERED = new TimeoutException("the broker did not answer in time");

    private final AtomicLong nanos = new AtomicLong(5_000);
    private final HeldProducer producer = new HeldProducer(PARTITIONS);
    private long nextId = 1;

    /** A producer that takes every send and leaves it without an outcome until the test gives one. */
    private static class HeldProducer extends MockProducer<String, byte[]> {
        private record Held(TopicPartition partition, Callback callback) {
        }

        private final List<Held> held = new ArrayList<>();
        private int partitions;
        int partitionCountReads;

        HeldProducer(int partitions) {
            super(cluster(partitions), true, new StringSerializer(), new ByteArraySerializer());
            this.partitions = partitions;
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record, Callback callback) {
            int partition = record.partition() != null ? record.partition() : partitionOf(record.key(), partitions);
            held.add(new Held(new TopicPartition(record.topic(), partition), callback));
            return new CompletableFuture<>();
        }

        @Override
        public List<PartitionInfo> partitionsFor(String topic) {
            partitionCountReads++;
            return cluster(partitions).partitionsForTopic(topic);
        }

        void acknowledgeOldest() {
            Held oldest = held.remove(0);
            oldest.callback().onCompletion(new RecordMetadata(oldest.partition(), 0, 0, 0, 0, 0), null);
        }

        void failOldest(RuntimeException failure) {
            held.remove(0).callback().onCompletion(null, failure);
        }
    }

    private static Cluster cluster(int partitions) {
        Node node = new Node(0, "localhost", 9092);
        Node[] replicas = {node};
        return new Cluster("test", List.of(node), IntStream.range(0, partitions)
                .mapToObj(p -> new PartitionInfo(TOPIC, p, node, replicas, replicas)).toList(), Set.of(), Set.of());
    }

    /** Where Kafka's own client puts {@code key}, asked to it rather than computed here. */
    private static int partitionOf(String key, int partitions) {
        try (MockProducer<String, byte[]> kafka = new MockProducer<>(cluster(partitions), true, new StringSerializer(),
                new ByteArraySerializer())) {
            return kafka.send(new ProducerRecord<>(TOPIC, key, new byte[0])).get().partition();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static final KafkaMessageEncoder BY_KEY =
            record -> new ProducerRecord<>(TOPIC, record.aggregateId().value(), new byte[0]);

    private KafkaRelay relay(KafkaMessageEncoder encoder, boolean partitionsByKey) {
        return new KafkaRelay(producer, encoder, new DefaultErrorClassifier(), 30_000, TandemSpanRecorder.NOOP,
                partitionsByKey, nanos::get);
    }

    private KafkaRelay relay() {
        return relay(BY_KEY, true);
    }

    /** An event of an aggregate Kafka puts on {@code partition}; a different aggregate at each call. */
    private OutboxRecord eventFor(int partition) {
        long id = nextId++;
        for (int i = 0; ; i++) {
            String aggregateId = "order-" + id + "-" + i;
            if (partitionOf(aggregateId, PARTITIONS) == partition) {
                return OutboxRecord.builder().id(id).createdAt(Instant.EPOCH)
                        .message(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").unsequenced()
                                .payload(new byte[0]).build())
                        .build();
            }
        }
    }

    private static final String STOPPED_NAME = TOPIC + "-" + STOPPED;

    private static StoppedDestination stoppedFor(Duration duration) {
        return StoppedDestination.of(STOPPED_NAME, duration);
    }

    private void pass(Duration time) {
        nanos.addAndGet(time.toNanos());
    }

    /** Leaves the partition with its first send failed by a broker that did not answer, and none waiting. */
    private void failOnce(KafkaRelay relay, Duration after) {
        relay.dispatch(eventFor(STOPPED));
        pass(after);
        producer.failOldest(NOT_DELIVERED);
    }

    @Test
    void GIVEN_a_send_unanswered_for_more_than_a_second_WHEN_the_relay_asks_THEN_only_that_partition_has_stopped() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));

        pass(ONE_SECOND);
        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();

        pass(Duration.ofSeconds(4));
        assertThat(relay.stopped(eventFor(STOPPED))).contains(stoppedFor(Duration.ofSeconds(5)));
        assertThat(relay.stopped(eventFor(HEALTHY))).isEmpty();
    }

    @Test
    void GIVEN_nothing_was_ever_sent_WHEN_the_relay_asks_THEN_no_partition_has_stopped() {
        KafkaRelay relay = relay();
        pass(Duration.ofMinutes(1));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
        assertThat(producer.partitionCountReads).isZero();
    }

    @Test
    void GIVEN_a_slow_partition_that_keeps_acknowledging_WHEN_sends_always_wait_on_it_THEN_it_has_not_stopped() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        for (int i = 0; i < 10; i++) {
            relay.dispatch(eventFor(STOPPED));
            pass(Duration.ofMillis(900));
            producer.acknowledgeOldest();
            assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
        }
    }

    @Test
    void GIVEN_a_partition_idle_for_a_long_time_WHEN_a_new_send_has_just_gone_out_THEN_it_has_not_stopped() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        producer.acknowledgeOldest();
        pass(Duration.ofHours(1));

        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofMillis(500));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
    }

    @Test
    void GIVEN_the_sends_of_a_stopped_partition_have_failed_WHEN_the_next_rows_come_THEN_one_goes_out_and_the_others_wait() {
        KafkaRelay relay = relay();
        failOnce(relay, Duration.ofSeconds(30));

        OutboxRecord probe = eventFor(STOPPED);
        assertThat(relay.stopped(probe)).isEmpty();
        relay.dispatch(probe);

        assertThat(relay.stopped(eventFor(STOPPED))).isPresent();
        assertThat(relay.stopped(eventFor(HEALTHY))).isEmpty();
    }

    @Test
    void GIVEN_a_probe_WHEN_it_is_less_than_a_second_old_THEN_the_stop_is_reported_as_one_second_and_then_whole() {
        KafkaRelay relay = relay();
        failOnce(relay, Duration.ofSeconds(30));
        relay.dispatch(eventFor(STOPPED));

        pass(Duration.ofMillis(999));
        assertThat(relay.stopped(eventFor(STOPPED))).contains(stoppedFor(ONE_SECOND));

        pass(Duration.ofMillis(1));
        assertThat(relay.stopped(eventFor(STOPPED))).contains(stoppedFor(Duration.ofSeconds(31)));
    }

    @Test
    void GIVEN_a_probe_that_fails_as_well_WHEN_the_next_one_goes_out_THEN_the_stop_still_counts_from_its_beginning() {
        KafkaRelay relay = relay();
        failOnce(relay, Duration.ofSeconds(30));
        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(30));
        producer.failOldest(NOT_DELIVERED);

        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(2));

        assertThat(relay.stopped(eventFor(STOPPED))).contains(stoppedFor(Duration.ofSeconds(62)));
    }

    @Test
    void GIVEN_a_stopped_partition_WHEN_it_acknowledges_the_probe_THEN_its_rows_go_out_at_once() {
        KafkaRelay relay = relay();
        failOnce(relay, Duration.ofSeconds(30));
        relay.dispatch(eventFor(STOPPED));
        relay.dispatch(eventFor(STOPPED));

        producer.acknowledgeOldest();

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
    }

    @Test
    void GIVEN_the_first_of_several_waiting_sends_fails_WHEN_the_relay_asks_THEN_the_whole_stop_is_reported() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(30));
        producer.failOldest(NOT_DELIVERED);

        assertThat(relay.stopped(eventFor(STOPPED))).contains(stoppedFor(Duration.ofSeconds(30)));
    }

    @Test
    void GIVEN_an_event_the_broker_rejects_for_good_WHEN_the_relay_asks_THEN_its_partition_has_not_stopped() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        relay.dispatch(eventFor(STOPPED));
        producer.failOldest(new RecordTooLargeException("too large for the topic"));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
    }

    @Test
    void GIVEN_a_silent_partition_WHEN_its_only_waiting_event_is_rejected_for_good_THEN_the_next_rows_go_out() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(5));
        assertThat(relay.stopped(eventFor(STOPPED))).isPresent();

        producer.failOldest(new RecordTooLargeException("too large for the topic"));
        relay.dispatch(eventFor(STOPPED));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void GIVEN_a_send_refused_because_the_shared_buffer_is_full_WHEN_the_relay_asks_THEN_its_partition_has_not_stopped(
            boolean throughTheCallback) {
        // The real producer reports a full buffer through the callback, before send() returns; others throw it.
        BufferExhaustedException full = new BufferExhaustedException("no room for the event");
        HeldProducer refusing = new HeldProducer(PARTITIONS) {
            private boolean refuse;

            @Override
            public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record, Callback callback) {
                if (!refuse) {
                    refuse = true;
                    return super.send(record, callback);   // so the topic's partitions are known
                }
                if (!throughTheCallback) {
                    throw full;
                }
                callback.onCompletion(null, full);
                return CompletableFuture.failedFuture(full);
            }
        };
        KafkaRelay relay = new KafkaRelay(refusing, BY_KEY, new DefaultErrorClassifier(), 30_000,
                TandemSpanRecorder.NOOP, true, nanos::get);
        relay.dispatch(eventFor(STOPPED));
        refusing.acknowledgeOldest();

        assertThat(relay.dispatch(eventFor(HEALTHY))).isCompletedExceptionally();
        assertThat(relay.dispatch(eventFor(HEALTHY))).isCompletedExceptionally();
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(eventFor(HEALTHY))).isEmpty();
    }

    @Test
    void GIVEN_a_producer_with_no_metadata_WHEN_it_refuses_a_send_THEN_the_partition_count_is_not_asked_for() {
        HeldProducer refusing = new HeldProducer(PARTITIONS) {
            @Override
            public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record, Callback callback) {
                callback.onCompletion(new RecordMetadata(new TopicPartition(TOPIC, -1), -1, -1, -1, -1, -1),
                        new TimeoutException("Topic orders not present in metadata"));
                return new CompletableFuture<>();
            }
        };
        KafkaRelay relay = new KafkaRelay(refusing, BY_KEY, new DefaultErrorClassifier(), 30_000);

        relay.dispatch(eventFor(STOPPED));

        assertThat(refusing.partitionCountReads).isZero();
    }

    @Test
    void GIVEN_many_events_on_one_topic_WHEN_they_are_sent_and_asked_about_THEN_the_partition_count_is_read_once() {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        relay.dispatch(eventFor(HEALTHY));
        pass(Duration.ofSeconds(5));
        relay.stopped(eventFor(STOPPED));

        assertThat(producer.partitionCountReads).isEqualTo(1);
    }

    @Test
    void GIVEN_an_event_for_a_topic_never_sent_to_WHEN_another_topic_has_a_stopped_partition_THEN_it_goes_out() {
        KafkaRelay relay = relay(record -> new ProducerRecord<>(record.aggregateType(), record.aggregateId().value(),
                new byte[0]), true);
        relay.dispatch(ofType(TOPIC));
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(ofType(TOPIC))).isPresent();
        assertThat(relay.stopped(ofType("invoices"))).isEmpty();
        assertThat(producer.partitionCountReads).isEqualTo(1);
    }

    private static OutboxRecord ofType(String aggregateType) {
        return OutboxRecord.builder().id(1).createdAt(Instant.EPOCH)
                .message(OutboxMessage.builder().aggregateId("same-key").aggregateType(aggregateType).unsequenced()
                        .payload(new byte[0]).build())
                .build();
    }

    @Test
    void GIVEN_the_partition_count_cannot_be_read_WHEN_an_event_is_sent_THEN_it_is_delivered_and_nothing_is_held_back() {
        HeldProducer unreadable = new HeldProducer(PARTITIONS) {
            @Override
            public List<PartitionInfo> partitionsFor(String topic) {
                throw new TimeoutException("no metadata");
            }
        };
        KafkaRelay relay = new KafkaRelay(unreadable, BY_KEY, new DefaultErrorClassifier(), 30_000,
                TandemSpanRecorder.NOOP, true, nanos::get);
        CompletableFuture<Void> ack = relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
        unreadable.acknowledgeOldest();
        assertThat(ack).isCompleted();
    }

    @Test
    void GIVEN_a_partitioner_of_the_application_s_own_WHEN_a_partition_goes_silent_THEN_nothing_is_held_back() {
        KafkaRelay relay = relay(BY_KEY, false);
        relay.dispatch(eventFor(STOPPED));
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(eventFor(STOPPED))).isEmpty();
        assertThat(producer.partitionCountReads).isZero();
    }

    @Test
    void GIVEN_a_format_that_names_the_partition_WHEN_that_partition_goes_silent_THEN_its_rows_wait_whatever_the_partitioner() {
        KafkaMessageEncoder naming = record -> new ProducerRecord<>(TOPIC, (int) (record.id() % 2), "one-key", new byte[0]);
        KafkaRelay relay = relay(naming, false);
        OutboxRecord odd = eventFor(STOPPED);
        OutboxRecord even = eventFor(STOPPED);
        relay.dispatch(odd);
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(odd)).isPresent();
        assertThat(relay.stopped(even)).isEmpty();
    }

    @Test
    void GIVEN_a_partition_has_stopped_WHEN_an_event_has_no_key_or_cannot_be_encoded_THEN_it_goes_out_and_reports_its_own_outcome() {
        OutboxRecord keyless = eventFor(STOPPED);
        OutboxRecord broken = eventFor(STOPPED);
        KafkaRelay relay = relay(record -> {
            if (record.id() == broken.id()) {
                throw new IllegalStateException("not encodable");
            }
            return new ProducerRecord<>(TOPIC, record.id() == keyless.id() ? null : record.aggregateId().value(),
                    new byte[0]);
        }, true);
        OutboxRecord silent = eventFor(STOPPED);
        relay.dispatch(silent);
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(silent)).isPresent();
        assertThat(relay.stopped(keyless)).isEmpty();
        assertThat(relay.stopped(broken)).isEmpty();
    }

    @Test
    void GIVEN_a_topic_that_was_given_more_partitions_WHEN_acks_come_from_them_THEN_rows_are_judged_by_their_new_partition() {
        int grown = 7;
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(STOPPED));
        producer.acknowledgeOldest();
        producer.partitions = grown;
        OutboxRecord moved = eventMovedBy(grown, 0);
        relay.dispatch(moved);
        producer.acknowledgeOldest();

        relay.dispatch(moved);
        pass(Duration.ofSeconds(5));

        assertThat(relay.stopped(moved)).isPresent();
        assertThat(relay.stopped(eventMovedBy(grown, 1)))
                .as("It shared the old partition of the silent one, and is on another one now").isEmpty();
        assertThat(producer.partitionCountReads).isEqualTo(2);
    }

    /** An event on {@link #STOPPED} before the topic grew, and after it on one of two partitions chosen by {@code which}. */
    private OutboxRecord eventMovedBy(int grown, int which) {
        while (true) {
            OutboxRecord event = eventFor(STOPPED);
            if (partitionOf(event.aggregateId().value(), grown) == (which == 0 ? 5 : 6)) {
                return event;
            }
        }
    }

    @Test
    void GIVEN_a_stopped_partition_WHEN_its_probe_fails_THEN_its_rows_keep_waiting_until_it_acknowledges_one() {
        KafkaRelay relay = relay();
        failOnce(relay, Duration.ofSeconds(30));
        OutboxRecord probe = eventFor(STOPPED);
        assertThat(relay.stopped(probe)).as("The next row goes out as the probe").isEmpty();
        assertThat(relay.isStopped(STOPPED_NAME)).as("Nothing has answered yet").isTrue();

        relay.dispatch(probe);
        assertThat(relay.isStopped(STOPPED_NAME)).isTrue();
        producer.failOldest(NOT_DELIVERED);
        assertThat(relay.isStopped(STOPPED_NAME)).isTrue();

        relay.dispatch(eventFor(STOPPED));
        producer.acknowledgeOldest();
        assertThat(relay.isStopped(STOPPED_NAME)).isFalse();
    }

    @Test
    void GIVEN_a_topic_whose_name_contains_dashes_WHEN_one_of_its_partitions_stops_THEN_it_is_told_from_the_others_until_it_answers() {
        String dashed = "eu-orders-2";
        KafkaRelay relay = relay(record -> new ProducerRecord<>(dashed, (int) (record.id() % 2), "one-key", new byte[0]),
                false);
        OutboxRecord even = eventOn(2);
        OutboxRecord odd = eventOn(3);
        relay.dispatch(even);
        relay.dispatch(odd);
        producer.acknowledgeOldest();
        pass(Duration.ofSeconds(5));

        String name = relay.stopped(odd).orElseThrow().name();
        assertThat(name).isEqualTo("eu-orders-2-1");
        assertThat(relay.isStopped(name)).isTrue();
        assertThat(relay.isStopped("eu-orders-2-0")).isFalse();

        producer.acknowledgeOldest();
        assertThat(relay.isStopped(name)).isFalse();
    }

    private static OutboxRecord eventOn(long id) {
        return OutboxRecord.builder().id(id).createdAt(Instant.EPOCH)
                .message(OutboxMessage.builder().aggregateId("order-" + id).aggregateType("Order").unsequenced()
                        .payload(new byte[0]).build())
                .build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders", "orders-", "orders-one", "-", "", "orders-99999999999", "orders-3", "invoices-2"})
    void GIVEN_a_name_that_is_no_partition_the_relay_has_sent_to_WHEN_it_is_asked_about_THEN_it_counts_as_stopped(
            String name) {
        KafkaRelay relay = relay();
        relay.dispatch(eventFor(HEALTHY));
        producer.acknowledgeOldest();

        assertThat(relay.isStopped(name)).isTrue();
        assertThat(relay.isStopped(name)).as("Asking does not make it known").isTrue();
        assertThat(relay.isStopped(TOPIC + "-" + HEALTHY)).isFalse();
    }

    @Test
    void GIVEN_producer_settings_WHEN_they_replace_the_key_s_rule_THEN_the_relay_knows_it_cannot_tell_the_partition() {
        assertThat(KafkaProducerConfig.partitionsByKey(Map.of())).isTrue();
        assertThat(KafkaProducerConfig.partitionsByKey(
                Map.of(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG, "false"))).isTrue();
        assertThat(KafkaProducerConfig.partitionsByKey(
                Map.of(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG, true))).isFalse();
        assertThat(KafkaProducerConfig.partitionsByKey(
                Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, "com.acme.ByRegion"))).isFalse();
    }
}
