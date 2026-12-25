package com.codingful.tandem.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Tag("integration")
@SuppressWarnings({"deprecation", "resource"})  // deprecation: legacy KafkaContainer+withKraft; resource: JUnit @BeforeAll/@AfterAll lifecycle
class KafkaRelayIT {

    // Confluent cp-kafka in KRaft mode (no ZooKeeper) — a reliable single-node broker for the binding test.
    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1")).withKraft();

    private static final String SPAN_TOPIC = "order-span-topic";

    private static final OutboxRecord ORDER_PLACED = OutboxRecord.builder()
            .id(99)
            .message(OutboxMessage.builder()
                    .aggregateId("order-7").aggregateType("Order").type("com.acme.order.placed").seq(3)
                    .payload("{\"amount\":42}".getBytes(StandardCharsets.UTF_8))
                    .contentType("application/json").header("correlation-id", "corr-1").build())
            .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
            .build();

    @BeforeAll
    static void startKafka() {
        KAFKA.start();
    }

    @AfterAll
    static void stopKafka() {
        KAFKA.stop();
    }

    @Test
    void GIVEN_a_record_WHEN_dispatched_to_a_real_broker_THEN_the_cloudevent_lands_on_the_topic_in_binary_form()
            throws Exception {
        String topic = "order-topic";
        OutboxRecord record = ORDER_PLACED;

        try (KafkaConsumer<String, byte[]> consumer = consumer();
             KafkaRelay relay = new KafkaRelay(producerConfig(), TopicRouter.kebabWithSuffix("-topic"),
                     KafkaRelayConfig.of("/tandem/orders"))) {
            consumer.subscribe(List.of(topic));
            consumer.poll(Duration.ofMillis(200));   // join the group before producing

            relay.dispatch(record).get(Duration.ofSeconds(10).toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);

            ConsumerRecord<String, byte[]> consumed = pollOne(consumer);
            assertThat(consumed.key()).isEqualTo("order-7");
            assertThat(new String(consumed.value(), StandardCharsets.UTF_8)).isEqualTo("{\"amount\":42}");
            assertThat(header(consumed, "ce_id")).isEqualTo("99");
            assertThat(header(consumed, "ce_source")).isEqualTo("/tandem/orders");
            assertThat(header(consumed, "ce_type")).isEqualTo("com.acme.order.placed");
            assertThat(header(consumed, "ce_subject")).isEqualTo("order-7");
            assertThat(header(consumed, CloudEventsHeaders.CE_SEQ)).isEqualTo("3");
            assertThat(header(consumed, CloudEventsHeaders.CE_PARTITION_KEY)).isEqualTo("order-7");
            assertThat(header(consumed, TandemHeaders.CONTENT_TYPE)).isEqualTo("application/json");
            assertThat(header(consumed, "correlation-id")).isEqualTo("corr-1");
        }
    }

    @Test
    void GIVEN_a_relay_built_with_a_span_recorder_WHEN_a_record_is_published_THEN_its_publish_span_is_recorded()
            throws Exception {
        RecordingSpanRecorder spanRecorder = new RecordingSpanRecorder();
        // A topic of its own: the envelope test reads the first record of order-topic, which must be the
        // one it published itself.
        TopicRouter spanTopic = record -> SPAN_TOPIC;

        try (KafkaRelay relay = KafkaRelay.builder(producerConfig(), KafkaMessageEncoder.cloudEvents(
                        spanTopic, KafkaRelayConfig.of("/tandem/orders")))
                .spanRecorder(spanRecorder)
                .build()) {
            relay.dispatch(ORDER_PLACED).get(Duration.ofSeconds(10).toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        }

        assertThat(spanRecorder.started).singleElement()
                .satisfies(span -> assertThat(span.topic()).isEqualTo(SPAN_TOPIC));
        assertThat(spanRecorder.spans).singleElement()
                .satisfies(span -> assertThat(span.succeeded).isTrue());
    }

    @Test
    void GIVEN_a_broker_that_stops_answering_WHEN_its_silence_fills_the_producer_s_buffer_THEN_only_the_partition_with_accepted_sends_has_stopped()
            throws Exception {
        String topic = "two-partitions";
        try (Admin admin = Admin.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get();
        }
        Map<String, Object> config = producerConfig();
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 100_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 200);
        byte[] large = new byte[30_000];
        KafkaMessageEncoder toItsPartition = record -> new ProducerRecord<>(topic,
                record.aggregateType().equals("Accepted") ? 0 : 1, record.aggregateId().value(), large);

        try (KafkaRelay relay = KafkaRelay.builder(config, toItsPartition).build()) {
            relay.dispatch(ofType("Accepted")).get(10, TimeUnit.SECONDS);
            relay.dispatch(ofType("Refused")).get(10, TimeUnit.SECONDS);

            CompletableFuture<Void> last;
            List<CompletableFuture<Void>> waiting = new ArrayList<>();
            KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
            try {
                do {
                    last = relay.dispatch(ofType("Accepted"));
                    waiting.add(last);
                } while (!last.isDone());   // the buffer is full: this one was refused
                waiting.remove(last);
                assertThat(relay.dispatch(ofType("Refused"))).isCompletedExceptionally();
                Thread.sleep(1_500);

                assertThat(relay.stopped(ofType("Accepted"))).hasValueSatisfying(
                        stopped -> assertThat(stopped.duration()).isGreaterThan(Duration.ofSeconds(1)));
                assertThat(relay.isStopped(topic + "-0")).isTrue();
                assertThat(relay.stopped(ofType("Refused"))).isEmpty();
            } finally {
                KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
            }
            for (CompletableFuture<Void> ack : waiting) {
                ack.get(30, TimeUnit.SECONDS);
            }
            assertThat(waiting).isNotEmpty();
            assertThat(relay.stopped(ofType("Accepted"))).isEmpty();
            assertThat(relay.isStopped(topic + "-0")).isFalse();
        }
    }

    @Test
    void GIVEN_a_topic_with_several_partitions_WHEN_the_broker_goes_silent_on_one_event_THEN_exactly_the_events_kafka_would_put_beside_it_wait()
            throws Exception {
        String topic = "five-partitions";
        try (Admin admin = Admin.create(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 5, (short) 1))).all().get();
        }
        Map<String, Integer> partitionByKey = new HashMap<>();
        try (KafkaProducer<String, byte[]> kafka = new KafkaProducer<>(producerConfig(), new StringSerializer(),
                new ByteArraySerializer())) {
            for (int i = 0; i < 40; i++) {
                String key = "ordine-è-" + i;
                partitionByKey.put(key, kafka.send(new ProducerRecord<>(topic, key, new byte[0])).get().partition());
            }
        }
        assertThat(partitionByKey.values()).contains(0, 1, 2, 3, 4);

        try (KafkaRelay relay = new KafkaRelay(producerConfig(), record -> topic, KafkaRelayConfig.of("/tandem/orders"))) {
            relay.dispatch(ofAggregate("ordine-è-0")).get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> waiting;
            KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
            try {
                waiting = relay.dispatch(ofAggregate("ordine-è-0"));
                Thread.sleep(1_500);

                int silent = partitionByKey.get("ordine-è-0");
                assertThat(partitionByKey).allSatisfy((key, partition) ->
                        assertThat(relay.stopped(ofAggregate(key)).isPresent()).isEqualTo(partition == silent));
            } finally {
                KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
            }
            waiting.get(30, TimeUnit.SECONDS);
        }
    }

    private static OutboxRecord ofType(String aggregateType) {
        return record("order-1", aggregateType);
    }

    private static OutboxRecord ofAggregate(String aggregateId) {
        return record(aggregateId, "Order");
    }

    private static OutboxRecord record(String aggregateId, String aggregateType) {
        return OutboxRecord.builder().id(1).createdAt(Instant.EPOCH)
                .message(OutboxMessage.builder().aggregateId(aggregateId).aggregateType(aggregateType).unsequenced()
                        .payload("{}".getBytes(StandardCharsets.UTF_8)).build())
                .build();
    }

    private static Map<String, Object> producerConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        return config;
    }

    private static KafkaConsumer<String, byte[]> consumer() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "tandem-it-" + System.nanoTime());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private static ConsumerRecord<String, byte[]> pollOne(KafkaConsumer<String, byte[]> consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }
        throw new AssertionError("no record arrived on the topic within the timeout");
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
