package com.codingful.tandem.benchmark;

import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import com.codingful.tandem.kafka.KafkaMessageEncoder;
import com.codingful.tandem.kafka.KafkaRelay;
import com.codingful.tandem.kafka.KafkaRelayConfig;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * {@link BrokerHarness} over a real Kafka broker: the default, and what the archived numbers were
 * measured on (LLD-benchmark §3.1).
 *
 * <p>The producer already defaults to the mandated {@code acks=all} + {@code enable.idempotence=true}:
 * {@link KafkaRelay} hardens any producer config to those values (LLD-kafka §1), so nothing here has
 * to override them to get the production configuration.
 */
@SuppressWarnings({"deprecation", "resource"})  // deprecation: legacy KafkaContainer+withKraft; resource: close() manages the container
final class KafkaBrokerHarness implements BrokerHarness {

    static final String TOPIC = "tandem-benchmark-events";

    /** Enough partitions that the relay's workers are not serialised behind one leader. */
    private static final int TOPIC_PARTITIONS = 16;

    /** What Kafka reads as "every record there is now" in a deletion. */
    private static final long UP_TO_THE_END = -1;

    private final BenchmarkConfig config;
    private final KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1")).withKraft();
    private final List<KafkaRelay> producers = new ArrayList<>();

    KafkaBrokerHarness(BenchmarkConfig config) {
        this.config = config;
    }

    @Override
    public void start() {
        kafka.start();
        createTopic(kafka.getBootstrapServers(), new NewTopic(TOPIC, TOPIC_PARTITIONS, (short) 1));
    }

    @Override
    public OutboxDispatcher newDispatcher(TandemSpanRecorder spanRecorder) {
        KafkaRelay relay = newRelay(kafka.getBootstrapServers(), config, spanRecorder);
        producers.add(relay);
        return relay;
    }

    @Override
    public long deliveryTimeoutMillis() {
        // Read back off a producer rather than returned from the config: the value the relay validates
        // the row lease against is the hardened one, and producerConfig() is the only reason the two
        // agree today.
        return producers.isEmpty() ? config.deliveryTimeoutMs() : producers.get(0).deliveryTimeoutMs();
    }

    @Override
    public EventReceiver newReceiver(String group) {
        return new KafkaEventReceiver(newKafkaConsumer(group));
    }

    /**
     * The raw consumer, for the one caller that needs Kafka's own record (the tracing demo's
     * consumer-side span bridge reads {@code traceparent} off it). Closed by its caller, as
     * {@link #newReceiver} results are.
     */
    KafkaConsumer<String, byte[]> newKafkaConsumer(String group) {
        Map<String, Object> consumerConfig = new HashMap<>();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(consumerConfig, new StringDeserializer(), new ByteArrayDeserializer());
        consumer.subscribe(List.of(TOPIC));
        return consumer;
    }

    /**
     * Deletes what the topic holds. Each scenario reads it from the beginning, so the events of the previous ones would
     * be received again and timed as its own: harmless for correctness, since every scenario has its own aggregate ids,
     * but not for the latency of one that publishes a few events (S10).
     */
    @Override
    public void resetBetweenScenarios() {
        Map<TopicPartition, RecordsToDelete> everything = new HashMap<>();
        for (int partition = 0; partition < TOPIC_PARTITIONS; partition++) {
            everything.put(new TopicPartition(TOPIC, partition), RecordsToDelete.beforeOffset(UP_TO_THE_END));
        }
        administer(kafka.getBootstrapServers(), "emptying", admin -> admin.deleteRecords(everything).all());
    }

    /** Empty: the producer keeps its in-flight batches to itself. */
    @Override
    public OptionalLong inFlightPublishes() {
        return OptionalLong.empty();
    }

    @Override
    public void interruptBroker() {
        DockerPause.pause(kafka.getContainerId());
    }

    @Override
    public void restoreBroker() {
        DockerPause.unpause(kafka.getContainerId());
    }

    @Override
    public void close() {
        for (KafkaRelay producer : producers) {
            producer.close();
        }
        kafka.stop();
    }

    /** A dispatcher publishing to {@link #TOPIC}, for this harness and the cluster one alike. */
    static KafkaRelay newRelay(String bootstrapServers, BenchmarkConfig config, TandemSpanRecorder spanRecorder) {
        return KafkaRelay.builder(producerConfig(bootstrapServers, config),
                        KafkaMessageEncoder.cloudEvents(record -> TOPIC, KafkaRelayConfig.of("/tandem/benchmark")))
                .spanRecorder(spanRecorder)
                .build();
    }

    private static Map<String, Object> producerConfig(String bootstrapServers, BenchmarkConfig config) {
        Map<String, Object> producerConfig = new HashMap<>();
        producerConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerConfig.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) config.deliveryTimeoutMs());
        // Kafka requires delivery.timeout.ms >= linger.ms + request.timeout.ms; request.timeout.ms
        // defaults to 30s, so a smaller deliveryTimeoutMs (the smoke config) must shrink it too.
        producerConfig.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) Math.min(30_000, config.deliveryTimeoutMs()));
        // Shrinks with the delivery timeout as the row lease does, so a short lease still covers a whole send.
        producerConfig.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, Math.min(10_000, config.deliveryTimeoutMs()));
        return producerConfig;
    }

    /** Creates {@code topic} on the cluster at {@code bootstrapServers}, waiting for it. */
    static void createTopic(String bootstrapServers, NewTopic topic) {
        administer(bootstrapServers, "creating", admin -> admin.createTopics(List.of(topic)).all());
    }

    private static void administer(String bootstrapServers, String doing, Function<Admin, KafkaFuture<Void>> work) {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            work.apply(admin).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted " + doing + " the benchmark topic", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(doing + " the benchmark topic failed", e);
        }
    }
}
