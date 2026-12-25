package com.codingful.tandem.benchmark;

import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import com.codingful.tandem.kafka.KafkaRelay;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.utils.Utils;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * {@link BrokerHarness} over three Kafka brokers, so that some partitions can stop while others are served
 * (LLD-benchmark §8.6). Every partition has one replica, on a broker chosen here: with more, a frozen leader would be
 * replaced and the outage would end by itself.
 *
 * <p>{@link #HEALTHY_BROKER} is also the controller and is never frozen, so a fault stops partitions and not the
 * cluster.
 */
public final class KafkaClusterHarness implements BrokerHarness {

    /** The broker that can never be interrupted. */
    public static final int HEALTHY_BROKER = 1;

    /** Which partitions each broker holds, by broker id. */
    private static final Map<Integer, List<Integer>> PARTITIONS_BY_BROKER =
            Map.of(HEALTHY_BROKER, List.of(0), 2, List.of(1, 2, 3, 4), 3, List.of(5, 6, 7));

    private static final int PARTITION_COUNT = PARTITIONS_BY_BROKER.values().stream().mapToInt(List::size).sum();

    private static final String CLUSTER_ID = "4L6g3nShT-eMCtK--X86sw";
    private static final int INTERNAL_PORT = 29092;
    private static final int CONTROLLER_PORT = 29093;

    private final BenchmarkConfig config;
    private final Network network = Network.newNetwork();
    private final Map<Integer, BrokerContainer> brokers = new HashMap<>();
    private final Set<Integer> frozen = ConcurrentHashMap.newKeySet();
    private final List<KafkaRelay> producers = new ArrayList<>();
    private String bootstrapServers;

    KafkaClusterHarness(BenchmarkConfig config) {
        this.config = config;
    }

    /** The partitions {@code broker} leads. */
    public static List<Integer> partitionsOf(int broker) {
        return PARTITIONS_BY_BROKER.get(broker);
    }

    /** How many partitions the topic has, over the three brokers. */
    public static int partitionCount() {
        return PARTITION_COUNT;
    }

    /** The partition the producer picks for an event of {@code aggregateId}: the client's default, by the key's hash. */
    public static int partitionFor(String aggregateId) {
        return Utils.toPositive(Utils.murmur2(aggregateId.getBytes(StandardCharsets.UTF_8))) % PARTITION_COUNT;
    }

    @Override
    public void start() {
        String host = DockerClientFactory.instance().dockerHostIpAddress();
        List<Integer> ports = freePorts(PARTITIONS_BY_BROKER.size());
        for (int id = 1; id <= PARTITIONS_BY_BROKER.size(); id++) {
            brokers.put(id, new BrokerContainer(id, host, ports.get(id - 1), network));
        }
        bootstrapServers = ports.stream().map(port -> host + ':' + port).collect(Collectors.joining(","));
        Startables.deepStart(brokers.values()).join();

        Map<Integer, List<Integer>> placement = new HashMap<>();
        PARTITIONS_BY_BROKER.forEach((broker, partitions) ->
                partitions.forEach(partition -> placement.put(partition, List.of(broker))));
        KafkaBrokerHarness.createTopic(bootstrapServers, new NewTopic(KafkaBrokerHarness.TOPIC, placement));
    }

    @Override
    public OutboxDispatcher newDispatcher(TandemSpanRecorder spanRecorder) {
        KafkaRelay relay = KafkaBrokerHarness.newRelay(bootstrapServers, config, spanRecorder);
        producers.add(relay);
        return relay;
    }

    @Override
    public long deliveryTimeoutMillis() {
        return producers.isEmpty() ? config.deliveryTimeoutMs() : producers.get(0).deliveryTimeoutMs();
    }

    /** {@inheritDoc} The group is not used: this one reads every partition by assignment. */
    @Override
    public EventReceiver newReceiver(String group) {
        return new KafkaEventReceiver(consumerOf(IntStream.range(0, PARTITION_COUNT).boxed().toList()));
    }

    /**
     * A receiver of what is published to {@code partitions} from now on: what an earlier load left in the topic would
     * otherwise be timed as this one's. The brokers holding them must be answering.
     */
    public EventReceiver newReceiverFromNow(List<Integer> partitions) {
        KafkaConsumer<String, byte[]> consumer = consumerOf(partitions);
        consumer.seekToEnd(consumer.assignment());
        // The seek is lazy: asking for the position settles it now rather than at the first poll, after the load began.
        consumer.assignment().forEach(consumer::position);
        return new KafkaEventReceiver(consumer);
    }

    /** Assigned rather than subscribed: without a group, nothing it does waits for a broker it does not read. */
    private KafkaConsumer<String, byte[]> consumerOf(List<Integer> partitions) {
        Map<String, Object> consumerConfig = new HashMap<>();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        KafkaConsumer<String, byte[]> consumer =
                new KafkaConsumer<>(consumerConfig, new StringDeserializer(), new ByteArrayDeserializer());
        consumer.assign(partitions.stream()
                .map(partition -> new TopicPartition(KafkaBrokerHarness.TOPIC, partition)).toList());
        return consumer;
    }

    /** Nothing, for the reason {@link KafkaBrokerHarness} gives: the topic is a log and every scenario has its own ids. */
    @Override
    public void resetBetweenScenarios() {
        // intentionally empty, see the javadoc
    }

    /** Empty: the producer keeps its in-flight batches to itself. */
    @Override
    public OptionalLong inFlightPublishes() {
        return OptionalLong.empty();
    }

    /** @throws UnsupportedOperationException always: here a fault names its broker, {@link #interruptBroker(int)} */
    @Override
    public void interruptBroker() {
        throw new UnsupportedOperationException("a cluster has several brokers; name the one to interrupt");
    }

    /** @throws UnsupportedOperationException always, as {@link #interruptBroker()} */
    @Override
    public void restoreBroker() {
        throw new UnsupportedOperationException("a cluster has several brokers; name the one to restore");
    }

    /**
     * Freezes one broker, which keeps its host port, until {@link #restoreBroker(int)}.
     *
     * @throws IllegalArgumentException if {@code broker} is {@link #HEALTHY_BROKER} or does not exist
     */
    public void interruptBroker(int broker) {
        if (broker == HEALTHY_BROKER || !PARTITIONS_BY_BROKER.containsKey(broker)) {
            throw new IllegalArgumentException("broker cannot be interrupted: " + broker);
        }
        if (frozen.add(broker)) {
            DockerPause.pause(brokers.get(broker).getContainerId());
        }
    }

    /** Undoes {@link #interruptBroker(int)}; does nothing to a broker that is not frozen. */
    public void restoreBroker(int broker) {
        if (frozen.contains(broker)) {
            DockerPause.unpause(brokers.get(broker).getContainerId());
            frozen.remove(broker);
        }
    }

    @Override
    public void close() {
        // Thawed first: a producer waits for its brokers when it closes.
        List.copyOf(frozen).forEach(this::restoreBroker);
        producers.forEach(KafkaRelay::close);
        brokers.values().forEach(GenericContainer::stop);
        network.close();
    }

    /** Ports free now, all different because they are held together until the last is found. */
    private static List<Integer> freePorts(int count) {
        List<ServerSocket> held = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                held.add(new ServerSocket(0));
            }
            return held.stream().map(ServerSocket::getLocalPort).toList();
        } catch (IOException e) {
            throw new UncheckedIOException("finding free ports for the brokers failed", e);
        } finally {
            for (ServerSocket socket : held) {
                try {
                    socket.close();
                } catch (IOException e) {
                    throw new UncheckedIOException("releasing a port failed", e);
                }
            }
        }
    }

    /**
     * One KRaft broker. The port is fixed before the start because a broker must advertise the address its clients
     * reach it at, and Docker assigns a random one only once the container runs.
     */
    private static final class BrokerContainer extends GenericContainer<BrokerContainer> {

        BrokerContainer(int id, String host, int port, Network network) {
            super(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));
            boolean controller = id == HEALTHY_BROKER;
            addFixedExposedPort(port, port);
            withNetwork(network);
            withNetworkAliases(alias(id));
            withEnv("CLUSTER_ID", CLUSTER_ID);
            withEnv("KAFKA_NODE_ID", String.valueOf(id));
            withEnv("KAFKA_PROCESS_ROLES", controller ? "broker,controller" : "broker");
            withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS",
                    HEALTHY_BROKER + "@" + alias(HEALTHY_BROKER) + ':' + CONTROLLER_PORT);
            withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER");
            withEnv("KAFKA_LISTENERS", "INTERNAL://:" + INTERNAL_PORT + ",EXTERNAL://:" + port
                    + (controller ? ",CONTROLLER://:" + CONTROLLER_PORT : ""));
            withEnv("KAFKA_ADVERTISED_LISTENERS",
                    "INTERNAL://" + alias(id) + ':' + INTERNAL_PORT + ",EXTERNAL://" + host + ':' + port);
            withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                    "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT");
            withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL");
            withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
            withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m");
            waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1).withStartupTimeout(Duration.ofMinutes(2)));
        }

        private static String alias(int id) {
            return "kafka-" + id;
        }
    }
}
