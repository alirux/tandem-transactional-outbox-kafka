package com.codingful.tandem.inbox.sample.orders;

import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.BucketSource;
import com.codingful.tandem.jdbc.JdbcOutboxStore;
import com.codingful.tandem.jdbc.RelayConfig;
import com.codingful.tandem.jdbc.WorkerPool;
import com.codingful.tandem.kafka.KafkaMessageEncoder;
import com.codingful.tandem.kafka.KafkaRelay;
import com.codingful.tandem.kafka.KafkaRelayConfig;
import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.ProducerConfig;

/**
 * <b>[TANDEM]</b> The relay of the orders service: Tandem's engine that reads the outbox and publishes
 * each event to Kafka as a CloudEvent, keyed by the order. The application configures and starts it, and
 * never calls inside it.
 *
 * <p>The example runs it in the same process as the service, which is the simplest way to deploy it;
 * Tandem's guide shows the others (a relay of its own, Spring).
 */
public final class OrdersRelay implements AutoCloseable {

    private final KafkaRelay dispatcher;
    private final WorkerPool pool;

    private OrdersRelay(KafkaRelay dispatcher, WorkerPool pool) {
        this.dispatcher = dispatcher;
        this.pool = pool;
    }

    /**
     * Starts the relay.
     *
     * @param dataSource       the orders database, where the outbox is
     * @param bootstrapServers the Kafka cluster to publish to
     * @param topic            the topic every event goes to
     * @return the running relay, to close when the service stops
     */
    public static OrdersRelay start(DataSource dataSource, String bootstrapServers, String topic) {
        RelayConfig config = RelayConfig.builder()
                .bucketCount(OrderService.BUCKETS)   // the same value the writers use
                .workersPerInstance(2)
                .pollInterval(Duration.ofMillis(50))
                .build();
        BucketCountGuard.check(dataSource, config.bucketCount());
        // ce_source of every event: the producer's identity, part of the mark's key on the consumer side.
        KafkaMessageEncoder encoder = KafkaMessageEncoder.cloudEvents(record -> topic, KafkaRelayConfig.of("/orders"));
        KafkaRelay dispatcher = KafkaRelay.builder(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers), encoder)
                .build();
        WorkerPool pool = WorkerPool.builder(new JdbcOutboxStore(dataSource, config.maxAttempts()), dispatcher, config)
                .bucketSource(BucketSource.forCoordination(config, dataSource))
                .build();
        pool.start();
        return new OrdersRelay(dispatcher, pool);
    }

    @Override
    public void close() {
        pool.stop();
        dispatcher.close();
    }
}
