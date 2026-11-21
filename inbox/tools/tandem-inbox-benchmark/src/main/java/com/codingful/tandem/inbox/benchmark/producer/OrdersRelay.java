package com.codingful.tandem.inbox.benchmark.producer;

import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.BucketSource;
import com.codingful.tandem.jdbc.JdbcOutboxStore;
import com.codingful.tandem.jdbc.RelayConfig;
import com.codingful.tandem.jdbc.WorkerPool;
import com.codingful.tandem.kafka.KafkaMessageEncoder;
import com.codingful.tandem.kafka.KafkaRelay;
import com.codingful.tandem.kafka.KafkaRelayConfig;
import com.codingful.tandem.tracing.otel.OtelTandemSpanRecorder;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.producer.ProducerConfig;

/**
 * <b>[PRODUCER]</b> Tandem's relay of the end to end scenarios: {@code WorkerPool} and {@code KafkaRelay},
 * in the process of the benchmark. The leases are short so that a failover ({@code E2}) is taken over in
 * seconds; the poll interval is the example's 50 milliseconds.
 */
public final class OrdersRelay implements AutoCloseable {

    /** The {@code ce_source} of every event: the producer's identity, part of the mark's key. */
    public static final String SOURCE = "/orders";

    private final KafkaRelay dispatcher;
    private final WorkerPool pool;

    private OrdersRelay(KafkaRelay dispatcher, WorkerPool pool) {
        this.dispatcher = dispatcher;
        this.pool = pool;
    }

    /**
     * Starts a relay.
     *
     * @param dataSource       the orders database, where the outbox is
     * @param bootstrapServers the Kafka cluster
     * @param topic            the topic every event goes to
     * @param telemetry        the OpenTelemetry of the relay's publish spans, or {@code null}
     * @return the running relay
     */
    public static OrdersRelay start(DataSource dataSource, String bootstrapServers, String topic,
                                    OpenTelemetry telemetry) {
        RelayConfig config = RelayConfig.builder()
                .bucketCount(OrdersService.BUCKETS)
                .workersPerInstance(2)
                .pollInterval(Duration.ofMillis(50))
                .bucketLease(Duration.ofSeconds(6))
                .rowLease(Duration.ofSeconds(20))
                .reclaimInterval(Duration.ofSeconds(1))
                .build();
        BucketCountGuard.check(dataSource, config.bucketCount());
        KafkaMessageEncoder encoder = KafkaMessageEncoder.cloudEvents(record -> topic, KafkaRelayConfig.of(SOURCE));
        KafkaRelay.Builder builder = KafkaRelay.builder(
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        // Tandem refuses a row lease below the delivery timeout: both short, so a failover is
                        // taken over in seconds, and above the 10 second pause of E2.
                        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000",
                        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000"), encoder);
        if (telemetry != null) {
            builder.spanRecorder(new OtelTandemSpanRecorder(telemetry));
        }
        KafkaRelay dispatcher = builder.build();
        WorkerPool pool = WorkerPool.builder(new JdbcOutboxStore(dataSource, config.maxAttempts()), dispatcher, config)
                .bucketSource(BucketSource.forCoordination(config, dataSource))
                .build();
        pool.start();
        return new OrdersRelay(dispatcher, pool);
    }

    /** A graceful stop: the buckets are released, in flight records are finished. */
    public void stop() {
        pool.stop();
        dispatcher.close();
    }

    /** A crash: the workers halt and nothing is released, so the next relay waits for the leases. */
    public void kill() {
        pool.kill();
        dispatcher.close();
    }

    @Override
    public void close() {
        stop();
    }
}
