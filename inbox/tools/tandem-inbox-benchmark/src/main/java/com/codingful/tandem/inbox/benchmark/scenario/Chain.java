package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.ConsumerGroup;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Latency;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.PacedWriters;
import com.codingful.tandem.inbox.benchmark.Payloads;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.producer.OrdersRelay;
import com.codingful.tandem.inbox.benchmark.producer.OrdersService;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import com.codingful.tandem.inbox.tracing.otel.OtelInboxSpanRecorder;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;

/**
 * The whole chain of the end to end scenarios, in one JVM so that there is one clock: Tandem's outbox
 * ({@link OrdersService}), Tandem's relay ({@link OrdersRelay}), a topic, and the consumers with Tandem
 * Inbox ({@link ConsumerGroup}) applying through {@code MarkInbox} into {@code billing}.
 */
final class Chain implements AutoCloseable {

    /** The writer threads of the paced load. */
    static final int WRITERS = 6;

    /**
     * The orders written at the same time. Each order has 4 events; event {@code n} belongs to order
     * {@link #orderOf}, so the 4 events of an order are {@code ORDERS_IN_FLIGHT} writes apart, as the events
     * of one business object are in time. Consecutive writes then never wait for each other on the lock of
     * {@code lockedWrite()}, and the writers are not the bottleneck of the chain they measure.
     */
    static final int ORDERS_IN_FLIGHT = 256;

    /**
     * @param n the index of a write
     * @return the order it belongs to: 4 writes per order, {@link #ORDERS_IN_FLIGHT} orders interleaved
     */
    static long orderOf(long n) {
        long block = n / (4L * ORDERS_IN_FLIGHT);
        return block * ORDERS_IN_FLIGHT + n % ORDERS_IN_FLIGHT;
    }

    private final ScenarioContext context;
    private final OpenTelemetry telemetry;
    private final String topic;
    private final OrdersService orders;
    private final ConsumerGroup group;
    private final RecordingMetrics metrics;
    private OrdersRelay relay;

    private Chain(ScenarioContext context, OpenTelemetry telemetry, String topic, OrdersService orders,
                  ConsumerGroup group, RecordingMetrics metrics, OrdersRelay relay) {
        this.context = context;
        this.telemetry = telemetry;
        this.topic = topic;
        this.orders = orders;
        this.group = group;
        this.metrics = metrics;
        this.relay = relay;
    }

    /**
     * Resets both databases and starts the chain.
     *
     * @param context   the run
     * @param id        the scenario id, which names the topic, the group and the consumer
     * @param telemetry the OpenTelemetry of every part, or {@code null}
     * @param latency   where the consumers record latency, or {@code null}
     * @return the running chain
     * @throws Exception when it cannot start
     */
    static Chain open(ScenarioContext context, String id, OpenTelemetry telemetry, Latency latency) throws Exception {
        var environment = context.environment();
        environment.resetBilling();
        environment.resetOrders();
        String topic = context.newTopic(id, "");
        String name = "bench-" + id.toLowerCase(java.util.Locale.ROOT);
        JdbcTransactions transactions = new JdbcTransactions(environment.billing());
        RecordingMetrics metrics = new RecordingMetrics();
        MarkInbox.Builder builder = MarkInbox.builder(name, new JdbcMarkStore(transactions), transactions)
                .metrics(metrics);
        if (telemetry != null) {
            builder.spans(new OtelInboxSpanRecorder(telemetry));
        }
        ConsumerGroup group = new ConsumerGroup(environment, topic, name, builder.build(), transactions, latency);
        // As many consumers as a drain: with durable commits two of them apply about 500 events a second,
        // the rate of E1, and its latency would measure their queue (docs/LLD-benchmark.md §8, decision 15).
        group.start(com.codingful.tandem.inbox.benchmark.RunConfig.DRAIN_CONSUMERS);
        OrdersService orders = new OrdersService(environment.orders(), telemetry);
        OrdersRelay relay = OrdersRelay.start(environment.orders(), environment.bootstrapServers(), topic, telemetry);
        return new Chain(context, telemetry, topic, orders, group, metrics, relay);
    }

    OrdersService orders() {
        return orders;
    }

    ConsumerGroup group() {
        return group;
    }

    RecordingMetrics metrics() {
        return metrics;
    }

    Ledger ledger() {
        return new Ledger(context.environment().billing());
    }

    /**
     * The relay stops without releasing anything and a second one starts: a failover that republishes what
     * was in flight.
     */
    void failover() {
        relay.kill();
        relay = OrdersRelay.start(context.environment().orders(), context.environment().bootstrapServers(), topic,
                telemetry);
    }

    /**
     * The paced writers of the load: the events of an order (4 each) are written one transaction each, with
     * {@code lockedWrite()}, and carry their intended time.
     *
     * @param namespace the prefix of the aggregate ids
     * @param rate      events per second
     * @param total     events
     * @return the writers, not started
     */
    PacedWriters writers(String namespace, int rate, long total) {
        return new PacedWriters(WRITERS, rate, total, (n, intended) -> {
            String aggregate = namespace + "-order-" + orderOf(n);
            long amount = EventSource.amountOf(n);
            orders.write(aggregate, "bench.event", Payloads.json(Payloads.customerOf(aggregate), amount, intended));
            return amount;
        });
    }

    /**
     * Waits until the consumers have applied the events, by the count of the inbox.
     *
     * @param expected the events
     * @param timeout  the bound
     * @return the {@link System#nanoTime()} at which the last one was applied, or -1 when the bound passed
     * @throws InterruptedException when interrupted
     */
    long awaitApplied(long expected, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (metrics.applied() < expected) {
            if (System.nanoTime() > deadline) {
                return -1;
            }
            Thread.sleep(10);
        }
        return System.nanoTime();
    }

    @Override
    public void close() {
        try {
            relay.stop();
        } finally {
            group.close();
        }
    }
}
