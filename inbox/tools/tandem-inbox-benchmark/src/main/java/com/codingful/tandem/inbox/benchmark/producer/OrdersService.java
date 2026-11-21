package com.codingful.tandem.inbox.benchmark.producer;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.jdbc.BucketCountGuard;
import com.codingful.tandem.jdbc.JdbcOutboxRepository;
import com.codingful.tandem.tracing.otel.OtelTracePropagator;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;
import javax.sql.DataSource;

/**
 * <b>[PRODUCER]</b> The orders side of the end to end scenarios: events written with Tandem's outbox
 * ({@code JdbcOutboxRepository}), each in its own transaction, as the example does. This package is the
 * only one of the benchmark that names Tandem's classes; the consumer side imports none of them.
 *
 * <p>With an {@link OpenTelemetry} the write runs inside a span and Tandem captures its trace context in
 * the row, so the relay and the consumer continue the same trace ({@code E4}).
 */
public final class OrdersService {

    /** The number of outbox buckets: fixed for the life of the outbox, equal on the relay. */
    public static final int BUCKETS = 16;

    private final DataSource dataSource;
    private final OpenTelemetry telemetry;
    private final Tracer tracer;

    /**
     * @param dataSource the orders database
     * @param telemetry  the OpenTelemetry whose span wraps each write, or {@code null} for no tracing
     */
    public OrdersService(DataSource dataSource, OpenTelemetry telemetry) {
        this.dataSource = dataSource;
        this.telemetry = telemetry;
        this.tracer = telemetry == null ? null : telemetry.getTracer("tandem.inbox.benchmark");
        BucketCountGuard.check(dataSource, BUCKETS);
    }

    /** What a write returns: the outbox id, which the relay publishes as {@code ce_id}, and the trace. */
    public record Written(long id, String traceId) {
    }

    /**
     * Writes one event with {@code lockedWrite()}: concurrent writers of the same aggregate wait for each
     * other, so the ids of an aggregate follow the order of the commits.
     *
     * @param aggregate the aggregate
     * @param type      the event type
     * @param payload   the payload
     * @return the id of the event and, when tracing, the id of the trace
     * @throws SQLException when the transaction fails
     */
    public Written write(String aggregate, String type, byte[] payload) throws SQLException {
        return inSpan(() -> inTransaction(aggregate, true, type, payload, null));
    }

    /**
     * The unserialized producer of {@code E3}: two transactions write to the same aggregate without
     * {@code lockedWrite()}. The first inserts, then waits; the second inserts and commits; the first commits
     * only when {@code secondApplied} says the consumer has applied the second's event. So the relay
     * publishes the later id first, every time.
     *
     * @param aggregate     the aggregate
     * @param first         the payload of the event that gets the lower id and commits last
     * @param second        the payload of the event that gets the higher id and commits first
     * @param secondApplied tells whether the consumer applied the event with an id
     * @param timeout       the bound of the wait
     * @return the ids of the two events, the lower first
     * @throws Exception when a transaction fails or the consumer does not apply the second event in time
     */
    public long[] writeReordered(String aggregate, byte[] first, byte[] second, LongPredicate secondApplied,
                                 Duration timeout) throws Exception {
        CountDownLatch inserted = new CountDownLatch(1);
        CountDownLatch secondDone = new CountDownLatch(1);
        long[] ids = new long[2];
        Throwable[] failure = new Throwable[1];
        Thread holder = new Thread(() -> {
            try {
                ids[0] = inTransaction(aggregate, false, "bench.event", first, () -> {
                    inserted.countDown();
                    try {
                        if (!secondDone.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                            throw new IllegalStateException("the second write did not finish");
                        }
                        long deadline = System.nanoTime() + timeout.toNanos();
                        while (!secondApplied.test(ids[1])) {
                            if (System.nanoTime() > deadline) {
                                throw new IllegalStateException("the consumer did not apply the second event of "
                                        + aggregate);
                            }
                            Thread.sleep(10);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }).id();
            } catch (Throwable e) {
                failure[0] = e;
                inserted.countDown();
            }
        }, "bench-reorder-" + aggregate);
        holder.setDaemon(true);
        holder.start();
        if (!inserted.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException("the first write did not start");
        }
        if (failure[0] != null) {
            throw new IllegalStateException("the first write failed", failure[0]);
        }
        try {
            ids[1] = inTransaction(aggregate, false, "bench.event", second, null).id();
        } finally {
            secondDone.countDown();
        }
        holder.join(timeout.toMillis());
        if (failure[0] != null) {
            throw new IllegalStateException("the first write failed", failure[0]);
        }
        return ids;
    }

    @FunctionalInterface
    private interface Write {
        Written run() throws SQLException;
    }

    @SuppressWarnings("try")
    private Written inSpan(Write write) throws SQLException {
        if (tracer == null) {
            return write.run();
        }
        Span span = tracer.spanBuilder("orders.write").setSpanKind(SpanKind.SERVER).startSpan();
        try (Scope ignored = span.makeCurrent()) {
            Written written = write.run();
            return new Written(written.id(), span.getSpanContext().getTraceId());
        } finally {
            span.end();
        }
    }

    private Written inTransaction(String aggregate, boolean locked, String type, byte[] payload, Runnable beforeCommit)
            throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                OutboxMessage.Builder message = OutboxMessage.builder()
                        .aggregateId(aggregate)
                        .aggregateType("Order")
                        .type(type)
                        .unsequenced()
                        .payload(payload)
                        .contentType("application/json");
                if (locked) {
                    message.lockedWrite();
                }
                OutboxRepository outbox = repository(pinnedTo(connection));
                outbox.insert(message.build());
                long id = lastOutboxId(connection, aggregate);
                if (beforeCommit != null) {
                    beforeCommit.run();
                }
                connection.commit();
                return new Written(id, null);
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            }
        }
    }

    private OutboxRepository repository(DataSource pinned) {
        JdbcOutboxRepository.Builder builder = JdbcOutboxRepository.builder(pinned, BUCKETS);
        if (telemetry != null) {
            builder.tracePropagator(new OtelTracePropagator(telemetry));
        }
        return builder.build();
    }

    /** The id of the event just written for the aggregate, read in the same transaction. */
    private static long lastOutboxId(Connection connection, String aggregate) throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT max(id) FROM tandem_outbox WHERE aggregate_id = ?")) {
            select.setString(1, aggregate);
            try (ResultSet row = select.executeQuery()) {
                row.next();
                return row.getLong(1);
            }
        }
    }

    /** A {@link DataSource} that always returns {@code connection} and ignores {@code close()}. */
    private static DataSource pinnedTo(Connection connection) {
        Connection notClosed = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[] {Connection.class},
                (proxy, method, args) -> "close".equals(method.getName()) ? null : invoke(connection, method, args));
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(), new Class<?>[] {DataSource.class},
                (proxy, method, args) -> "getConnection".equals(method.getName()) ? notClosed : null);
    }

    private static Object invoke(Connection connection, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(connection, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
