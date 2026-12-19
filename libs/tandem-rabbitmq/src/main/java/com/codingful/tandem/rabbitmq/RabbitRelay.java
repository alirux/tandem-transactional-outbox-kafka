package com.codingful.tandem.rabbitmq;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ShutdownSignalException;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The AMQP publish adapter (LLD-rabbitmq §2): implements {@link OutboxDispatcher} by handing an
 * {@link OutboxRecord} to a {@link RabbitMessageEncoder} ({@link CloudEventAmqpEncoder} unless the
 * caller supplies another) and publishing the result on one channel in confirm mode. The returned
 * future completes on the broker's publisher confirm, or completes <b>exceptionally</b> with an
 * {@code OutboxDispatchException} carrying the retriable/permanent verdict (§4) — never blocking, so
 * the relay overlaps many records of distinct aggregates on a single channel.
 *
 * <p>Per-aggregate ordering is enforced upstream, by the relay keeping one head row per aggregate in
 * flight. What this adapter cannot give, and Kafka can, is <b>consumer-observed</b> order under
 * competing consumers: AMQP has no partitions. See §7 for the two supported arrangements.
 */
public final class RabbitRelay implements OutboxDispatcher, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RabbitRelay.class);

    /** AMQP delivery mode 2: the broker persists the message, so a confirm survives a broker restart (§1). */
    private static final int PERSISTENT = 2;

    private final PublishChannel channel;
    private final RabbitMessageEncoder encoder;
    private final RabbitErrorClassifier classifier;
    private final long confirmTimeoutMs;
    private final TandemSpanRecorder spanRecorder;
    private final ScheduledExecutorService timeouts;

    /** Guards the publish critical section only: a Channel is not thread-safe and the tag must match the publish (§2). */
    private final Object publishLock = new Object();

    /** Set by {@link #close()} under {@link #publishLock}, so no publish can register after the scheduler stops. */
    private boolean closed;

    private final ConcurrentNavigableMap<Long, Pending> pending = new ConcurrentSkipListMap<>();
    private final Map<String, Long> tagsByMessageId = new ConcurrentHashMap<>();

    /**
     * Opens a connection and a confirm-mode channel, verifies the exchange exists, and publishes
     * Tandem's default CloudEvents envelope routed by {@link RabbitRouter#kebabWithSuffix}, with no
     * publish span. {@link #builder} takes another format or a span recorder.
     *
     * @param factory the AMQP connection settings; automatic recovery is switched on
     * @param cfg     the exchange, the routing-key suffix, the confirm timeout and the CloudEvents settings
     * @throws com.codingful.tandem.core.exception.TandemConfigurationException if the broker is
     *         unreachable or the exchange does not exist
     * @throws NullPointerException if either argument is {@code null}
     */
    public RabbitRelay(ConnectionFactory factory, RabbitRelayConfig cfg) {
        this(builder(factory, cfg));
    }

    private RabbitRelay(Builder builder) {
        // The builder has checked every argument, so nothing can be refused after the connection opens.
        this(AmqpPublishChannel.open(builder.factory, builder.cfg.exchange()), builder.encoder,
                new DefaultRabbitErrorClassifier(), builder.cfg.confirmTimeout().toMillis(),
                builder.spanRecorder, defaultTimeoutScheduler());
    }

    /**
     * A relay with optional collaborators: another message format, a span recorder.
     *
     * @param factory the AMQP connection settings; automatic recovery is switched on
     * @param cfg     the exchange to verify and the confirm timeout to enforce; the default envelope
     *                also takes its routing-key suffix and CloudEvents settings from here
     * @return a builder publishing the default CloudEvents envelope, with no publish span
     * @throws NullPointerException if either argument is {@code null}
     */
    public static Builder builder(ConnectionFactory factory, RabbitRelayConfig cfg) {
        return new Builder(factory, cfg);
    }

    /** For tests: inject the channel, the classifier and the timeout scheduler directly. */
    RabbitRelay(PublishChannel channel, RabbitMessageEncoder encoder, RabbitErrorClassifier classifier,
            long confirmTimeoutMs, TandemSpanRecorder spanRecorder, ScheduledExecutorService timeouts) {
        this.channel = Objects.requireNonNull(channel, "channel");
        this.encoder = Objects.requireNonNull(encoder, "encoder");
        this.classifier = Objects.requireNonNull(classifier, "classifier");
        this.confirmTimeoutMs = confirmTimeoutMs;
        this.spanRecorder = Objects.requireNonNull(spanRecorder, "spanRecorder");
        this.timeouts = Objects.requireNonNull(timeouts, "timeouts");
        channel.onConfirm(this::onConfirm);
        channel.onReturn(this::onReturn);
        channel.onShutdown(this::onShutdown);
    }

    private static ScheduledExecutorService defaultTimeoutScheduler() {
        return Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "tandem-rabbit-confirm-timeout");
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public CompletableFuture<Void> dispatch(OutboxRecord record) {
        CompletableFuture<Void> ack = new CompletableFuture<>();
        AmqpMessage message;
        try {
            message = encoder.encode(record);
        } catch (RuntimeException encodeFailure) {
            // Permanent by construction, and deliberately NOT routed through the classifier: re-encoding
            // the same row always fails the same way, so a retry would only keep the aggregate's chain
            // blocked for the whole backoff ladder (§4).
            LOG.error("Encoding outbox row failed rowId:{}, aggregateType:{}, aggregateId:{}", record.id(),
                    record.aggregateType(), record.aggregateId().value(), encodeFailure);
            ack.completeExceptionally(permanent(encodeFailure));
            return ack;
        }

        AmqpRoute route = message.route();
        String messageId = String.valueOf(record.id());
        AMQP.BasicProperties properties = message.properties().builder()
                .messageId(messageId)          // reserved: correlates an unroutable return back to this row (§2)
                .deliveryMode(PERSISTENT)      // reserved: the persistence mark-DONE-after-ack rests on (§1)
                .build();

        TandemSpanRecorder.Span span = spanRecorder.isEnabled()
                ? spanRecorder.startPublishSpan(record.id(), record.aggregateType(), record.aggregateId().value(),
                        record.attempts(), route.routingKey(),
                        record.headers().get(TandemHeaders.TRACEPARENT), record.headers().get(TandemHeaders.TRACESTATE),
                        record.headers().get(TandemHeaders.CORRELATION_ID))
                : TandemSpanRecorder.Span.NOOP;
        Pending entry = new Pending(record, route, messageId, ack, span);

        synchronized (publishLock) {
            if (closed) {
                LOG.warn("Dispatching outbox row after the relay was closed rowId:{}, exchange:{}, routingKey:{}",
                        record.id(), route.exchange(), route.routingKey());
                OutboxDispatchException failure = classifier.classify(channelClosed());
                span.end(failure);
                ack.completeExceptionally(failure);
                return ack;
            }
            long tag = channel.nextPublishSeqNo();
            if (pending.putIfAbsent(tag, entry) != null) {
                // A tag already in flight means the channel stopped counting, as connection recovery leaves it
                // until confirms are re-enabled: overwriting the entry would leave the other row's future
                // forever incomplete, and its slot in the relay with it.
                LOG.warn("Publishing outbox row deferred, its delivery tag is already in flight rowId:{}, deliveryTag:{}",
                        record.id(), tag);
                OutboxDispatchException failure = new OutboxDispatchException("AMQP publish failed (retriable):"
                        + " the channel issued a delivery tag still in flight", true);
                span.end(failure);
                ack.completeExceptionally(failure);
                return ack;
            }
            tagsByMessageId.put(messageId, tag);
            entry.timeout = timeouts.schedule(() -> expire(tag), confirmTimeoutMs, TimeUnit.MILLISECONDS);
            try {
                channel.publish(route, properties, message.body());
            } catch (PublishChannel.RecoveringException recovering) {
                // The channel's count is still the broker's, so there is nothing to reset (PublishChannel).
                Pending removed = discard(tag);
                LOG.warn("Publishing outbox row deferred, the channel is recovering rowId:{}, exchange:{}, routingKey:{}",
                        record.id(), route.exchange(), route.routingKey(), recovering);
                if (removed != null) {
                    span.end(recovering);
                    ack.completeExceptionally(new OutboxDispatchException("AMQP publish failed (retriable): "
                            + recovering.getMessage(), true, recovering));
                }
            } catch (IOException | RuntimeException publishFailure) {
                // Remove this row's pending entry first so any shutdown callback triggered by resetting an
                // open channel fails only earlier in-flight rows and never steals this row's own failure.
                Pending removed = discard(tag);
                // amqp-client increments nextPublishSeqNo at the start of basicPublish, before serialising
                // properties or checking frameMax, so a throw on an open channel leaves client and broker
                // delivery tags permanently out of sync unless the channel is closed and replaced.
                channel.resetAfterPublishFailure();
                LOG.error("Publishing outbox row failed rowId:{}, exchange:{}, routingKey:{}", record.id(),
                        route.exchange(), route.routingKey(), publishFailure);
                if (removed != null) {
                    span.end(publishFailure);
                    ack.completeExceptionally(failureOfPublish(publishFailure));
                }
            }
        }
        return ack;
    }

    /**
     * A confirm may carry {@code multiple}, acknowledging every tag up to and including its own, so it
     * resolves a range of the pending map rather than one entry.
     */
    private void onConfirm(long deliveryTag, boolean multiple, boolean acknowledged) {
        if (!multiple) {
            settle(deliveryTag, acknowledged);
            return;
        }
        NavigableMap<Long, Pending> resolved = pending.headMap(deliveryTag, true);
        for (Long tag : List.copyOf(resolved.keySet())) {
            settle(tag, acknowledged);
        }
    }

    private void settle(long tag, boolean acknowledged) {
        Pending entry = discard(tag);
        if (entry == null) {
            return;   // already settled by a timeout, a shutdown, or an earlier multiple-ack
        }
        String returnReason = entry.returnReason;
        if (returnReason != null) {
            LOG.error("Publishing outbox row failed, no binding matched rowId:{}, exchange:{}, routingKey:{}, broker:{}",
                    entry.record.id(), entry.route.exchange(), entry.route.routingKey(), returnReason);
            fail(entry, new OutboxDispatchException("AMQP publish failed (permanent): the broker returned the"
                    + " message as unroutable - " + returnReason, false));
        } else if (acknowledged) {
            entry.span.end();
            entry.ack.complete(null);
        } else {
            LOG.error("Publishing outbox row failed, broker sent a nack rowId:{}, exchange:{}, routingKey:{}",
                    entry.record.id(), entry.route.exchange(), entry.route.routingKey());
            fail(entry, new OutboxDispatchException("AMQP publish failed (retriable): the broker nacked the"
                    + " message", true));
        }
    }

    /**
     * The return arrives before the confirm for the same message, so it only marks the entry; the
     * confirm that follows reads the mark and fails the row permanently (§2).
     */
    private void onReturn(String messageId, int replyCode, String replyText) {
        Long tag = messageId == null ? null : tagsByMessageId.get(messageId);
        Pending entry = tag == null ? null : pending.get(tag);
        if (entry == null) {
            LOG.warn("Received an AMQP return for an unknown message messageId:{}, replyCode:{}", messageId, replyCode);
            return;
        }
        entry.returnReason = replyCode + " " + replyText;
    }

    private void onShutdown(Throwable cause, long lastTag) {
        int lost = pending.headMap(lastTag, true).size();
        if (lost == 0) {
            return;
        }
        LOG.warn("AMQP channel shut down, failing pending confirms pendingCount:{}", lost, cause);
        // Never classified: a channel closed over one message's error (404 on a missing exchange) loses the
        // confirms of every message pending on it and cannot say which one caused it, so none is judged.
        failPendingUpTo(lastTag, () -> new OutboxDispatchException(
                "AMQP publish failed (retriable): the channel shut down before the broker confirmed the publish",
                true, cause));
    }

    private void expire(long tag) {
        Pending entry = discard(tag);
        if (entry == null) {
            return;
        }
        LOG.error("Publisher confirm timed out rowId:{}, exchange:{}, routingKey:{}, confirmTimeoutMs:{}",
                entry.record.id(), entry.route.exchange(), entry.route.routingKey(), confirmTimeoutMs);
        fail(entry, new OutboxDispatchException("AMQP publish failed (retriable): no publisher confirm within "
                + confirmTimeoutMs + " ms", true));
    }

    private void failPendingUpTo(long lastTag, Supplier<OutboxDispatchException> failure) {
        for (Long tag : List.copyOf(pending.headMap(lastTag, true).keySet())) {
            Pending entry = discard(tag);
            if (entry != null) {
                fail(entry, failure.get());
            }
        }
    }

    /** Removes the entry from both indexes and cancels its timeout; {@code null} when already settled. */
    private Pending discard(long tag) {
        Pending entry = pending.remove(tag);
        if (entry == null) {
            return null;
        }
        tagsByMessageId.remove(entry.messageId, tag);
        if (entry.timeout != null) {
            entry.timeout.cancel(false);
        }
        return entry;
    }

    private static void fail(Pending entry, OutboxDispatchException failure) {
        entry.span.end(failure);
        entry.ack.completeExceptionally(failure);
    }

    /**
     * The verdict on a publish the client threw out of. A closed channel says nothing about this message
     * (shutdown row of §4). An {@link IllegalArgumentException} is the client refusing to serialise this
     * very message (a header frame over the negotiated {@code frameMax}, a value type AMQP cannot carry),
     * so the same row fails the same way on every retry: permanent, like an encoding failure, and not
     * handed to the classifier. Anything else is the classifier's call.
     */
    private OutboxDispatchException failureOfPublish(Exception publishFailure) {
        if (isShutdown(publishFailure)) {
            return shutdownRetriable(publishFailure);
        }
        if (publishFailure instanceof IllegalArgumentException refused) {
            String detail = refused.getMessage() == null ? "" : " - " + refused.getMessage();
            return new OutboxDispatchException("AMQP client refused to serialise the message (permanent): "
                    + refused.getClass().getSimpleName() + detail, false, refused);
        }
        return classifier.classify(publishFailure);
    }

    private static OutboxDispatchException permanent(RuntimeException encodeFailure) {
        String detail = encodeFailure.getMessage() == null ? "" : " - " + encodeFailure.getMessage();
        return new OutboxDispatchException("Encoding the outbox row failed (permanent): "
                + encodeFailure.getClass().getSimpleName() + detail, false, encodeFailure);
    }

    /**
     * How many publishes this adapter is still waiting for the broker to settle.
     *
     * <p>Every one of them holds an entry in a map of this adapter's own until a confirm, a return, a
     * timeout or a channel shutdown resolves it, so the count is also where a resolution path that
     * forgot to release its entry would show: over a long run it would climb and never come back down.
     * An idle adapter reports zero.
     *
     * @return the number of unsettled publishes, never negative
     */
    public int inFlightConfirms() {
        return pending.size();
    }

    /** For tests: the second index, which every resolution path must release together with the first. */
    int trackedMessageIds() {
        return tagsByMessageId.size();
    }

    /**
     * Reports the confirm timeout to the relay so the {@code rowLease > deliveryTimeout} invariant is
     * validated against the deadline this adapter really enforces (§3, LLD-jdbc §3.5).
     */
    @Override
    public OptionalLong deliveryTimeoutMillis() {
        return OptionalLong.of(confirmTimeoutMs);
    }

    @Override
    public void close() {
        synchronized (publishLock) {
            closed = true;
        }
        timeouts.shutdownNow();
        try {
            channel.close();
        } catch (IOException closeFailure) {
            LOG.warn("Closing the AMQP publish channel failed", closeFailure);
        }
        failPendingUpTo(Long.MAX_VALUE, () -> classifier.classify(channelClosed()));
    }

    /**
     * A publish is asynchronous, so a channel or connection found already closed was closed over an earlier
     * message: its reply code says nothing about this one, which is retried whatever the code (§4). Never
     * handed to the classifier, which would read that code as this message's.
     */
    private static boolean isShutdown(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof ShutdownSignalException) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return false;
    }

    private static OutboxDispatchException shutdownRetriable(Throwable failure) {
        String detail = failure.getMessage() == null ? "" : " - " + failure.getMessage();
        return new OutboxDispatchException("AMQP publish failed on a closed channel (retriable): "
                + failure.getClass().getSimpleName() + detail, true, failure);
    }

    private static IOException channelClosed() {
        return new IOException("The AMQP publish channel was closed");
    }

    /** One in-flight publish, from the moment it is written until its confirm, timeout or shutdown. */
    private static final class Pending {

        private final OutboxRecord record;
        private final AmqpRoute route;
        private final String messageId;
        private final CompletableFuture<Void> ack;
        private final TandemSpanRecorder.Span span;

        /** Set by the return listener, read by the confirm that follows it; different threads. */
        private volatile String returnReason;
        private volatile ScheduledFuture<?> timeout;

        private Pending(OutboxRecord record, AmqpRoute route, String messageId, CompletableFuture<Void> ack,
                TandemSpanRecorder.Span span) {
            this.record = record;
            this.route = route;
            this.messageId = messageId;
            this.ack = ack;
            this.span = span;
        }
    }

    /**
     * Builds a {@link RabbitRelay} with optional collaborators (LLD-rabbitmq §9). The connection is opened by
     * {@link #build()}, which throws
     * {@link com.codingful.tandem.core.exception.TandemConfigurationException} if the broker is
     * unreachable or the exchange does not exist.
     */
    public static final class Builder {
        private final ConnectionFactory factory;
        private final RabbitRelayConfig cfg;
        private RabbitMessageEncoder encoder;
        private TandemSpanRecorder spanRecorder = TandemSpanRecorder.NOOP;

        private Builder(ConnectionFactory factory, RabbitRelayConfig cfg) {
            this.factory = Objects.requireNonNull(factory, "factory");
            this.cfg = Objects.requireNonNull(cfg, "cfg");
            this.encoder = new CloudEventAmqpEncoder(
                    RabbitRouter.kebabWithSuffix(cfg.exchange(), cfg.routingKeySuffix()), cfg);
        }

        /**
         * Publishes in another format or by another route (§5): both are the encoder's concern. A
         * transport-neutral {@link com.codingful.tandem.core.port.MessageEncoder} reaches here through
         * {@link RabbitMessageEncoder#from}. Default: {@link CloudEventAmqpEncoder} routed by
         * {@link RabbitRouter#kebabWithSuffix}.
         */
        public Builder encoder(RabbitMessageEncoder encoder) {
            this.encoder = Objects.requireNonNull(encoder, "encoder");
            return this;
        }

        /**
         * Emits the {@code tandem.relay.publish} span per record when {@link TandemSpanRecorder#isEnabled()}
         * (HLD-tracing §6). Default {@link TandemSpanRecorder#NOOP}.
         */
        public Builder spanRecorder(TandemSpanRecorder spanRecorder) {
            this.spanRecorder = Objects.requireNonNull(spanRecorder, "spanRecorder");
            return this;
        }

        public RabbitRelay build() {
            return new RabbitRelay(this);
        }
    }
}
