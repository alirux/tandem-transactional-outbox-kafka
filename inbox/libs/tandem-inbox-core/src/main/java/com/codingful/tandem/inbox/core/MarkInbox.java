package com.codingful.tandem.inbox.core;

import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxHandler;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link Inbox} on a high-water mark per aggregate (HLD §3 to §5, LLD-core §5): the conditional
 * write of the mark first, then the handler for a new event, both in the caller's transaction. Thread
 * safe; one instance per consumer name.
 *
 * <pre>{@code
 * Inbox inbox = MarkInbox.builder("billing", markStore, transactionContext).build();
 * }</pre>
 */
public final class MarkInbox implements Inbox {

    private static final Logger LOG = System.getLogger("com.codingful.tandem.inbox.core");

    /** The exception class reported when a transaction did not commit with no exception through the inbox. */
    static final String NO_EXCEPTION = "none";

    private final String consumer;
    private final MarkStore store;
    private final TransactionContext transactions;
    private final int window;
    private final OrderViolationPolicy policy;
    private final InboxMetrics metrics;
    private final InboxSpanRecorder spans;
    private final FailureMemory failures;

    private MarkInbox(Builder builder) {
        this.consumer = builder.consumer;
        this.store = builder.store;
        this.transactions = builder.transactions;
        this.window = builder.window;
        this.policy = builder.policy;
        this.metrics = builder.metrics;
        this.spans = builder.spans;
        InboxMetrics m = builder.metrics;
        this.failures = new FailureMemory(new FailureMemory.Listener() {
            @Override
            public void stuck(String stream, int partition, Instant since) {
                m.stuck(consumer, stream, partition, since);
            }

            @Override
            public void unstuck(String stream, int partition) {
                m.unstuck(consumer, stream, partition);
            }
        });
    }

    /**
     * @param consumer     the consumer name, the first part of every mark's key; not blank, at most 255
     *                     characters
     * @param store        the mark store, in the store of the effect
     * @param transactions the caller's transactions
     * @return a builder with the window at 8, the {@code DISCARD} policy, no metrics and no spans
     * @throws NullPointerException     when an argument is {@code null}
     * @throws IllegalArgumentException when {@code consumer} is blank or too long
     */
    public static Builder builder(String consumer, MarkStore store, TransactionContext transactions) {
        return new Builder(consumer, store, transactions);
    }

    @Override
    public Outcome apply(InboxEvent event, InboxHandler handler) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(handler, "handler");
        transactions.requireActive();
        if (!spans.isEnabled()) {
            return applyInTransaction(event, handler);
        }
        InboxSpanRecorder.Span span = startSpan(event);
        Outcome outcome;
        InboxSpanRecorder.Scope scope = makeCurrent(span);
        try {
            outcome = applyInTransaction(event, handler);
        } catch (RuntimeException | Error e) {
            close(scope);
            failSpan(span, e instanceof InboxHandlerException && e.getCause() != null ? e.getCause() : e);
            throw e;
        }
        close(scope);
        endSpan(span, outcome);
        return outcome;
    }

    @Override
    public void released(String stream, int partition) {
        failures.release(Objects.requireNonNull(stream, "stream"), partition);
    }

    // The span recorder is the application's: a failure of it is logged and never changes the outcome.

    private InboxSpanRecorder.Span startSpan(InboxEvent event) {
        try {
            return Objects.requireNonNull(spans.start(consumer, event), "span");
        } catch (RuntimeException e) {
            spanFailed(e);
            return InboxSpanRecorder.Span.NOOP;
        }
    }

    private InboxSpanRecorder.Scope makeCurrent(InboxSpanRecorder.Span span) {
        try {
            return Objects.requireNonNull(span.makeCurrent(), "scope");
        } catch (RuntimeException e) {
            spanFailed(e);
            return InboxSpanRecorder.Scope.NOOP;
        }
    }

    private void close(InboxSpanRecorder.Scope scope) {
        try {
            scope.close();
        } catch (RuntimeException e) {
            spanFailed(e);
        }
    }

    private void endSpan(InboxSpanRecorder.Span span, Outcome outcome) {
        try {
            span.end(outcome);
        } catch (RuntimeException e) {
            spanFailed(e);
        }
    }

    private void failSpan(InboxSpanRecorder.Span span, Throwable failure) {
        try {
            span.fail(failure);
        } catch (RuntimeException e) {
            spanFailed(e);
        }
    }

    private static void spanFailed(RuntimeException e) {
        LOG.log(Level.WARNING, () -> "span recorder failed: " + e.getClass().getName());
    }

    private Outcome applyInTransaction(InboxEvent event, InboxHandler handler) {
        long start = System.nanoTime();

        Advance advance;
        try {
            checkUnrecordedSkip(event);
            advance = store.advance(consumer, event, window);
        } catch (RuntimeException | Error e) {
            failed(event, e);
            throw e;
        }

        if (!advance.advanced()) {
            Mark found = advance.found();
            Diagnosis.Kind kind = Diagnosis.classify(event, found);
            if (kind != Diagnosis.Kind.ORDER_VIOLATION) {
                LOG.log(Level.DEBUG, () -> "duplicate " + kind.name().toLowerCase(java.util.Locale.ROOT) + ": "
                        + ids(event) + " mark=" + found.mark());
                metrics.duplicate(consumer, event.source());
                watchCompletion(event, Outcome.DUPLICATE, start);
                return Outcome.DUPLICATE;
            }
            LOG.log(Level.ERROR, () -> "ordering violation: " + ids(event) + " mark=" + found.mark()
                    + " policy=" + policy);
            metrics.orderViolation(consumer, event.source());
            if (policy == OrderViolationPolicy.FAIL) {
                transactions.setRollbackOnly();
                failures.remember(event, FailureMemory.Kind.HELD);
                throw new OrderViolationException(event, found);
            }
            watchCompletion(event, Outcome.ORDER_VIOLATION, start);
            return Outcome.ORDER_VIOLATION;
        }

        try {
            handler.handle();
        } catch (RuntimeException | Error e) {
            failed(event, e);
            throw e;
        } catch (Exception e) {
            failed(event, e);
            throw new InboxHandlerException("handler failed: " + ids(event), e);
        }
        watchCompletion(event, Outcome.APPLIED, start);
        return Outcome.APPLIED;
    }

    /** An attempt that failed with an exception through the inbox: rollback only, remembered, counted once. */
    private void failed(InboxEvent event, Throwable e) {
        try {
            transactions.setRollbackOnly();
        } finally {
            failures.remember(event, FailureMemory.Kind.FAILED);
            metrics.handlerFailed(consumer, event.source(), e.getClass().getName());
            LOG.log(Level.WARNING, () -> "attempt failed: " + ids(event) + attempt(event)
                    + " exception=" + e.getClass().getName() + message(e));
        }
    }

    private void watchCompletion(InboxEvent event, Outcome outcome, long start) {
        transactions.afterCompletion(committed -> {
            if (committed) {
                failures.cleared(event);
                if (outcome == Outcome.APPLIED) {
                    metrics.applied(consumer, event.source());
                    if (metrics.isEnabled()) {
                        metrics.handleLatency(consumer, event.source(), Duration.ofNanos(System.nanoTime() - start));
                        if (event.time() != null) {
                            metrics.endToEndLatency(consumer, event.source(), Duration.between(event.time(), Instant.now()));
                        }
                    }
                }
            } else {
                failures.remember(event, FailureMemory.Kind.FAILED);
                metrics.handlerFailed(consumer, event.source(), NO_EXCEPTION);
                LOG.log(Level.WARNING, () -> "transaction did not commit: " + ids(event) + attempt(event));
            }
        });
    }

    /** The check of HLD-observability §1.1 for the event's partition, before its mark is touched. */
    private void checkUnrecordedSkip(InboxEvent event) {
        FailureMemory.Entry entry = failures.entryFor(event);
        if (failures.check(event, entry) != FailureMemory.Verdict.PASSED) {
            return;
        }
        Optional<Mark> mark = store.find(consumer, entry.key());
        boolean recorded;
        if (entry.kind() == FailureMemory.Kind.HELD) {
            recorded = mark.isPresent()
                    && (mark.get().recentIds().contains(entry.id()) || mark.get().mark() < entry.id());
        } else {
            recorded = mark.isPresent()
                    && (mark.get().mark() >= entry.id() || mark.get().skippedIds().contains(entry.id()));
        }
        failures.forget(event, entry);
        if (!recorded) {
            metrics.unrecordedSkip(consumer, entry.key().source());
            LOG.log(Level.WARNING, () -> "unrecorded skip: consumer=" + consumer + " source=" + entry.key().source()
                    + " id=" + entry.id() + " subject=" + entry.key().aggregateId() + " stream="
                    + entry.key().stream() + " partition=" + event.position().partition()
                    + " offset=" + entry.offset() + " attempts=" + entry.attempts());
        }
    }

    private String ids(InboxEvent event) {
        Position position = event.position();
        return "consumer=" + consumer + " source=" + event.source() + " id=" + event.id() + " subject="
                + event.aggregateId() + " stream=" + event.stream()
                + (position == null ? "" : " partition=" + position.partition() + " offset=" + position.offset());
    }

    /** The most a failure's message takes in the log line. */
    static final int MESSAGE_LIMIT = 300;

    /**
     * The exception's message as the last field of the line, quoted, on one line and at most
     * {@link #MESSAGE_LIMIT} characters: control characters become spaces, so a message can neither split the
     * line nor drive a terminal. Empty when there is no message.
     */
    static String message(Throwable e) {
        String text = e.getMessage();
        if (text == null || text.isBlank()) {
            return "";
        }
        String line = text.replaceAll("\\p{Cntrl}+", " ").strip();
        if (line.length() > MESSAGE_LIMIT) {
            line = line.substring(0, MESSAGE_LIMIT) + "...";
        }
        return " message=\"" + line.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private String attempt(InboxEvent event) {
        FailureMemory.Entry entry = failures.entryFor(event);
        return entry != null && entry.offset() == event.position().offset() ? " attempt=" + entry.attempts() : "";
    }

    /** Builds a {@link MarkInbox}; see {@link MarkInbox#builder}. */
    public static final class Builder {

        private final String consumer;
        private final MarkStore store;
        private final TransactionContext transactions;
        private int window = 8;
        private OrderViolationPolicy policy = OrderViolationPolicy.DISCARD;
        private InboxMetrics metrics = InboxMetrics.NOOP;
        private InboxSpanRecorder spans = InboxSpanRecorder.NOOP;

        private Builder(String consumer, MarkStore store, TransactionContext transactions) {
            this.consumer = Bounded.require(consumer, "consumer");
            this.store = Objects.requireNonNull(store, "store");
            this.transactions = Objects.requireNonNull(transactions, "transactions");
        }

        /**
         * How many recent ids each mark keeps for the diagnosis of HLD §3.2. Default 8.
         *
         * @param window at least 1
         * @return this builder
         * @throws IllegalArgumentException when {@code window} is below 1
         */
        public Builder window(int window) {
            if (window < 1) {
                throw new IllegalArgumentException("window must be at least 1: " + window);
            }
            this.window = window;
            return this;
        }

        /**
         * What to do with a probable ordering violation (HLD §4.1). Default {@code DISCARD}.
         *
         * @param policy the policy
         * @return this builder
         */
        public Builder orderViolationPolicy(OrderViolationPolicy policy) {
            this.policy = Objects.requireNonNull(policy, "policy");
            return this;
        }

        /**
         * Default {@link InboxMetrics#NOOP}.
         *
         * @param metrics the metrics adapter
         * @return this builder
         */
        public Builder metrics(InboxMetrics metrics) {
            this.metrics = Objects.requireNonNull(metrics, "metrics");
            return this;
        }

        /**
         * What runs around each {@code apply}: a span, the logging context (LLD-observability §2.1). Default
         * {@link InboxSpanRecorder#NOOP}; several are combined with {@link InboxSpanRecorder#composite}.
         *
         * @param spans the span recorder
         * @return this builder
         */
        public Builder spans(InboxSpanRecorder spans) {
            this.spans = Objects.requireNonNull(spans, "spans");
            return this;
        }

        /** @return the inbox */
        public MarkInbox build() {
            return new MarkInbox(this);
        }
    }
}
