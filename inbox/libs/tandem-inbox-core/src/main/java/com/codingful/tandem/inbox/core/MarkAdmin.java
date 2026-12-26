package com.codingful.tandem.inbox.core;

import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The {@link InboxAdmin} over a {@link MarkAdminStore} (HLD-recovery §2, LLD-core §12.4): checks the
 * transaction and the arguments, lets the store write and record, logs each operation at {@code INFO}
 * with its operator and reason, and counts the skips. Thread safe.
 *
 * <pre>{@code
 * InboxAdmin admin = MarkAdmin.builder(markAdminStore, transactionContext).build();
 * transactions.run(connection -> admin.skip("billing", key, 42, new Audit("alice", "poison event, INC-7")));
 * }</pre>
 */
public final class MarkAdmin implements InboxAdmin {

    private static final Logger LOG = System.getLogger("com.codingful.tandem.inbox.core");

    private final MarkAdminStore store;
    private final TransactionContext transactions;
    private final int window;
    private final InboxMetrics metrics;

    private MarkAdmin(Builder builder) {
        this.store = builder.store;
        this.transactions = builder.transactions;
        this.window = builder.window;
        this.metrics = builder.metrics;
    }

    /**
     * @param store        the store side of the operations, in the store of the marks
     * @param transactions the caller's transactions
     * @return a builder with the window at 8 and no metrics
     * @throws NullPointerException when an argument is {@code null}
     */
    public static Builder builder(MarkAdminStore store, TransactionContext transactions) {
        return new Builder(store, transactions);
    }

    @Override
    public Optional<Mark> mark(String consumer, MarkKey key) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        return store.find(consumer, key);
    }

    @Override
    public Mark skip(String consumer, MarkKey key, long id, Audit audit) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(audit, "audit");
        Mark after = write(() -> store.skip(consumer, key, id, window, audit));
        transactions.afterCompletion(committed -> {
            if (committed) {
                metrics.skipped(consumer, key.source());
            }
        });
        LOG.log(Level.INFO, () -> "skip: consumer=" + consumer + " source=" + key.source() + " stream="
                + key.stream() + " subject=" + key.aggregateId() + " id=" + id + " mark=" + after.mark()
                + audit(audit));
        return after;
    }

    @Override
    public long reset(MarkSelector selector, long fromId, Audit audit) {
        transactions.requireActive();
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(audit, "audit");
        long mark = markBelow(fromId);
        long changed = write(() -> store.reset(selector, mark, audit));
        LOG.log(Level.INFO, () -> "reset: " + selector(selector) + " fromId=" + fromId + " mark=" + mark
                + " changed=" + changed + audit(audit));
        return changed;
    }

    @Override
    public long resetDryRun(MarkSelector selector, long fromId) {
        transactions.requireActive();
        Objects.requireNonNull(selector, "selector");
        long mark = markBelow(fromId);
        long count = store.countAbove(selector, mark);
        LOG.log(Level.DEBUG, () -> "reset dry run: " + selector(selector) + " fromId=" + fromId + " would change="
                + count);
        return count;
    }

    @Override
    public long deleteMarks(String consumer, Audit audit) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        Objects.requireNonNull(audit, "audit");
        long removed = write(() -> store.delete(consumer, audit));
        LOG.log(Level.INFO, () -> "delete marks: consumer=" + consumer + " removed=" + removed + audit(audit));
        return removed;
    }

    @Override
    public long deleteMarksDryRun(String consumer) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        long count = store.count(consumer);
        LOG.log(Level.DEBUG, () -> "delete marks dry run: consumer=" + consumer + " would remove=" + count);
        return count;
    }

    @Override
    public List<Operation> operations(String consumer, long beforeId, int limit) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        if (limit < 1 || limit > MAX_OPERATIONS) {
            throw new IllegalArgumentException("limit must be 1 to " + MAX_OPERATIONS + ": " + limit);
        }
        return List.copyOf(store.operations(consumer, beforeId, limit));
    }

    @Override
    public Optional<Instant> lastWrite(MarkSelector selector) {
        transactions.requireActive();
        Objects.requireNonNull(selector, "selector");
        return store.lastWrite(selector);
    }

    @Override
    public Optional<Instant> lastWrite(String consumer) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        return store.lastWrite(consumer);
    }

    @Override
    public MarkSummary summary(String consumer) {
        transactions.requireActive();
        Bounded.require(consumer, "consumer");
        return store.summary(consumer);
    }

    /** A write of the store; a failure marks the transaction rollback only, as in {@code apply}. */
    private <T> T write(Supplier<T> write) {
        try {
            return write.get();
        } catch (RuntimeException | Error e) {
            transactions.setRollbackOnly();
            throw e;
        }
    }

    private static long markBelow(long fromId) {
        if (fromId == Long.MIN_VALUE) {
            throw new IllegalArgumentException("fromId must be above Long.MIN_VALUE");
        }
        return fromId - 1;
    }

    private static String selector(MarkSelector selector) {
        return "consumer=" + selector.consumer() + " source=" + selector.source()
                + (selector.stream() == null ? "" : " stream=" + selector.stream())
                + (selector.aggregateId() == null ? "" : " subject=" + selector.aggregateId());
    }

    private static String audit(Audit audit) {
        return " operator=" + audit.operator() + " reason=" + audit.reason();
    }

    /** Builds a {@link MarkAdmin}; see {@link MarkAdmin#builder}. */
    public static final class Builder {

        private final MarkAdminStore store;
        private final TransactionContext transactions;
        private int window = 8;
        private InboxMetrics metrics = InboxMetrics.NOOP;

        private Builder(MarkAdminStore store, TransactionContext transactions) {
            this.store = Objects.requireNonNull(store, "store");
            this.transactions = Objects.requireNonNull(transactions, "transactions");
        }

        /**
         * How many recent ids a skip keeps; the inbox's window. Default 8.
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
         * Default {@link InboxMetrics#NOOP}.
         *
         * @param metrics the metrics adapter
         * @return this builder
         */
        public Builder metrics(InboxMetrics metrics) {
            this.metrics = Objects.requireNonNull(metrics, "metrics");
            return this;
        }

        /** @return the admin */
        public MarkAdmin build() {
            return new MarkAdmin(this);
        }
    }
}
