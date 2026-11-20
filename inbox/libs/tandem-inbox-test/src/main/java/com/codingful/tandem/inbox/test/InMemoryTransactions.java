package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Transactions in memory for unit tests (LLD-test §1), with the steps of {@code JdbcTransactions}:
 * rollback on an exception, rollback only, completion callbacks, no nesting. One transaction at a time:
 * a lock held from begin to end makes them serial by construction.
 */
public final class InMemoryTransactions implements TransactionContext {

    private static final System.Logger LOG = System.getLogger("com.codingful.tandem.inbox.test");

    private final ReentrantLock serial = new ReentrantLock();
    private final ThreadLocal<Tx> current = new ThreadLocal<>();

    /** A transaction in progress. */
    static final class Tx {
        final List<Runnable> undo = new ArrayList<>();
        final List<Consumer<Boolean>> callbacks = new ArrayList<>();
        boolean rollbackOnly;
    }

    /** Creates the transactions; none is active. */
    public InMemoryTransactions() {
    }

    /**
     * Runs {@code work} in a new transaction.
     *
     * @param work the unit of work
     * @throws IllegalStateException when a transaction is already active on this thread, or when the
     *                               work returned but the transaction was rollback only
     */
    public void run(Runnable work) {
        Objects.requireNonNull(work, "work");
        call(() -> {
            work.run();
            return null;
        });
    }

    /**
     * Runs {@code work} in a new transaction and returns its result.
     *
     * @param work the unit of work
     * @param <T>  the result type
     * @return what {@code work} returned
     * @throws IllegalStateException when a transaction is already active on this thread, or when the
     *                               work returned but the transaction was rollback only
     */
    public <T> T call(Supplier<T> work) {
        Objects.requireNonNull(work, "work");
        if (current.get() != null) {
            throw new IllegalStateException("a transaction is already active on this thread");
        }
        serial.lock();
        Tx tx = new Tx();
        current.set(tx);
        boolean committed = false;
        try {
            T result;
            try {
                result = work.get();
            } catch (RuntimeException | Error e) {
                rollback(tx);
                throw e;
            }
            if (tx.rollbackOnly) {
                rollback(tx);
                throw new IllegalStateException("transaction rolled back: it was marked rollback only");
            }
            committed = true;
            return result;
        } finally {
            current.remove();
            serial.unlock();
            for (Consumer<Boolean> callback : tx.callbacks) {
                try {
                    callback.accept(committed);
                } catch (RuntimeException e) {
                    LOG.log(Level.WARNING, "completion callback failed", e);
                }
            }
        }
    }

    private static void rollback(Tx tx) {
        for (int i = tx.undo.size() - 1; i >= 0; i--) {
            tx.undo.get(i).run();
        }
    }

    /** The active transaction, or an {@code IllegalStateException}. */
    Tx active() {
        Tx tx = current.get();
        if (tx == null) {
            throw new IllegalStateException("no transaction is active on this thread");
        }
        return tx;
    }

    @Override
    public void requireActive() {
        active();
    }

    @Override
    public void setRollbackOnly() {
        active().rollbackOnly = true;
    }

    @Override
    public void afterCompletion(Consumer<Boolean> committed) {
        active().callbacks.add(Objects.requireNonNull(committed, "committed"));
    }

    /** @return whether the current transaction is rollback only; {@code false} with none */
    public boolean isRollbackOnly() {
        Tx tx = current.get();
        return tx != null && tx.rollbackOnly;
    }
}
