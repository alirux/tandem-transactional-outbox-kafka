package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import javax.sql.DataSource;

/**
 * Plain JDBC transactions bound to the calling thread, for an application without a framework
 * (HLD §5.1, LLD-jdbc §5): the {@link TransactionContext} and the {@link ConnectionSource} of the plain
 * tier. The isolation level is the {@code DataSource}'s; READ COMMITTED is the expected one.
 *
 * <pre>{@code
 * transactions.run(connection -> inbox.apply(event, () -> invoices.record(connection, payload)));
 * }</pre>
 */
public final class JdbcTransactions implements TransactionContext, ConnectionSource {

    private static final System.Logger LOG = System.getLogger("com.codingful.tandem.inbox.jdbc");

    private final DataSource dataSource;
    private final ThreadLocal<Tx> current = new ThreadLocal<>();

    private static final class Tx {
        final Connection connection;
        final List<Consumer<Boolean>> callbacks = new ArrayList<>();
        boolean rollbackOnly;

        Tx(Connection connection) {
            this.connection = connection;
        }
    }

    /**
     * A unit of work that returns nothing.
     */
    @FunctionalInterface
    public interface Work {
        /**
         * @param connection the connection of the transaction, kept open until it ends
         * @throws SQLException when a statement fails
         */
        void run(Connection connection) throws SQLException;
    }

    /**
     * @param dataSource where the connections come from
     * @throws NullPointerException when {@code dataSource} is {@code null}
     */
    public JdbcTransactions(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Runs {@code work} in a new transaction: commit when it returns, rollback when it throws or the
     * transaction was marked rollback only.
     *
     * @param work the unit of work
     * @throws SQLException                    when the work, the commit or the connection fails
     * @throws TransactionRolledBackException  when the work returned but the transaction was rollback only
     * @throws IllegalStateException           when a transaction is already active on this thread
     */
    public void run(Work work) throws SQLException {
        Objects.requireNonNull(work, "work");
        call(connection -> {
            work.run(connection);
            return null;
        });
    }

    /**
     * Runs {@code work} in a new transaction and returns its result; otherwise as {@link #run}.
     *
     * @param work the unit of work
     * @param <T>  the result type
     * @return what {@code work} returned
     * @throws SQLException                    when the work, the commit or the connection fails
     * @throws TransactionRolledBackException  when the work returned but the transaction was rollback only
     * @throws IllegalStateException           when a transaction is already active on this thread
     */
    public <T> T call(SqlWork<T> work) throws SQLException {
        Objects.requireNonNull(work, "work");
        if (current.get() != null) {
            throw new IllegalStateException("a transaction is already active on this thread");
        }
        boolean committed = false;
        Tx tx = null;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            tx = new Tx(connection);
            current.set(tx);
            try {
                T result;
                try {
                    result = work.run(connection);
                } catch (SQLException | RuntimeException | Error e) {
                    rollbackQuietly(connection, e);
                    throw e;
                }
                if (tx.rollbackOnly) {
                    connection.rollback();
                    throw new TransactionRolledBackException("transaction rolled back: it was marked rollback only");
                }
                connection.commit();
                committed = true;
                return result;
            } finally {
                current.remove();
            }
        } finally {
            if (tx != null) {
                complete(tx, committed);
            }
        }
    }

    private static void rollbackQuietly(Connection connection, Throwable cause) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            cause.addSuppressed(e);
        }
    }

    private static void complete(Tx tx, boolean committed) {
        for (Consumer<Boolean> callback : tx.callbacks) {
            try {
                callback.accept(committed);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "a completion callback failed: " + e.getClass().getName(), e);
            }
        }
    }

    private Tx active() {
        Tx tx = current.get();
        if (tx == null) {
            throw new IllegalStateException("no transaction is active on this thread: call apply inside run or call");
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

    @Override
    public <T> T withConnection(SqlWork<T> work) throws SQLException {
        return work.run(active().connection);
    }
}
