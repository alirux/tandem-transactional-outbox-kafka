package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.port.TransactionContext;
import com.codingful.tandem.inbox.jdbc.ConnectionSource;
import com.codingful.tandem.inbox.jdbc.TransactionRolledBackException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * The join with Spring's transaction (LLD-spring §2.1): the {@link TransactionContext} and the
 * {@link ConnectionSource} of an application on Spring. The mark is written on the connection Spring
 * bound for the {@code DataSource}, so it commits and rolls back with the handler's effect.
 *
 * <pre>{@code
 * SpringTransactions transactions = new SpringTransactions(dataSource);
 * }</pre>
 *
 * <p>It works with any transaction manager that binds a JDBC connection for the {@code DataSource}:
 * {@code DataSourceTransactionManager}, {@code JdbcTransactionManager}, or {@code JpaTransactionManager}
 * given the {@code DataSource}. A caller that catches the inbox's exception and returns normally gets a
 * rollback and a {@link TransactionRolledBackException} from the commit, so the record is retried and
 * never acknowledged with its effect undone.
 */
public final class SpringTransactions implements TransactionContext, ConnectionSource {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring");

    private final DataSource dataSource;

    /**
     * @param dataSource the {@code DataSource} the transaction manager is configured with
     * @throws NullPointerException when {@code dataSource} is {@code null}
     */
    public SpringTransactions(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public void requireActive() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("no Spring transaction is active on this thread: call the inbox"
                    + " inside a @Transactional method or a TransactionTemplate");
        }
    }

    /** Registers once per transaction a synchronization whose {@code beforeCommit} throws. */
    @Override
    public void setRollbackOnly() {
        requireActive();
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof RollbackOnly) {
                return;
            }
        }
        TransactionSynchronizationManager.registerSynchronization(new RollbackOnly());
    }

    @Override
    public void afterCompletion(Consumer<Boolean> committed) {
        Objects.requireNonNull(committed, "committed");
        requireActive();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                try {
                    committed.accept(status == STATUS_COMMITTED);
                } catch (RuntimeException e) {
                    LOG.warn("a completion callback failed: {}", e.getClass().getName(), e);
                }
            }
        });
    }

    /**
     * @throws IllegalStateException when no transaction is active, or when the connection is in auto commit
     *         because the active transaction belongs to another {@code DataSource}
     */
    @Override
    public <T> T withConnection(SqlWork<T> work) throws SQLException {
        requireActive();
        Connection connection = DataSourceUtils.getConnection(dataSource);
        try {
            if (connection.getAutoCommit()) {
                throw new IllegalStateException("the active Spring transaction is not bound to this DataSource:"
                        + " the mark would be written outside it");
            }
            return work.run(connection);
        } finally {
            DataSourceUtils.releaseConnection(connection, dataSource);
        }
    }

    /** Makes a commit after a failed attempt fail, whatever the transaction manager. */
    private static final class RollbackOnly implements TransactionSynchronization {
        @Override
        public void beforeCommit(boolean readOnly) {
            throw new TransactionRolledBackException("transaction rolled back: it was marked rollback only");
        }
    }
}
