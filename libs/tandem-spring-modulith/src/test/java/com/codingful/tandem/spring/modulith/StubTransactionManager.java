package com.codingful.tandem.spring.modulith;

import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;

/**
 * A real, resource-less transaction manager: it opens and closes transactions and marks them active as a
 * JDBC one would, so the write side's "must run inside a transaction" check sees the truth. It manages no
 * resource, so a rollback discarding the row is the integration test's to show.
 */
final class StubTransactionManager extends AbstractPlatformTransactionManager {

    private static final long serialVersionUID = 1L;

    private static final ThreadLocal<Boolean> OPEN = ThreadLocal.withInitial(() -> false);

    @Override
    protected Object doGetTransaction() {
        return new Object();
    }

    @Override
    protected boolean isExistingTransaction(Object transaction) {
        return OPEN.get();
    }

    @Override
    protected void doBegin(Object transaction, TransactionDefinition definition) {
        OPEN.set(true);
    }

    @Override
    protected void doCommit(DefaultTransactionStatus status) {
    }

    @Override
    protected void doRollback(DefaultTransactionStatus status) {
    }

    @Override
    protected void doCleanupAfterCompletion(Object transaction) {
        OPEN.set(false);
    }
}
