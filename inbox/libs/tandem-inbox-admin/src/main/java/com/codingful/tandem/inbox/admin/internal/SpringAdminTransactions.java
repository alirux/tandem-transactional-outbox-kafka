package com.codingful.tandem.inbox.admin.internal;

import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** {@link AdminTransactions} on the application's transaction manager, a new transaction per request. */
public final class SpringAdminTransactions implements AdminTransactions {

    private final TransactionTemplate reads;
    private final TransactionTemplate writes;

    /**
     * @param transactionManager the application's transaction manager
     */
    public SpringAdminTransactions(PlatformTransactionManager transactionManager) {
        Objects.requireNonNull(transactionManager, "transactionManager");
        this.reads = new TransactionTemplate(transactionManager);
        this.reads.setReadOnly(true);
        this.writes = new TransactionTemplate(transactionManager);
    }

    @Override
    public <T> T read(Supplier<T> work) {
        return reads.execute(status -> work.get());
    }

    @Override
    public <T> T write(Supplier<T> work) {
        return writes.execute(status -> work.get());
    }
}
