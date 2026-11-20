package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.ContractTransactions;
import com.codingful.tandem.inbox.test.MarkStoreContract;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.SQLException;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** The store contract of {@code tandem-inbox-test}, run on {@link JdbcMarkStore} and {@link JdbcTransactions}. */
class JdbcMarkStoreContractIT extends AbstractPostgresIT {

    @Test
    void theStoreHonoursTheContract() {
        JdbcTransactions tx = new JdbcTransactions(TandemInboxTestContainer.dataSource());
        ContractTransactions transactions = new ContractTransactions() {
            @Override
            public <T> T commit(Supplier<T> work) {
                try {
                    return tx.call(connection -> work.get());
                } catch (SQLException e) {
                    throw new IllegalStateException("commit failed", e);
                }
            }

            @Override
            public <T> T rollback(Supplier<T> work) {
                Object[] result = new Object[1];
                try {
                    tx.call(connection -> {
                        result[0] = work.get();
                        tx.setRollbackOnly();
                        return null;
                    });
                    throw new IllegalStateException("the transaction was expected to roll back");
                } catch (TransactionRolledBackException expected) {
                    @SuppressWarnings("unchecked")
                    T value = (T) result[0];
                    return value;
                } catch (SQLException e) {
                    throw new IllegalStateException("rollback failed", e);
                }
            }
        };

        MarkStoreContract.of(new JdbcMarkStore(tx), transactions).verify();
    }
}
