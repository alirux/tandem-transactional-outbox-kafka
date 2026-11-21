package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.test.ContractTransactions;
import java.sql.SQLException;
import java.util.function.Supplier;

/** The contract kits' transactions on {@link JdbcTransactions}. */
final class JdbcContractTransactions implements ContractTransactions {

    private final JdbcTransactions tx;

    JdbcContractTransactions(JdbcTransactions tx) {
        this.tx = tx;
    }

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
}
