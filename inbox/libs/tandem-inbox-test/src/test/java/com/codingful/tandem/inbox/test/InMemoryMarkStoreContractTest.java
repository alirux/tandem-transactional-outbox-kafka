package com.codingful.tandem.inbox.test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** {@link InMemoryMarkStore} passes the contract every store passes (LLD-test §7). */
class InMemoryMarkStoreContractTest {

    private final InMemoryTransactions transactions = new InMemoryTransactions();

    @Test
    void passesTheMarkStoreContract() {
        MarkStoreContract.of(new InMemoryMarkStore(transactions), new ContractTransactions() {
            @Override
            public <T> T commit(Supplier<T> work) {
                return transactions.call(work);
            }

            @Override
            public <T> T rollback(Supplier<T> work) {
                AtomicReference<T> result = new AtomicReference<>();
                try {
                    transactions.run(() -> {
                        result.set(work.get());
                        transactions.setRollbackOnly();
                    });
                } catch (IllegalStateException rolledBack) {
                    // the rollback asked for
                }
                return result.get();
            }
        }).verify();
    }

    @Test
    void refusesToWorkOutsideATransaction() {
        InMemoryMarkStore store = new InMemoryMarkStore(transactions);
        assertThatThrownBy(() -> store.find("c", new com.codingful.tandem.inbox.core.MarkKey("s", "t", "a")))
                .isInstanceOf(IllegalStateException.class);
    }
}
