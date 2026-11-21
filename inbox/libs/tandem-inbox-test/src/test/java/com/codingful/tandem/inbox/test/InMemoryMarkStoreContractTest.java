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
        MarkStoreContract.of(new InMemoryMarkStore(transactions), contractTransactions()).verify();
    }

    @Test
    void passesTheMarkAdminStoreContract() {
        InMemoryMarkStore store = new InMemoryMarkStore(transactions);
        MarkAdminStoreContract.of(store, store, contractTransactions()).verify();
    }

    @Test
    void recordsEachOperationAndForgetsARolledBackOne() {
        InMemoryMarkStore store = new InMemoryMarkStore(transactions);
        com.codingful.tandem.inbox.core.MarkKey key = new com.codingful.tandem.inbox.core.MarkKey("s", "t", "a");
        com.codingful.tandem.inbox.core.Audit audit = new com.codingful.tandem.inbox.core.Audit("alice", "test");
        transactions.call(() -> store.skip("c", key, 4, 8, audit));
        transactions.call(() -> store.reset(com.codingful.tandem.inbox.core.MarkSelector.source("c", "s"), 1, audit));
        contractTransactions().rollback(() -> store.delete("c", audit));
        org.assertj.core.api.Assertions.assertThat(store.operations())
                .extracting(InMemoryMarkStore.Operation::kind, InMemoryMarkStore.Operation::eventId,
                        InMemoryMarkStore.Operation::markBefore, InMemoryMarkStore.Operation::markAfter,
                        InMemoryMarkStore.Operation::marksChanged)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("SKIP", 4L, null, 4L, 1L),
                        org.assertj.core.groups.Tuple.tuple("RESET", 2L, null, 1L, 1L));
    }

    private ContractTransactions contractTransactions() {
        return new ContractTransactions() {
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
        };
    }

    @Test
    void refusesToWorkOutsideATransaction() {
        InMemoryMarkStore store = new InMemoryMarkStore(transactions);
        assertThatThrownBy(() -> store.find("c", new com.codingful.tandem.inbox.core.MarkKey("s", "t", "a")))
                .isInstanceOf(IllegalStateException.class);
    }
}
