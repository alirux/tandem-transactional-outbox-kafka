package com.codingful.tandem.inbox.test;

import java.util.function.Supplier;

/**
 * How {@link MarkStoreContract} runs work in a new transaction of the store under test (LLD-test §3).
 *
 * <p><b>SPI:</b> the adapter author implements this interface and the contract calls it. A method
 * added in a minor version is always {@code default} (HLD-api-stability §2).
 */
public interface ContractTransactions {

    /**
     * @param work the work, run in a new transaction that then commits
     * @param <T>  the result type
     * @return what {@code work} returned
     */
    <T> T commit(Supplier<T> work);

    /**
     * @param work the work, run in a new transaction that then rolls back
     * @param <T>  the result type
     * @return what {@code work} returned
     */
    <T> T rollback(Supplier<T> work);
}
