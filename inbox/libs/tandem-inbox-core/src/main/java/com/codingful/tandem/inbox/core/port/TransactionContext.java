package com.codingful.tandem.inbox.core.port;

import java.util.function.Consumer;

/**
 * What the library needs to know of the caller's transaction, current on the calling thread (HLD §5.1,
 * LLD-core §3.5).
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface TransactionContext {

    /**
     * @throws IllegalStateException when no transaction is active on the calling thread
     */
    void requireActive();

    /**
     * Marks the current transaction so that it can only roll back.
     *
     * @throws IllegalStateException when no transaction is active
     */
    void setRollbackOnly();

    /**
     * Registers a callback run once, after the current transaction ends, outside it. A callback that
     * throws is logged and changes nothing.
     *
     * @param committed receives {@code true} after a commit, {@code false} after a rollback
     * @throws IllegalStateException when no transaction is active
     */
    void afterCompletion(Consumer<Boolean> committed);
}
