package com.codingful.tandem.inbox.admin.internal;

import java.util.function.Supplier;

/**
 * How the controllers run an operation in a transaction, which {@code InboxAdmin} requires: read only for the
 * reads, read and write for the writes. On Spring, {@link SpringAdminTransactions}.
 */
public interface AdminTransactions {

    /**
     * @param work the read
     * @param <T>  its result
     * @return what {@code work} returned
     */
    <T> T read(Supplier<T> work);

    /**
     * @param work the write, rolled back when it throws
     * @param <T>  its result
     * @return what {@code work} returned
     */
    <T> T write(Supplier<T> work);
}
