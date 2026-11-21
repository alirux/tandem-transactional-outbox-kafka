package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.port.MarkStore;

/**
 * Reaches the guarded form of the conditional write (docs/LLD-benchmark.md §1, HLD-data-model §5) from the
 * benchmark. It is placed in the package of {@link JdbcMarkStore} on purpose: the library gains no public
 * type for a form that is not the default, and calls its package private constructor.
 */
public final class BenchmarkStores {

    private BenchmarkStores() {
    }

    /**
     * @param connections the connection source of the caller's transaction
     * @return a mark store that writes with the guarded form
     */
    public static MarkStore guarded(ConnectionSource connections) {
        return new JdbcMarkStore(connections, JdbcMarkStore.Form.GUARDED);
    }

    /**
     * @param connections the connection source of the caller's transaction
     * @return a mark store that writes with the plain form, the default
     */
    public static MarkStore plain(ConnectionSource connections) {
        return new JdbcMarkStore(connections);
    }
}
