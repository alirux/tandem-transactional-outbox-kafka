package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link MarkAdminStore} on PostgreSQL and on MySQL 8.4 and 9.7 (HLD-recovery §2, LLD-jdbc §10): the skip, the
 * reset and the delete of the marks, each recorded in {@code tandem_inbox_operation} in the caller's transaction,
 * reached through a {@link ConnectionSource}. Thread safe; one instance serves every consumer name of
 * its database.
 *
 * <pre>{@code
 * InboxAdmin admin = MarkAdmin.builder(new JdbcMarkAdminStore(transactions), transactions).build();
 * }</pre>
 *
 * <p>The first call recognises the database and checks its schema, as {@link JdbcMarkStore} does.
 */
public final class JdbcMarkAdminStore implements MarkAdminStore {

    private final ConnectionSource connections;
    private final DetectedEngine detected = new DetectedEngine();

    /**
     * @param connections the connection of the caller's transaction
     * @throws NullPointerException when {@code connections} is {@code null}
     */
    public JdbcMarkAdminStore(ConnectionSource connections) {
        this.connections = Objects.requireNonNull(connections, "connections");
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        return work("mark read failed: consumer=" + consumer + " " + key,
                (engine, connection) -> engine.find(connection, consumer, key));
    }

    @Override
    public Mark skip(String consumer, MarkKey key, long id, int window, Audit audit) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(audit, "audit");
        if (window < 1) {
            throw new IllegalArgumentException("window must be at least 1: " + window);
        }
        return work("skip failed: consumer=" + consumer + " " + key + " id=" + id, (engine, connection) -> {
            MarkEngine.Skipped skipped = engine.skip(connection, consumer, key, id, startingValue(id), window);
            engine.record(connection, new MarkEngine.OperationRow("SKIP", consumer,
                    MarkSelector.aggregate(consumer, key), id, skipped.before(), skipped.after().mark(), 1, audit,
                    skipped.after().updatedAt()));
            return skipped.after();
        });
    }

    @Override
    public long reset(MarkSelector selector, long mark, Audit audit) {
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(audit, "audit");
        return work("reset failed: " + selector + " mark=" + mark, (engine, connection) -> {
            Long markBefore = selector.isAggregate()
                    ? engine.findForUpdate(connection, selector.consumer(), selector.key()).map(Mark::mark).orElse(null)
                    : null;
            long changed = engine.reset(connection, selector, mark);
            Long markAfter = !selector.isAggregate() ? Long.valueOf(mark)
                    : markBefore == null ? null : Long.valueOf(Math.min(markBefore, mark));
            engine.record(connection, new MarkEngine.OperationRow("RESET", selector.consumer(), selector, mark + 1,
                    markBefore, markAfter, changed, audit, null));
            return changed;
        });
    }

    @Override
    public long countAbove(MarkSelector selector, long mark) {
        Objects.requireNonNull(selector, "selector");
        return work("count failed: " + selector + " mark=" + mark, (engine, connection) ->
                engine.countAbove(connection, selector, mark));
    }

    @Override
    public long delete(String consumer, Audit audit) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(audit, "audit");
        return work("delete failed: consumer=" + consumer, (engine, connection) -> {
            long removed = engine.delete(connection, consumer);
            engine.record(connection, new MarkEngine.OperationRow("DELETE", consumer, null, null, null, null, removed,
                    audit, null));
            return removed;
        });
    }

    @Override
    public long count(String consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return work("count failed: consumer=" + consumer, (engine, connection) -> engine.count(connection, consumer));
    }

    @Override
    public List<Operation> operations(String consumer, long beforeId, int limit) {
        Objects.requireNonNull(consumer, "consumer");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1: " + limit);
        }
        return work("operations read failed: consumer=" + consumer, (engine, connection) ->
                engine.operations(connection, consumer, beforeId, limit));
    }

    @Override
    public Optional<Instant> lastWrite(MarkSelector selector) {
        Objects.requireNonNull(selector, "selector");
        return work("last write read failed: " + selector,
                (engine, connection) -> engine.lastWrite(connection, selector));
    }

    @Override
    public Optional<Instant> lastWrite(String consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return work("last write read failed: consumer=" + consumer, (engine, connection) ->
                engine.lastWrite(connection, consumer));
    }

    @Override
    public MarkSummary summary(String consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return work("summary read failed: consumer=" + consumer,
                (engine, connection) -> engine.summary(connection, consumer));
    }

    /** A piece of work on the engine of the connection's database. */
    private interface EngineWork<T> {
        T run(MarkEngine engine, Connection connection) throws SQLException;
    }

    private <T> T work(String failure, EngineWork<T> work) {
        try {
            return connections.withConnection(connection -> {
                detected.checkSchema(connection);
                return work.run(detected.on(connection), connection);
            });
        } catch (SQLException e) {
            throw new MarkStoreException(failure, e);
        }
    }

    /** The mark of an aggregate with only skipped events, "nothing applied" (LLD-core §12.2). */
    private static long startingValue(long skippedId) {
        if (skippedId > 0) {
            return 0;
        }
        return skippedId == Long.MIN_VALUE ? skippedId : skippedId - 1;
    }
}
