package com.codingful.tandem.inbox.jdbc;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.port.MarkStore;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;

/**
 * The {@link MarkStore} on PostgreSQL (HLD-data-model §2, LLD-jdbc §3): one conditional upsert per
 * event, in the caller's transaction, reached through a {@link ConnectionSource}. A duplicate is
 * reported from the row the upsert locked. Thread safe; one instance serves every consumer name of its
 * database.
 *
 * <p>The first call checks the schema version in {@code tandem_inbox_meta}, once.
 */
public final class JdbcMarkStore implements MarkStore {

    /** The form of the conditional write; only the tests and the benchmark choose another. */
    enum Form { PLAIN, GUARDED }

    private final ConnectionSource connections;
    private final MarkEngine engine;
    private volatile boolean schemaChecked;

    /**
     * @param connections the connection of the caller's transaction
     * @throws NullPointerException when {@code connections} is {@code null}
     */
    public JdbcMarkStore(ConnectionSource connections) {
        this(connections, Form.PLAIN);
    }

    JdbcMarkStore(ConnectionSource connections, Form form) {
        this(connections, new PostgresEngine(Objects.requireNonNull(form, "form")));
    }

    JdbcMarkStore(ConnectionSource connections, MarkEngine engine) {
        this.connections = Objects.requireNonNull(connections, "connections");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public Advance advance(String consumer, InboxEvent event, int window) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(event, "event");
        if (window < 1) {
            throw new IllegalArgumentException("window must be at least 1: " + window);
        }
        try {
            return connections.withConnection(connection ->
                    engine.advance(connection, this::checkSchema, consumer, event, window));
        } catch (SQLException e) {
            throw new MarkStoreException("mark write failed: consumer=" + consumer + " source=" + event.source()
                    + " id=" + event.id() + " subject=" + event.aggregateId() + " stream=" + event.stream(), e);
        }
    }

    /**
     * Runs the schema check of the first use now, on the connection of the transaction current on the
     * calling thread, so an application can fail at startup instead of at its first record (HLD-data-model
     * §4). Idempotent: once the schema is accepted, later calls (and the first use) do not touch the database.
     *
     * @throws IllegalStateException when the schema is missing, not readable by the database user, or older
     *                               than this release needs
     * @throws MarkStoreException    when the database cannot be reached or does not answer
     */
    public void checkSchema() {
        try {
            connections.withConnection(connection -> {
                checkSchema(connection);
                return null;
            });
        } catch (SQLException e) {
            throw new MarkStoreException("schema check failed: the database could not be read", e);
        }
    }

    @Override
    public Optional<Mark> find(String consumer, MarkKey key) {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(key, "key");
        try {
            return connections.withConnection(connection -> {
                checkSchema(connection);
                return engine.find(connection, consumer, key);
            });
        } catch (SQLException e) {
            throw new MarkStoreException("mark read failed: consumer=" + consumer + " " + key, e);
        }
    }

    /** Fails fast on a missing or older schema (HLD-data-model §4), once per instance. */
    private void checkSchema(Connection connection) throws SQLException {
        if (!schemaChecked) {
            engine.checkSchema(connection);
            schemaChecked = true;
        }
    }
}
