package com.codingful.tandem.inbox.benchmark;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * The effect of every scenario (docs/LLD-benchmark.md §2), written in the transaction of the inbox: the
 * balance of a customer grows by the amount of the event, and a row in the ledger {@code bench_effect}
 * says the event was applied. The ledger's primary key is the identity of the event, so an effect applied
 * twice fails its transaction: a failure to count, not a number to compare.
 */
public final class Effect {

    /** The update of the balance. */
    public static final String UPDATE_BALANCE = "UPDATE bench_balance SET amount = amount + ? WHERE customer = ?";
    /** The row of the ledger. */
    public static final String INSERT_LEDGER =
            "INSERT INTO bench_effect (source, stream, subject, event_id) VALUES (?, ?, ?, ?)";

    private Effect() {
    }

    /**
     * Applies the effect on the connection of the caller's transaction.
     *
     * @param connection the connection of the transaction
     * @param source     the {@code ce_source} of the event
     * @param stream     the topic
     * @param subject    the aggregate
     * @param id         the {@code ce_id}
     * @param payload    the payload, as built by {@link Payloads#json}
     * @throws SQLException when a statement fails, or the customer does not exist
     */
    public static void apply(Connection connection, String source, String stream, String subject, long id,
                             byte[] payload) throws SQLException {
        Payloads.Parsed parsed = Payloads.parse(payload);
        try (PreparedStatement update = connection.prepareStatement(UPDATE_BALANCE)) {
            update.setLong(1, parsed.amount());
            update.setString(2, parsed.customer());
            if (update.executeUpdate() != 1) {
                throw new SQLException("no such customer: " + parsed.customer());
            }
        }
        try (PreparedStatement insert = connection.prepareStatement(INSERT_LEDGER)) {
            insert.setString(1, source);
            insert.setString(2, stream);
            insert.setString(3, subject);
            insert.setLong(4, id);
            insert.executeUpdate();
        }
    }
}
