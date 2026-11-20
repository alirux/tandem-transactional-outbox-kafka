package com.codingful.tandem.inbox.sample.billing;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * <b>[CONSUMER]</b> The handler of the billing service, and <b>all its use of Tandem Inbox</b>: this is
 * the class to read first.
 *
 * <p>Two pieces, and nothing else:
 *
 * <ol>
 *   <li><b>Setup, once</b> (the constructor): the transactions on the billing database, the store of
 *       the marks in that same database, the envelope reader for Tandem's CloudEvents headers, and the
 *       inbox named {@code billing}.</li>
 *   <li><b>One call per record</b> ({@link #handle}): read the event, open a transaction, and let the
 *       inbox run the effect only if the event is new. The mark and the effect commit together.</li>
 * </ol>
 *
 * <p>The effect, {@link #credit}, is ordinary application code: it adds a paid order's amount to its
 * customer's balance. It is not idempotent on purpose; the inbox is what keeps it from running twice.
 *
 * <p>Everything around it (the poll loop, the offset commits, the narration) is in {@link BillingService}
 * and is plain Kafka client code.
 */
public final class BalanceHandler {

    private final JdbcTransactions transactions;
    private final EnvelopeReader reader;
    private final Inbox inbox;

    /**
     * Sets up Tandem Inbox for the billing service.
     *
     * @param dataSource the billing database, where the balances and the marks are
     */
    public BalanceHandler(DataSource dataSource) {
        // [TANDEM INBOX] Plain JDBC transactions on the billing database. The effect and the mark both
        // go through them, so they share one transaction.
        this.transactions = new JdbcTransactions(dataSource);
        // [TANDEM INBOX] Reads ce_id, ce_source and ce_subject from the Kafka headers Tandem publishes.
        this.reader = new CloudEventsReader();
        // [TANDEM INBOX] The inbox: one mark per aggregate, stored in the billing database. The name
        // "billing" owns the marks: choose it once, renaming it starts over.
        this.inbox = MarkInbox.builder("billing", new JdbcMarkStore(transactions), transactions).build();
    }

    /**
     * Applies one record: the balance changes at most once per event, however many times the record
     * is delivered.
     *
     * @param record a record of the order events
     * @return {@code APPLIED} the first time, {@code DUPLICATE} for a redelivery, {@code ORDER_VIOLATION}
     *         for an event that arrives late; in every case the transaction is committed and the offset
     *         may move on
     * @throws Exception when the record cannot be read or the effect fails; the transaction is rolled
     *                   back and the record must be retried in place
     */
    public Outcome handle(ConsumerRecord<String, byte[]> record) throws Exception {
        // [TANDEM INBOX] 1. The record's headers become an event: aggregate, stream and ce_id.
        InboxEvent event = reader.read(KafkaDelivery.of(record));
        // [TANDEM INBOX] 2. One transaction. 3. Inside it, the inbox compares the ce_id with the mark of
        // the aggregate: if it is new, it advances the mark and runs the effect; if not, it skips it.
        return transactions.call(connection ->
                inbox.apply(event, () -> credit(connection, "balance", record)));
    }

    // ------------------------------------------------------------------ the effect

    private static final Pattern CUSTOMER = Pattern.compile("\"customer\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern AMOUNT = Pattern.compile("\"amount\"\\s*:\\s*(\\d+)");

    /**
     * [CONSUMER] Adds the amount of a paid order to its customer's balance, on the connection of the
     * caller's transaction. Not idempotent. An {@code OrderPlaced} moves no money and does nothing.
     */
    static void credit(Connection connection, String table, ConsumerRecord<String, byte[]> record)
            throws SQLException {
        if (!isPaid(record)) {
            return;
        }
        String payload = new String(record.value(), StandardCharsets.UTF_8);
        Matcher customer = CUSTOMER.matcher(payload);
        Matcher amount = AMOUNT.matcher(payload);
        if (!customer.find() || !amount.find()) {
            throw new IllegalStateException("not an OrderPaid payload: " + payload);
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + table + " (customer, amount) VALUES (?, ?)"
                        + " ON CONFLICT (customer) DO UPDATE SET amount = " + table + ".amount + EXCLUDED.amount")) {
            statement.setString(1, customer.group(1));
            statement.setLong(2, Long.parseLong(amount.group(1)));
            statement.executeUpdate();
        }
    }

    static boolean isPaid(ConsumerRecord<String, byte[]> record) {
        var type = record.headers().lastHeader("ce_type");
        return type != null && new String(type.value(), StandardCharsets.UTF_8).endsWith("OrderPaid");
    }
}
