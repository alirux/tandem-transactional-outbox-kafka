package com.codingful.tandem.inbox.sample.spring.billing;

import com.codingful.tandem.inbox.spring.TransactionalInbox;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * <b>[CONSUMER]</b> The listener of the billing service, and <b>all its use of Tandem Inbox</b>: this is
 * the class to read first.
 *
 * <p>One annotation, {@link TransactionalInbox}, next to {@code @KafkaListener}. It makes the method run in
 * a transaction, only for an event the inbox has not seen: a redelivered record, or one read again from
 * the start of the topic, is recognised by its {@code ce_id} and skipped, and the method does not run.
 * The mark and the effect commit together. The inbox is named after the consumer group, {@code billing}:
 * choose it once, renaming it starts over.
 *
 * <p>The effect, {@link #credit}, is ordinary application code: it adds a paid order's amount to its
 * customer's balance. It is not idempotent on purpose; the inbox is what keeps it from running twice.
 */
@Component
public class BalanceListener {

    private final JdbcTemplate jdbc;

    BalanceListener(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Applies one record: the balance changes at most once per event, however many times the record is
     * delivered. An exception rolls the transaction back and the record is retried in place.
     *
     * @param record a record of the order events
     */
    @KafkaListener(topics = "order-topic", groupId = "billing")
    @TransactionalInbox
    public void on(ConsumerRecord<String, byte[]> record) {
        credit(jdbc, "balance", record);
    }

    // ------------------------------------------------------------------ the effect

    private static final Pattern CUSTOMER = Pattern.compile("\"customer\"\\s*:\\s*\"([^\"]+)\"");
    private static final Pattern AMOUNT = Pattern.compile("\"amount\"\\s*:\\s*(\\d+)");

    /** [DEMO-ONLY] The customer whose payments billing refuses: the live mode's poison event. */
    public static final String POISON = "mallory";

    /**
     * Adds the amount of a paid order to its customer's balance. Not idempotent. An {@code OrderPlaced}
     * moves no money and does nothing.
     */
    static void credit(JdbcTemplate jdbc, String table, ConsumerRecord<String, byte[]> record) {
        var type = record.headers().lastHeader("ce_type");
        if (type == null || !new String(type.value(), StandardCharsets.UTF_8).endsWith("OrderPaid")) {
            return;
        }
        String payload = new String(record.value(), StandardCharsets.UTF_8);
        Matcher customer = CUSTOMER.matcher(payload);
        Matcher amount = AMOUNT.matcher(payload);
        if (!customer.find() || !amount.find()) {
            throw new IllegalStateException("not an OrderPaid payload: " + payload);
        }
        // [DEMO-ONLY] A poison event for the live mode: the payment of a customer billing refuses fails at
        // every attempt, as a payload a real handler cannot apply would, and holds its partition.
        if (POISON.equals(customer.group(1))) {
            throw new IllegalStateException("billing refuses customer " + POISON + ": a poison event");
        }
        jdbc.update("INSERT INTO " + table + " (customer, amount) VALUES (?, ?)"
                        + " ON CONFLICT (customer) DO UPDATE SET amount = " + table + ".amount + EXCLUDED.amount",
                customer.group(1), Long.parseLong(amount.group(1)));
    }
}
