package com.codingful.tandem.inbox.sample.spring.orders;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.spring.producer.TransactionalOutboxTemplate;
import java.nio.charset.StandardCharsets;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * <b>[PRODUCER]</b> The orders service: it keeps its orders in its own database and tells the world about
 * them with Tandem.
 *
 * <p>Each method is one transaction that does two writes: the order row, and the event in Tandem's
 * outbox table. They commit together or not at all, so there is never an order without its event, nor
 * an event without its order. Tandem's relay, started by its Spring module, publishes the events to Kafka
 * later.
 *
 * <p>Two things here are what Tandem Inbox asks of a producer (guide chapter "Tandem and Tandem Inbox
 * Together"):
 *
 * <ul>
 *   <li><b>Serialized writers</b>: every event is written with {@code lockedWrite()}, so two
 *       transactions writing to the same order wait for each other and the outbox ids of an order
 *       follow the order of the commits.</li>
 *   <li><b>Ids that never go back</b>: the ids are Tandem's outbox ids, a sequence of the database. The
 *       example never restores the database from a backup, which is the one thing that would break it.</li>
 * </ul>
 */
@Service
public class OrderService {

    private final JdbcTemplate jdbc;
    private final TransactionalOutboxTemplate outbox;

    OrderService(JdbcTemplate jdbc, TransactionalOutboxTemplate outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /**
     * Places an order: the order row and the {@code OrderPlaced} event, in one transaction.
     *
     * @param orderId  the order, which is the aggregate of its events
     * @param customer the customer who pays it
     * @param amount   what the customer pays
     * @return the outbox id of the event, which the relay publishes as its {@code ce_id}
     */
    public long place(String orderId, String customer, long amount) {
        outbox.executeWithoutResult(events -> {
            jdbc.update("INSERT INTO orders (id, customer, amount, status) VALUES (?, ?, ?, 'PLACED')",
                    orderId, customer, amount);
            events.add(event(orderId, "OrderPlaced", customer, amount));
        });
        return lastOutboxId(orderId);
    }

    /**
     * Pays an order: the status change and the {@code OrderPaid} event, in one transaction.
     *
     * @param orderId the order to pay
     * @return the outbox id of the event, which the relay publishes as its {@code ce_id}
     */
    public long pay(String orderId) {
        outbox.executeWithoutResult(events -> {
            var order = jdbc.queryForMap("SELECT customer, amount FROM orders WHERE id = ? FOR UPDATE", orderId);
            jdbc.update("UPDATE orders SET status = 'PAID' WHERE id = ?", orderId);
            events.add(event(orderId, "OrderPaid", (String) order.get("customer"), (Long) order.get("amount")));
        });
        return lastOutboxId(orderId);
    }

    private static OutboxMessage event(String orderId, String type, String customer, long amount) {
        // Hand rolled JSON keeps the example free of a library; a real service uses its serializer.
        String json = "{\"orderId\":\"" + orderId + "\",\"customer\":\"" + customer + "\",\"amount\":" + amount + "}";
        return OutboxMessage.builder()
                .aggregateId(orderId)
                .aggregateType("Order")   // the default router publishes it on the topic order-topic
                .type(type)
                .unsequenced()            // the order of the events is the order of the outbox ids
                .lockedWrite()            // serialized writers: what the mark of Tandem Inbox relies on
                .payload(json.getBytes(StandardCharsets.UTF_8))
                .contentType("application/json")
                .build();
    }

    /**
     * [DEMO-ONLY] The id of the event just written for {@code orderId}, so that the narration can print
     * the {@code ce_id} the consumer will see. A real service has no need of it.
     */
    private long lastOutboxId(String orderId) {
        Long id = jdbc.queryForObject("SELECT max(id) FROM tandem_outbox WHERE aggregate_id = ?", Long.class, orderId);
        return id == null ? -1 : id;
    }
}
