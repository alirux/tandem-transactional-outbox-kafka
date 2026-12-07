package com.codingful.tandem.sample.modulith.order;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The order module's API: plain Spring Modulith code. Each method changes the order's row and publishes an
 * ordinary Spring event in the same transaction. Nothing here names Tandem: the events marked
 * {@code @Externalized} reach the outbox because Spring Modulith hands them to Tandem's recorder, which
 * writes the outbox row on this same transaction's connection. The row commits with the order's change, or
 * neither does.
 */
@Service
public class OrderManagement {

    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;

    OrderManagement(JdbcClient jdbc, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.events = events;
    }

    @Transactional
    public void place(String orderId, String customer) {
        jdbc.sql("INSERT INTO sample_order (id, customer, lines, status) VALUES (?, ?, 0, 'PLACED')")
                .params(orderId, customer).update();
        events.publishEvent(new OrderPlaced(orderId, customer));
    }

    @Transactional
    public void addLine(String orderId, String product, int quantity) {
        // Updating the order's row first also serializes concurrent writers of this order, which is what
        // keeps their events in commit order (HLD-seq §3.3). No Tandem setting is needed for it.
        jdbc.sql("UPDATE sample_order SET lines = lines + 1 WHERE id = ? AND status = 'PLACED'")
                .param(orderId).update();
        events.publishEvent(new OrderLineAdded(orderId, product, quantity));
    }

    @Transactional
    public void complete(String orderId) {
        int lines = jdbc.sql("SELECT lines FROM sample_order WHERE id = ?").param(orderId).query(Integer.class).single();
        jdbc.sql("UPDATE sample_order SET status = 'COMPLETED' WHERE id = ?").param(orderId).update();
        events.publishEvent(new OrderCompleted(orderId, lines));
        if (lines == 0) {
            // The event above is already written to the outbox, in this transaction. Throwing rolls back the
            // order's change and the outbox row together: nothing is published for an order that was never
            // completed.
            throw new IllegalStateException("An order without lines cannot be completed orderId:" + orderId);
        }
    }
}
