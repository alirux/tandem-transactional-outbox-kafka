package com.codingful.tandem.sample.modulith.order;

import org.springframework.modulith.events.Externalized;

/**
 * Published when an order is placed. {@code @Externalized} is Spring Modulith's own annotation: the event
 * leaves the application on the {@code orders} topic, keyed by its order id. With Tandem behind the
 * externalization, the key is also the aggregate: every event of one order is published in the order the
 * transactions that wrote them committed.
 */
@Externalized("orders::#{orderId()}")
public record OrderPlaced(String orderId, String customer) {
}
