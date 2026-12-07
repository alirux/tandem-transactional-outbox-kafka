package com.codingful.tandem.sample.modulith.order;

import org.springframework.modulith.events.Externalized;

/** Published for every line added to an order: same topic, same key, so it is ordered with the others. */
@Externalized("orders::#{orderId()}")
public record OrderLineAdded(String orderId, String product, int quantity) {
}
