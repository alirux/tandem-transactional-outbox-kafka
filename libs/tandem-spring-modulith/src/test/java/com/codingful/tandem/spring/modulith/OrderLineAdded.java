package com.codingful.tandem.spring.modulith;

import org.springframework.modulith.events.Externalized;

/** Several events of one order, on the same topic and key as {@link OrderCompleted}, in the order they happen. */
@Externalized("orders::#{orderId()}")
record OrderLineAdded(String orderId, int line) {
}
