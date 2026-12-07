package com.codingful.tandem.sample.modulith.order;

import org.springframework.modulith.events.Externalized;

/**
 * Published when an order is completed. It leaves the application like the other order events, and the
 * {@code shipping} module also listens to it inside the application: the two are independent.
 */
@Externalized("orders::#{orderId()}")
public record OrderCompleted(String orderId, int lines) {
}
