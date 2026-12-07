package com.codingful.tandem.sample.modulith.shipping;

import org.springframework.modulith.events.Externalized;

/**
 * Published when shipping schedules a shipment. {@code @Externalized} with no value is Spring Modulith's
 * default: the topic is the type's name relative to the application's package
 * ({@code shipping.ShipmentScheduled}), and there is no key. Tandem delivers such an event without an order
 * relative to any other, each as an aggregate of its own (HLD-spring-modulith §7).
 */
@Externalized
public record ShipmentScheduled(String orderId, String carrier) {
}
