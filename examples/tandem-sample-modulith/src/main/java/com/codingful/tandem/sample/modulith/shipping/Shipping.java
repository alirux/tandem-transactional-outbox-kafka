package com.codingful.tandem.sample.modulith.shipping;

import com.codingful.tandem.sample.modulith.order.OrderCompleted;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.modulith.events.ApplicationModuleListener;
import org.springframework.stereotype.Service;

/**
 * The shipping module reacts to a completed order inside the application, the Spring Modulith way.
 *
 * <p>{@code @ApplicationModuleListener} runs after the order's transaction commits, asynchronously, in a
 * transaction of its own. Spring Modulith's Event Publication Registry records the delivery to this listener
 * and resubmits it if it fails: that is Modulith's job, for listeners inside the application. The
 * {@link ShipmentScheduled} it publishes goes out through Tandem, written in this listener's transaction: that
 * is Tandem's job, for what leaves the application.
 */
@Service
class Shipping {

    private final ApplicationEventPublisher events;

    Shipping(ApplicationEventPublisher events) {
        this.events = events;
    }

    @ApplicationModuleListener
    void on(OrderCompleted completed) {
        events.publishEvent(new ShipmentScheduled(completed.orderId(), "courier"));
    }
}
