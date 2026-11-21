package com.codingful.tandem.inbox.benchmark.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ChainTest {

    @Test
    void everyOrderHasFourEventsAndConsecutiveWritesHitDifferentOrders() {
        long writes = 4L * Chain.ORDERS_IN_FLIGHT * 3 + 10;
        Map<Long, Integer> events = new HashMap<>();
        for (long n = 0; n < writes; n++) {
            events.merge(Chain.orderOf(n), 1, Integer::sum);
            if (n > 0 && n % Chain.ORDERS_IN_FLIGHT != 0) {
                assertThat(Chain.orderOf(n)).isNotEqualTo(Chain.orderOf(n - 1));
            }
        }
        assertThat(events.values().stream().filter(count -> count == 4).count())
                .isEqualTo(3L * Chain.ORDERS_IN_FLIGHT);
        assertThat(events.values()).allMatch(count -> count <= 4);
    }

    @Test
    void theEventsOfAnOrderAreOrdersInFlightWritesApart() {
        assertThat(Chain.orderOf(0)).isEqualTo(Chain.orderOf(Chain.ORDERS_IN_FLIGHT));
        assertThat(Chain.orderOf(0)).isEqualTo(Chain.orderOf(3L * Chain.ORDERS_IN_FLIGHT));
        assertThat(Chain.orderOf(4L * Chain.ORDERS_IN_FLIGHT)).isEqualTo(Chain.ORDERS_IN_FLIGHT);
    }
}
