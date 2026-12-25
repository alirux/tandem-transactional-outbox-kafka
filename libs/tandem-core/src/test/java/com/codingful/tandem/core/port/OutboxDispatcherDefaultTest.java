package com.codingful.tandem.core.port;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class OutboxDispatcherDefaultTest {

    @Test
    void GIVEN_a_dispatcher_that_only_publishes_WHEN_the_relay_asks_about_a_destination_THEN_rows_go_out_and_none_put_off_is_hurried() {
        OutboxDispatcher onlyPublishes = record -> CompletableFuture.completedFuture(null);
        OutboxRecord row = OutboxRecord.builder().id(1)
                .message(OutboxMessage.builder().aggregateId("order-1").aggregateType("Order").unsequenced()
                        .payload(new byte[0]).build())
                .createdAt(Instant.EPOCH).build();

        assertThat(onlyPublishes.stopped(row)).isEmpty();
        assertThat(onlyPublishes.isStopped("orders-1")).isTrue();
    }
}
