package com.codingful.tandem.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** What one scenario published over Kafka is not timed by the next one (LLD-benchmark §3.1). */
@Tag("integration")
class KafkaScenarioIsolationTest {

    private static final int EVENTS_BEFORE = 50;
    private static final String EARLIER = "earlier-";
    private static final String LATER = "later";
    private static final Duration PATIENCE = Duration.ofSeconds(30);

    @Test
    void GIVEN_events_of_an_earlier_scenario_WHEN_the_next_one_starts_THEN_it_receives_only_its_own() throws Exception {
        try (KafkaBrokerHarness broker = new KafkaBrokerHarness(BenchmarkConfig.defaults().toSmoke())) {
            broker.start();
            OutboxDispatcher dispatcher = broker.newDispatcher(TandemSpanRecorder.NOOP);
            for (int i = 0; i < EVENTS_BEFORE; i++) {   // enough aggregates to reach most partitions
                publish(dispatcher, EARLIER + i);
            }

            broker.resetBetweenScenarios();
            List<String> received = new ArrayList<>();
            try (EventReceiver receiver = broker.newReceiver("next-scenario")) {
                publish(dispatcher, LATER);
                long deadline = System.nanoTime() + PATIENCE.toNanos();
                while (!received.contains(LATER) && System.nanoTime() < deadline) {
                    poll(receiver, received);
                }
                poll(receiver, received);   // what other partitions may still hold
            }

            assertThat(received).containsExactly(LATER);
        }
    }

    private static void poll(EventReceiver receiver, List<String> received) {
        receiver.poll(Duration.ofSeconds(1)).forEach(event -> received.add(event.aggregateId()));
    }

    private static void publish(OutboxDispatcher dispatcher, String aggregateId) throws Exception {
        dispatcher.dispatch(OutboxRecord.builder().id(1).createdAt(Instant.EPOCH)
                        .message(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("BenchAggregate").seq(1)
                                .payload("{}".getBytes(StandardCharsets.UTF_8)).build())
                        .build())
                .get(PATIENCE.toSeconds(), TimeUnit.SECONDS);
    }
}
