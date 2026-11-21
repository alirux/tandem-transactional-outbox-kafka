package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The outcome and ids on the current observation (LLD-observability §6.2). */
@SuppressWarnings("try")   // the scope is opened for its effect, as Spring Kafka opens it
class ObservationInboxSpanRecorderTest {

    private final ObservationRegistry registry = ObservationRegistry.create();
    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
            .spans(new ObservationInboxSpanRecorder(registry))
            .build();

    ObservationInboxSpanRecorderTest() {
        registry.observationConfig().observationHandler(context -> true);   // a real, not a no-op, registry
    }

    private static InboxEvent event(long id, long offset) {
        return new InboxEvent("orders-service", id, "order-1", "orders", new Position(1, offset), Instant.now(),
                Map.of("correlation-id", "corr-3"));
    }

    /** Applies the event inside a listener observation, as Spring Kafka opens one, and returns it. */
    private Observation.Context observed(InboxEvent event, Runnable failure) {
        Observation observation = Observation.start("spring.kafka.listener", registry);
        try (Observation.Scope scope = observation.openScope()) {
            transactions.run(() -> inbox.apply(event, failure::run));
        } finally {
            observation.stop();
        }
        return observation.getContext();
    }

    private static String low(Observation.Context context, String key) {
        KeyValue value = context.getLowCardinalityKeyValue(key);
        return value == null ? null : value.getValue();
    }

    private static String high(Observation.Context context, String key) {
        KeyValue value = context.getHighCardinalityKeyValue(key);
        return value == null ? null : value.getValue();
    }

    @Test
    void theOutcomeAndTheIdsAreAddedToTheListenersObservation() {
        Observation.Context applied = observed(event(5, 10), () -> { });
        Observation.Context duplicate = observed(event(5, 10), () -> { });
        Observation.Context late = observed(event(4, 99), () -> { });

        assertThat(low(applied, "tandem.inbox.outcome")).isEqualTo("applied");
        assertThat(low(duplicate, "tandem.inbox.outcome")).isEqualTo("duplicate");
        assertThat(low(late, "tandem.inbox.outcome")).isEqualTo("order_violation");
        assertThat(low(applied, "tandem.inbox.consumer")).isEqualTo("billing");
        assertThat(low(applied, "tandem.inbox.source")).isEqualTo("orders-service");
        assertThat(low(applied, "tandem.inbox.stream")).isEqualTo("orders");
        assertThat(high(applied, "tandem.inbox.event_id")).isEqualTo("5");
        assertThat(high(applied, "tandem.inbox.subject")).isEqualTo("order-1");
        assertThat(high(applied, "tandem.inbox.partition")).isEqualTo("1");
        assertThat(high(applied, "tandem.inbox.offset")).isEqualTo("10");
        assertThat(high(applied, "tandem.inbox.correlation_id")).isEqualTo("corr-3");
    }

    @Test
    void aFailureAddsItsTypeAndNeverItsMessage() {
        Observation observation = Observation.start("spring.kafka.listener", registry);
        try (Observation.Scope scope = observation.openScope()) {
            assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event(5, 10), () -> {
                throw new IllegalStateException("secret 42");
            }))).isInstanceOf(IllegalStateException.class);
        } finally {
            observation.stop();
        }
        assertThat(low(observation.getContext(), "tandem.inbox.outcome")).isEqualTo("failed");
        assertThat(low(observation.getContext(), "exception.type")).isEqualTo("java.lang.IllegalStateException");
        assertThat(observation.getContext().getAllKeyValues().toString()).doesNotContain("secret");
    }

    @Test
    void withoutACurrentObservationNothingHappens() {
        transactions.run(() -> inbox.apply(event(5, 10), () -> { }));
        assertThat(registry.getCurrentObservation()).isNull();
    }
}
