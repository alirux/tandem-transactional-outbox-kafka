package com.codingful.tandem.inbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Each meter of LLD-observability §3, on a {@code SimpleMeterRegistry}. */
class MicrometerInboxMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-11-21T10:00:00Z"));
    private final Clock clock = new Clock() {
        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    };
    private final MicrometerInboxMetrics metrics = new MicrometerInboxMetrics(registry, clock);

    private double count(String name, String... tags) {
        return registry.get(name).tags(tags).counter().count();
    }

    @Test
    void eachCounterHasItsNameAndTags() {
        metrics.applied("billing", "orders");
        metrics.applied("billing", "orders");
        metrics.duplicate("billing", "orders");
        metrics.orderViolation("billing", "orders");
        metrics.handlerFailed("billing", "orders", "java.lang.IllegalStateException");
        metrics.unrecordedSkip("billing", "orders");
        metrics.skipped("billing", "orders");

        assertThat(metrics.isEnabled()).isTrue();
        assertThat(count("tandem.inbox.applied", "consumer", "billing", "source", "orders")).isEqualTo(2);
        assertThat(count("tandem.inbox.duplicates", "consumer", "billing", "source", "orders")).isEqualTo(1);
        assertThat(count("tandem.inbox.order_violation.count", "consumer", "billing", "source", "orders")).isEqualTo(1);
        assertThat(count("tandem.inbox.handler.failures", "consumer", "billing", "source", "orders",
                "exception", "java.lang.IllegalStateException")).isEqualTo(1);
        assertThat(count("tandem.inbox.unrecorded_skip.count", "consumer", "billing", "source", "orders")).isEqualTo(1);
        assertThat(count("tandem.inbox.skipped", "consumer", "billing", "source", "orders")).isEqualTo(1);
        assertThat(registry.getMeters()).hasSize(6);
        assertThat(registry.getMeters()).allSatisfy(meter ->
                assertThat(meter.getId().getTags()).noneMatch(tag -> tag.getKey().contains("aggregate")));
    }

    @Test
    void theLatenciesAreTimersAndASkewedEndToEndIsZero() {
        metrics.handleLatency("billing", "orders", Duration.ofMillis(12));
        metrics.endToEndLatency("billing", "orders", Duration.ofSeconds(3));
        metrics.endToEndLatency("billing", "orders", Duration.ofMillis(-5));   // clock skew

        var handle = registry.get("tandem.inbox.handle.latency").tags("consumer", "billing", "source", "orders").timer();
        var endToEnd = registry.get("tandem.inbox.end_to_end.latency").timer();
        assertThat(handle.count()).isEqualTo(1);
        assertThat(handle.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(12);
        assertThat(endToEnd.count()).isEqualTo(2);
        assertThat(endToEnd.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(3000);
        assertThat(MicrometerInboxMetrics.MAX_HANDLE_LATENCY).isEqualTo(Duration.ofMinutes(1));
        assertThat(MicrometerInboxMetrics.MAX_END_TO_END_LATENCY).isEqualTo(Duration.ofHours(1));
    }

    @Test
    void theStuckGaugeGrowsAndGoesBackToZero() {
        metrics.stuck("billing", "orders", 2, now.get());
        Meter.Id id = registry.get("tandem.inbox.stuck.age_seconds")
                .tags("consumer", "billing", "stream", "orders", "partition", "2").gauge().getId();
        assertThat(id.getBaseUnit()).isEqualTo("seconds");
        now.set(now.get().plusSeconds(90));
        assertThat(gauge()).isEqualTo(90);
        metrics.unstuck("billing", "orders", 2);
        assertThat(gauge()).isZero();
        metrics.stuck("billing", "orders", 2, now.get().minusSeconds(5));
        assertThat(gauge()).isEqualTo(5);
        assertThat(registry.find("tandem.inbox.stuck.age_seconds").gauges()).hasSize(1);
    }

    private double gauge() {
        return registry.get("tandem.inbox.stuck.age_seconds").tags("partition", "2").gauge().value();
    }

    @Test
    void theSameMeterIsReused() {
        metrics.applied("billing", "orders");
        var first = registry.get("tandem.inbox.applied").counter();
        metrics.applied("billing", "orders");
        assertThat(registry.get("tandem.inbox.applied").counter()).isSameAs(first);
        metrics.applied("billing", "payments");
        assertThat(registry.find("tandem.inbox.applied").counters()).hasSize(2);
    }

    @Test
    void throughTheInboxEachOutcomeIsCounted() {
        InMemoryTransactions transactions = new InMemoryTransactions();
        MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
                .metrics(new MicrometerInboxMetrics(registry))
                .build();
        transactions.run(() -> inbox.apply(event(5, 10), () -> { }));
        transactions.run(() -> inbox.apply(event(5, 10), () -> { }));
        transactions.run(() -> inbox.apply(event(3, 11), () -> { }));
        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event(6, 12), () -> {
            throw new IllegalStateException("boom");
        }))).isInstanceOf(IllegalStateException.class);

        assertThat(count("tandem.inbox.applied", "consumer", "billing", "source", "orders")).isEqualTo(1);
        assertThat(count("tandem.inbox.duplicates", "consumer", "billing")).isEqualTo(1);
        assertThat(count("tandem.inbox.order_violation.count", "consumer", "billing")).isEqualTo(1);
        assertThat(count("tandem.inbox.handler.failures", "exception", "java.lang.IllegalStateException")).isEqualTo(1);
        assertThat(registry.get("tandem.inbox.stuck.age_seconds").tags("partition", "0").gauge().value())
                .isGreaterThanOrEqualTo(0);
        assertThat(registry.get("tandem.inbox.handle.latency").timer().count()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_stuck_partition_WHEN_it_is_lost_and_the_event_then_fails_again_THEN_the_age_goes_to_zero_and_back() {
        InMemoryTransactions transactions = new InMemoryTransactions();
        MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
                .metrics(metrics)
                .build();
        now.set(Instant.now().plusSeconds(600));   // ten minutes after the failure below
        Runnable attempt = () -> assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event(6, 12), () -> {
            throw new IllegalStateException("boom");
        }))).isInstanceOf(IllegalStateException.class);
        attempt.run();
        assertThat(stuckAge()).isBetween(590d, 600d);

        inbox.released("orders-topic", 0);
        assertThat(stuckAge()).isZero();

        attempt.run();
        assertThat(stuckAge()).isBetween(590d, 600d);
    }

    private double stuckAge() {
        return registry.get("tandem.inbox.stuck.age_seconds").tags("partition", "0").gauge().value();
    }

    private static InboxEvent event(long id, long offset) {
        return InboxEvent.of("orders", id, "order-1", "orders-topic", new Position(0, offset));
    }
}
