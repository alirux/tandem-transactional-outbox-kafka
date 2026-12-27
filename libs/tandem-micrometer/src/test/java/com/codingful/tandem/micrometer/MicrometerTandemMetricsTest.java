package com.codingful.tandem.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MicrometerTandemMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final MicrometerTandemMetrics metrics = new MicrometerTandemMetrics(registry);

    @Test
    void GIVEN_a_backlog_reading_reported_twice_WHEN_read_THEN_the_same_gauge_reflects_the_latest_value() {
        metrics.recordLag(5);
        metrics.recordLagAgeSeconds(1.5);

        metrics.recordLag(2);
        metrics.recordLagAgeSeconds(0.25);

        // Exactly one series per name: a Gauge is registered once, at construction, over a mutable
        // holder — a second recordLag call must move that same holder, never register a duplicate.
        assertThat(registry.find("tandem.outbox.lag.count").gauges()).hasSize(1);
        assertThat(registry.get("tandem.outbox.lag.count").gauge().value()).isEqualTo(2);
        assertThat(registry.get("tandem.outbox.lag.age_seconds").gauge().value()).isEqualTo(0.25);
    }

    @Test
    void GIVEN_the_failed_count_drops_WHEN_read_again_THEN_the_gauge_follows_it_down() {
        // The exact property a tally-of-events implementation cannot have (the bug this adapter must
        // not repeat): once a stuck row is resolved, the count an operator sees must fall, not just
        // ever climb.
        metrics.recordFailed(3);
        assertThat(registry.get("tandem.outbox.failed.count").gauge().value()).isEqualTo(3);

        metrics.recordFailed(0);
        assertThat(registry.get("tandem.outbox.failed.count").gauge().value()).isEqualTo(0);
    }

    @Test
    void GIVEN_a_chain_unblocked_by_an_operator_WHEN_read_again_THEN_the_gauge_follows_it_down() {
        // Same live-reading property as failed.count, and for the same reason: the alerting rule that
        // uses this gauge to qualify a lag alert (HLD §7) only works if it can return to zero.
        metrics.recordBlocked(109);
        assertThat(registry.get("tandem.outbox.blocked.count").gauge().value()).isEqualTo(109);

        metrics.recordBlocked(0);
        assertThat(registry.get("tandem.outbox.blocked.count").gauge().value()).isEqualTo(0);
    }

    @Test
    void GIVEN_events_published_across_several_calls_WHEN_read_THEN_the_counter_accumulates() {
        // Distinguishes a Counter from every gauge above: publishing is an event tally, not a live
        // reading, so successive calls must sum rather than overwrite.
        metrics.incrementPublished(4);
        metrics.incrementPublished(3);

        assertThat(registry.get("tandem.outbox.published").counter().count()).isEqualTo(7);
    }

    @Test
    void GIVEN_retriable_failures_and_lease_expiries_WHEN_read_THEN_both_counters_are_wired_independently() {
        metrics.incrementRetry();
        metrics.incrementRetry();
        metrics.incrementLeaseExpired(5);

        assertThat(registry.get("tandem.outbox.retry.count").counter().count()).isEqualTo(2);
        assertThat(registry.get("tandem.outbox.lease_expired.count").counter().count()).isEqualTo(5);
    }

    @Test
    void GIVEN_out_of_order_publishes_detected_WHEN_read_THEN_the_counter_accumulates_them() {
        metrics.incrementOrderViolation();
        metrics.incrementOrderViolation();

        assertThat(registry.get("tandem.outbox.order_violation.count").counter().count()).isEqualTo(2);
    }

    @Test
    void GIVEN_active_workers_and_uncovered_buckets_reported_WHEN_read_THEN_each_gauge_reflects_its_own_value() {
        metrics.recordActiveWorkers(8);
        metrics.recordUncoveredBuckets(3);

        assertThat(registry.get("tandem.outbox.workers.active").gauge().value()).isEqualTo(8);
        assertThat(registry.get("tandem.outbox.bucket.uncovered").gauge().value()).isEqualTo(3);
    }

    @Test
    void GIVEN_stopped_destinations_reported_WHEN_they_answer_again_THEN_the_gauge_goes_back_to_zero() {
        metrics.recordStoppedDestinations(5);
        assertThat(registry.get("tandem.outbox.destination.stopped").gauge().value()).isEqualTo(5);

        metrics.recordStoppedDestinations(0);
        assertThat(registry.get("tandem.outbox.destination.stopped").gauge().value()).isZero();
    }

    @Test
    void GIVEN_events_discarded_by_the_relay_WHEN_read_THEN_the_counter_accumulates_them() {
        assertThat(registry.get("tandem.outbox.discarded.count").counter().count()).isZero();

        metrics.incrementDiscarded();
        metrics.incrementDiscarded();

        assertThat(registry.get("tandem.outbox.discarded.count").counter().count()).isEqualTo(2);
    }

    @Test
    void GIVEN_suspended_discards_WHEN_they_are_allowed_again_THEN_the_gauge_goes_back_to_zero() {
        assertThat(registry.get("tandem.outbox.discard.suspended").gauge().value()).isZero();

        metrics.recordDiscardSuspended(true);
        assertThat(registry.get("tandem.outbox.discard.suspended").gauge().value()).isEqualTo(1);

        metrics.recordDiscardSuspended(false);
        assertThat(registry.get("tandem.outbox.discard.suspended").gauge().value()).isZero();
    }

    @Test
    void GIVEN_a_worker_cycle_age_reported_twice_WHEN_read_THEN_the_same_gauge_reflects_the_latest_value() {
        metrics.recordWorkerCycleAgeSeconds(12.5);
        assertThat(registry.get("tandem.outbox.workers.cycle_age_seconds").gauge().value()).isEqualTo(12.5);

        // A recovered worker must bring the gauge back down, exactly like failed.count/blocked.count —
        // a stuck-worker alert built on this must be able to clear, not latch on permanently.
        metrics.recordWorkerCycleAgeSeconds(0);
        assertThat(registry.get("tandem.outbox.workers.cycle_age_seconds").gauge().value()).isEqualTo(0);
    }

    @Test
    void GIVEN_the_same_check_reported_twice_WHEN_read_THEN_only_one_series_is_registered() {
        metrics.recordConfigInvalid("row_lease_unsafe");
        metrics.recordConfigInvalid("row_lease_unsafe");

        assertThat(registry.find("tandem.relay.config.invalid").gauges()).hasSize(1);
        assertThat(registry.get("tandem.relay.config.invalid").tag("check", "row_lease_unsafe").gauge().value())
                .isEqualTo(1);
    }

    @Test
    void GIVEN_two_distinct_checks_fail_WHEN_read_THEN_each_gets_its_own_tagged_series() {
        metrics.recordConfigInvalid("row_lease_unsafe");
        metrics.recordConfigInvalid("bucket_lease_not_seeded");

        assertThat(registry.find("tandem.relay.config.invalid").gauges()).hasSize(2);
        assertThat(registry.get("tandem.relay.config.invalid").tag("check", "row_lease_unsafe").gauge().value())
                .isEqualTo(1);
        assertThat(registry.get("tandem.relay.config.invalid").tag("check", "bucket_lease_not_seeded").gauge().value())
                .isEqualTo(1);
    }

    @Test
    void GIVEN_several_publish_latencies_WHEN_read_THEN_the_timer_accumulates_count_and_sum() {
        metrics.recordPublishLatency(Duration.ofMillis(100));
        metrics.recordPublishLatency(Duration.ofMillis(300));

        assertThat(registry.get("tandem.outbox.publish.latency").timer().count()).isEqualTo(2);
        assertThat(registry.get("tandem.outbox.publish.latency").timer().totalTime(TimeUnit.MILLISECONDS))
                .isEqualTo(400);
    }

    @Test
    void GIVEN_the_adapter_WHEN_asked_if_enabled_THEN_it_is() {
        assertThat(metrics.isEnabled()).isTrue();
    }
}
