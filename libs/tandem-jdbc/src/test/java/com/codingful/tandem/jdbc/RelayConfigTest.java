package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.test.RecordingMetrics;
import java.lang.System.Logger;
import java.time.Duration;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RelayConfigTest {

    private static final Logger LOG = System.getLogger(RelayConfigTest.class.getName());

    @ParameterizedTest
    @ValueSource(longs = {5, 0, -1})
    void GIVEN_a_bucket_lease_no_longer_than_its_renewal_interval_WHEN_a_lease_coordinated_relay_is_configured_THEN_it_is_refused(
            long leaseSeconds) {
        // The heartbeat renews ownership every reclaimInterval: a lease that does not outlast it expires
        // before it is renewed, and the instance's buckets go uncovered without a word.
        assertThatThrownBy(() -> RelayConfig.builder().coordination(Coordination.LEASE)
                .reclaimInterval(Duration.ofSeconds(5)).bucketLease(Duration.ofSeconds(leaseSeconds)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bucketLease");
    }

    @Test
    void GIVEN_a_bucket_lease_just_longer_than_its_renewal_interval_WHEN_a_lease_coordinated_relay_is_configured_THEN_it_is_accepted() {
        assertThatCode(() -> RelayConfig.builder().coordination(Coordination.LEASE)
                .reclaimInterval(Duration.ofSeconds(5)).bucketLease(Duration.ofMillis(5_001)).build())
                .doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_relay_without_bucket_leases_WHEN_configured_with_a_short_bucket_lease_THEN_the_unused_setting_is_not_held_against_it() {
        assertThatCode(() -> RelayConfig.builder().coordination(Coordination.SINGLE)
                .reclaimInterval(Duration.ofSeconds(5)).bucketLease(Duration.ofSeconds(1)).build())
                .doesNotThrowAnyException();
    }

    @Test
    void GIVEN_the_basic_round_defaults_WHEN_read_THEN_they_match_the_specified_values() {
        RelayConfig cfg = RelayConfig.defaults();

        assertThat(cfg.bucketCount()).isEqualTo(256);
        assertThat(cfg.batchSize()).isEqualTo(100);
        assertThat(cfg.pollInterval()).isEqualTo(Duration.ofMillis(100));
        assertThat(cfg.pollIntervalFloor()).isEqualTo(Duration.ofMillis(10));
        assertThat(cfg.pollBackoffFactor()).isEqualTo(2.0);
        assertThat(cfg.rowLease()).isEqualTo(Duration.ofSeconds(60));
        assertThat(cfg.maxAttempts()).isEqualTo(10);
        assertThat(cfg.retention()).isEqualTo(Duration.ofDays(14));
        assertThat(cfg.logEveryRows()).isEqualTo(10_000);
    }

    @Test
    void GIVEN_the_defaults_WHEN_read_THEN_coordination_is_single_with_a_derived_instance_id() {
        RelayConfig cfg = RelayConfig.defaults();

        assertThat(cfg.coordination()).isEqualTo(Coordination.SINGLE);
        assertThat(cfg.bucketLease()).isEqualTo(Duration.ofSeconds(30));
        // Derived when unset — never null, and within the tandem_bucket_lease.owner length.
        assertThat(cfg.instanceId()).isNotBlank().hasSizeLessThanOrEqualTo(64);
    }

    @Test
    void GIVEN_an_explicit_instance_id_WHEN_built_THEN_it_is_used_verbatim() {
        RelayConfig cfg = RelayConfig.builder().instanceId("relay-a").build();

        assertThat(cfg.instanceId()).isEqualTo("relay-a");
    }

    @Test
    void GIVEN_an_instance_id_over_the_owner_length_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().instanceId("x".repeat(65)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("64");
    }

    @Test
    void GIVEN_an_instance_id_exactly_at_the_owner_length_WHEN_built_THEN_it_is_accepted() {
        String atTheLimit = "x".repeat(64);

        assertThat(RelayConfig.builder().instanceId(atTheLimit).build().instanceId()).isEqualTo(atTheLimit);
    }

    @Test
    void GIVEN_the_instance_id_reset_to_unset_WHEN_built_THEN_one_is_derived() {
        RelayConfig cfg = RelayConfig.builder().instanceId("relay-a").instanceId(null).build();

        assertThat(cfg.instanceId()).isNotBlank().isNotEqualTo("relay-a");
    }

    @Test
    void GIVEN_a_blank_instance_id_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().instanceId("  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("instanceId must not be blank");
    }

    @Test
    void GIVEN_a_zero_or_negative_batch_size_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().batchSize(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize must be positive");
        assertThatThrownBy(() -> RelayConfig.builder().batchSize(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batchSize must be positive");
        assertThatCode(() -> RelayConfig.builder().batchSize(1)).doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_reclaim_interval_shorter_than_a_millisecond_WHEN_built_THEN_it_is_rejected() {
        // The relay schedules its maintenance jobs in whole milliseconds: anything shorter would only fail
        // when the relay starts, far from the configuration that caused it.
        assertRejectsBelowOneMillisecond("reclaimInterval", interval -> RelayConfig.builder().reclaimInterval(interval));
    }

    @Test
    void GIVEN_a_cleanup_interval_shorter_than_a_millisecond_WHEN_built_THEN_it_is_rejected() {
        assertRejectsBelowOneMillisecond("cleanupInterval", interval -> RelayConfig.builder().cleanupInterval(interval));
    }

    @Test
    void GIVEN_a_metrics_interval_shorter_than_a_millisecond_WHEN_built_THEN_it_is_rejected() {
        assertRejectsBelowOneMillisecond("metricsInterval", interval -> RelayConfig.builder().metricsInterval(interval));
    }

    private static void assertRejectsBelowOneMillisecond(String field, Consumer<Duration> setter) {
        for (Duration tooShort : new Duration[] {Duration.ZERO, Duration.ofMillis(-1), Duration.ofNanos(999_999)}) {
            assertThatThrownBy(() -> setter.accept(tooShort))
                    .as(field + " " + tooShort)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(field);
        }
        assertThatCode(() -> setter.accept(Duration.ofMillis(1))).doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_zero_or_negative_run_length_per_aggregate_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().maxRowsPerAggregate(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRowsPerAggregate must be positive");
        assertThatThrownBy(() -> RelayConfig.builder().maxRowsPerAggregate(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRowsPerAggregate must be positive");
        assertThatCode(() -> RelayConfig.builder().maxRowsPerAggregate(1)).doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_zero_bucket_count_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().bucketCount(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bucketCount must be positive");
        assertThatCode(() -> RelayConfig.builder().bucketCount(1)).doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_bucket_count_over_the_smallint_bound_WHEN_built_THEN_it_is_rejected() {
        // The bucket column is SMALLINT: a larger count would only fail later, at insert, with a
        // cryptic Postgres out-of-range error.
        assertThatCode(() -> RelayConfig.builder().bucketCount(RelayConfig.MAX_BUCKET_COUNT))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> RelayConfig.builder().bucketCount(RelayConfig.MAX_BUCKET_COUNT + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SMALLINT");
    }

    @Test
    void GIVEN_a_non_positive_log_every_rows_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().logEveryRows(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("logEveryRows must be positive");
    }

    @Test
    void GIVEN_a_non_positive_poll_interval_floor_WHEN_built_THEN_it_is_rejected() {
        assertThatThrownBy(() -> RelayConfig.builder().pollIntervalFloor(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollIntervalFloor must be positive");
        assertThatThrownBy(() -> RelayConfig.builder().pollIntervalFloor(Duration.ofMillis(-5)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollIntervalFloor must be positive");
    }

    @Test
    void GIVEN_a_negative_retention_WHEN_built_THEN_it_is_rejected_but_zero_is_accepted() {
        assertThatThrownBy(() -> RelayConfig.builder().retention(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retention must not be negative");
        assertThatCode(() -> RelayConfig.builder().retention(Duration.ZERO).build())
                .doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_non_positive_poll_interval_WHEN_built_THEN_it_is_rejected_but_positive_is_accepted() {
        assertThatThrownBy(() -> RelayConfig.builder().pollInterval(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollInterval must be positive");
        assertThatThrownBy(() -> RelayConfig.builder().pollInterval(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollInterval must be positive");
        assertThatCode(() -> RelayConfig.builder().pollInterval(Duration.ofMillis(1)).build())
                .doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_refused_poll_interval_or_retention_WHEN_the_relay_is_configured_anyway_THEN_the_earlier_values_hold() {
        Duration pollInterval = Duration.ofMillis(250);
        Duration retention = Duration.ofDays(3);
        RelayConfig.Builder builder = RelayConfig.builder().pollInterval(pollInterval).retention(retention);

        assertThatThrownBy(() -> builder.pollInterval(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.retention(Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);
        RelayConfig config = builder.build();

        assertThat(config.pollInterval()).isEqualTo(pollInterval);
        assertThat(config.retention()).isEqualTo(retention);
    }

    @Test
    void GIVEN_a_negative_limit_of_discards_WHEN_built_THEN_it_is_rejected_but_zero_is_accepted() {
        assertThatThrownBy(() -> RelayConfig.builder().discardGuardLimit(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("discardGuardLimit must not be negative");
        assertThat(RelayConfig.builder().discardGuardLimit(0).build().discardGuardLimit()).isZero();
    }

    @Test
    void GIVEN_a_non_positive_window_of_discards_WHEN_built_THEN_it_is_rejected_but_positive_is_accepted() {
        for (Duration refused : new Duration[] {Duration.ZERO, Duration.ofNanos(-1)}) {
            assertThatThrownBy(() -> RelayConfig.builder().discardGuardWindow(refused))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("discardGuardWindow must be positive");
        }
        assertThatCode(() -> RelayConfig.builder().discardGuardWindow(Duration.ofNanos(1)).build())
                .doesNotThrowAnyException();
    }

    @Test
    void GIVEN_a_backoff_factor_that_would_never_climb_WHEN_built_THEN_it_is_rejected() {
        // At 1.0 the wait would sit on the floor for ever and the configured interval would stop
        // bounding the idle query load, which is the guarantee an operator sizes against.
        assertThatThrownBy(() -> RelayConfig.builder().pollBackoffFactor(1.0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollBackoffFactor must be greater than 1");
        // An infinite factor passes "greater than 1" and would make the very first empty claim jump
        // to the ceiling, which is a fixed interval wearing the ramp's name.
        assertThatThrownBy(() -> RelayConfig.builder().pollBackoffFactor(Double.POSITIVE_INFINITY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pollBackoffFactor must be greater than 1");
    }

    @Test
    void GIVEN_the_derivation_WHEN_invoked_THEN_it_stays_within_the_owner_length() {
        assertThat(RelayConfig.deriveInstanceId()).isNotBlank().hasSizeLessThanOrEqualTo(64);
    }

    @Test
    void GIVEN_a_row_lease_above_the_delivery_timeout_WHEN_validated_THEN_it_passes_silently() {
        RelayConfig cfg = RelayConfig.builder()
                .rowLease(Duration.ofSeconds(60)).deliveryTimeoutMs(30_000).build();
        RecordingMetrics metrics = new RecordingMetrics();

        assertThatCode(() -> cfg.checkRowLeaseSafe(metrics, LOG)).doesNotThrowAnyException();
        assertThat(metrics.configInvalidChecks()).isEmpty();
    }

    @Test
    void GIVEN_a_row_lease_not_above_the_delivery_timeout_WHEN_validated_THEN_it_fails_fast_and_records_the_invalid_config() {
        RelayConfig cfg = RelayConfig.builder()
                .rowLease(Duration.ofSeconds(20)).deliveryTimeoutMs(30_000).build();
        RecordingMetrics metrics = new RecordingMetrics();

        assertThatThrownBy(() -> cfg.checkRowLeaseSafe(metrics, LOG))
                .isInstanceOf(TandemConfigurationException.class)
                .hasMessageContaining("rowLease")
                .hasMessageContaining("delivery.timeout.ms")
                .hasMessageContaining("20000")
                .hasMessageContaining("30000")
                // The recommendation is twice the delivery timeout.
                .hasMessageContaining("60000");
        assertThat(metrics.configInvalidChecks()).containsExactly(RelayConfig.CHECK_ROW_LEASE);
    }

    @Test
    void GIVEN_a_row_lease_equal_to_the_delivery_timeout_WHEN_validated_THEN_it_still_fails_fast() {
        RelayConfig cfg = RelayConfig.builder()
                .rowLease(Duration.ofMillis(30_000)).deliveryTimeoutMs(30_000).build();

        assertThatThrownBy(() -> cfg.checkRowLeaseSafe(new RecordingMetrics(), LOG))
                .isInstanceOf(TandemConfigurationException.class);
    }

    @Test
    void GIVEN_all_builder_fields_set_WHEN_read_THEN_every_accessor_returns_the_configured_value() {
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(128)
                .coordination(Coordination.LEASE)
                .instanceId("relay-1")
                .bucketLease(Duration.ofSeconds(45))
                .workersPerInstance(2)
                .batchSize(50)
                .maxRowsPerAggregate(4)
                .pollInterval(Duration.ofMillis(200))
                .pollIntervalFloor(Duration.ofMillis(25))
                .pollBackoffFactor(1.5)
                .rowLease(Duration.ofSeconds(90))
                .maxAttempts(5)
                .discardGuardLimit(3)
                .discardGuardWindow(Duration.ofSeconds(20))
                .retention(Duration.ofDays(7))
                .cleanupBatchSize(500)
                .reclaimInterval(Duration.ofSeconds(10))
                .cleanupInterval(Duration.ofMinutes(30))
                .deliveryTimeoutMs(15_000)
                .logEveryRows(5_000)
                .build();

        assertThat(cfg.bucketCount()).isEqualTo(128);
        assertThat(cfg.coordination()).isEqualTo(Coordination.LEASE);
        assertThat(cfg.instanceId()).isEqualTo("relay-1");
        assertThat(cfg.bucketLease()).isEqualTo(Duration.ofSeconds(45));
        assertThat(cfg.workersPerInstance()).isEqualTo(2);
        assertThat(cfg.batchSize()).isEqualTo(50);
        assertThat(cfg.maxRowsPerAggregate()).isEqualTo(4);
        assertThat(cfg.pollInterval()).isEqualTo(Duration.ofMillis(200));
        assertThat(cfg.pollIntervalFloor()).isEqualTo(Duration.ofMillis(25));
        assertThat(cfg.pollBackoffFactor()).isEqualTo(1.5);
        assertThat(cfg.rowLease()).isEqualTo(Duration.ofSeconds(90));
        assertThat(cfg.maxAttempts()).isEqualTo(5);
        assertThat(cfg.discardGuardLimit()).isEqualTo(3);
        assertThat(cfg.discardGuardWindow()).isEqualTo(Duration.ofSeconds(20));
        assertThat(cfg.retention()).isEqualTo(Duration.ofDays(7));
        assertThat(cfg.cleanupBatchSize()).isEqualTo(500);
        assertThat(cfg.reclaimInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(cfg.cleanupInterval()).isEqualTo(Duration.ofMinutes(30));
        assertThat(cfg.deliveryTimeoutMs()).isEqualTo(15_000);
        assertThat(cfg.logEveryRows()).isEqualTo(5_000);
    }
}
