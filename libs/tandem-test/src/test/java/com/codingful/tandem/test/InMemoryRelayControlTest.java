package com.codingful.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.BucketStatusView;
import com.codingful.tandem.core.OutboxMessage;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link InMemoryRelayControl} reads time from the outbox's clock, so a {@link ControllableClock}
 * drives bucket lag age and lease coverage deterministically (LLD-test §1).
 */
class InMemoryRelayControlTest {

    private static final int BUCKETS = 256;

    private ControllableClock clock;
    private InMemoryOutbox outbox;
    private InMemoryRelayControl control;

    @BeforeEach
    void setUp() {
        clock = ControllableClock.atEpochDay();
        outbox = new InMemoryOutbox(BUCKETS, 3, clock);
        control = new InMemoryRelayControl(outbox, BUCKETS);
    }

    private int insertPending(String aggregateId) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId)
                .aggregateType("Order")
                .seq(1)
                .payload("payload".getBytes())
                .build());
        return outbox.bucketOf(outbox.all().get(outbox.size() - 1).id());
    }

    @Test
    void GIVEN_a_pending_row_WHEN_the_outbox_clock_advances_THEN_the_bucket_lag_age_follows_it() {
        int bucket = insertPending("order-1");

        clock.advance(Duration.ofSeconds(90));

        BucketStatusView view = control.bucket(bucket).orElseThrow();
        assertThat(view.pendingCount()).isEqualTo(1);
        assertThat(view.lagAgeSeconds()).isEqualTo(90.0);
    }

    @Test
    void GIVEN_a_live_lease_WHEN_the_outbox_clock_moves_past_it_THEN_the_bucket_is_uncovered() {
        int bucket = insertPending("order-1");
        control.own(bucket, "instance-1", clock.instant().plusSeconds(60));
        assertThat(control.bucket(bucket).orElseThrow().covered()).isTrue();
        assertThat(control.buckets(true)).extracting(BucketStatusView::bucket).doesNotContain(bucket);

        clock.advance(Duration.ofSeconds(61));

        assertThat(control.bucket(bucket).orElseThrow().covered()).isFalse();
        assertThat(control.buckets(true)).extracting(BucketStatusView::bucket).contains(bucket);
    }
}
