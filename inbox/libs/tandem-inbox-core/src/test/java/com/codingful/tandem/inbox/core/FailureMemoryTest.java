package com.codingful.tandem.inbox.core;

import static com.codingful.tandem.inbox.core.Rig.CONSUMER;
import static com.codingful.tandem.inbox.core.Rig.event;
import static com.codingful.tandem.inbox.core.Rig.key;
import static com.codingful.tandem.inbox.core.Rig.noPosition;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.port.MarkStore;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class FailureMemoryTest {

    private final Rig rig = new Rig();

    private void fail(InboxEvent event) {
        rig.applyFailing(event, new RuntimeException("boom"));
    }

    @Test
    void frameworkSkipOfAFailedRecordIsReported() {
        fail(event("A", 5, 10));
        assertThat(rig.applyInTx(event("B", 7, 11))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
        assertThat(rig.metrics.count("unrecordedSkip", CONSUMER, Rig.SOURCE)).isEqualTo(1);
    }

    @Test
    void skipIsReportedOnlyOnce() {
        fail(event("A", 5, 10));
        rig.applyInTx(event("B", 7, 11));
        rig.applyInTx(event("B", 8, 12));
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void operatorSkipIsNotReported() {
        fail(event("A", 5, 10));
        rig.store.skip(CONSUMER, key("A"), 5, 8);
        rig.applyInTx(event("B", 7, 11));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void GIVEN_a_skip_of_another_event_WHEN_the_failed_record_is_passed_over_THEN_it_is_reported() {
        fail(event("A", 5, 10));
        rig.store.skip(CONSUMER, key("A"), 50, 8);   // a mistyped id
        rig.applyInTx(event("B", 7, 11));
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failed_record_WHEN_another_instance_applies_it_THEN_passing_it_over_is_not_reported() {
        fail(event("A", 5, 10));
        MarkInbox other = MarkInbox.builder(CONSUMER, rig.store, rig.transactions).build();
        rig.transactions.run(() -> other.apply(event("A", 5, 10), () -> { }));
        rig.applyInTx(event("B", 7, 11));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void retryThatIsAppliedClearsTheMemory() {
        fail(event("A", 5, 10));
        assertThat(rig.applyInTx(event("A", 5, 10))).isEqualTo(Outcome.APPLIED);
        rig.applyInTx(event("B", 7, 11));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void retryThatFailsAgainIsNotASkipAndStillWatchesTheRecord() {
        fail(event("A", 5, 10));
        fail(event("A", 5, 10));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
        rig.applyInTx(event("B", 7, 11));
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void rewindIsNotReported() {
        fail(event("A", 5, 10));
        rig.applyInTx(event("B", 7, 9));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
        rig.applyInTx(event("B", 8, 12));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void recordWithoutPositionIsNeverRemembered() {
        fail(noPosition("A", 5));
        rig.applyInTx(event("B", 7, 11));
        rig.applyInTx(noPosition("C", 1));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void partitionsAreTrackedSeparately() {
        fail(event("A", 5, 10));
        rig.applyInTx(InboxEvent.of(Rig.SOURCE, 7, "B", Rig.STREAM, new Position(1, 50)));
        assertThat(rig.metrics.unrecordedSkips()).isZero();
        rig.applyInTx(event("B", 8, 11));
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    private Rig heldRig() {
        Rig held = new Rig(OrderViolationPolicy.FAIL, 8);
        held.applyInTx(event("A", 6, 3));
        assertThatThrownBy(() -> held.transactions.run(() -> held.inbox.apply(event("A", 5, 10), () -> { })))
                .isInstanceOf(OrderViolationException.class);
        return held;
    }

    @Test
    void heldRecordFollowedByARecordedSkipIsNotReported() {
        Rig held = heldRig();
        held.store.skip(CONSUMER, key("A"), 5, 8);
        held.applyInTx(event("B", 7, 11));
        assertThat(held.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void heldRecordFollowedByAResetIsNotReported() {
        Rig held = heldRig();
        held.store.reset(CONSUMER, key("A"), 4);
        held.applyInTx(event("B", 7, 11));
        assertThat(held.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void heldRecordLeftBehindIsReported() {
        Rig held = heldRig();
        held.applyInTx(event("B", 7, 11));
        assertThat(held.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void transactionOfSeveralRecordsRemembersTheLowestOffset() {
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            rig.inbox.apply(event("A", 5, 10), () -> { });
            rig.inbox.apply(event("B", 7, 11), () -> {
                throw new RuntimeException("boom");
            });
        })).isInstanceOf(RuntimeException.class);
        assertThat(rig.store.marks()).isEmpty();
        // The transport redelivers offset 10 first: a retry, not a skip.
        assertThat(rig.applyInTx(event("A", 5, 10))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isZero();
        assertThat(rig.applyInTx(event("B", 7, 12))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void transactionOfSeveralRecordsSkippedWholeReportsTheEarliest() {
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            rig.inbox.apply(event("A", 5, 10), () -> { });
            rig.inbox.apply(event("B", 7, 11), () -> {
                throw new RuntimeException("boom");
            });
        })).isInstanceOf(RuntimeException.class);
        rig.applyInTx(event("C", 1, 12));
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    // LLD-observability §2.3: the stuck gauge.

    private static final String PARTITION_0 = CONSUMER + "/" + Rig.STREAM + "/0";

    @Test
    void aFailedRecordMakesItsPartitionStuckOnceAcrossItsRetries() {
        fail(event("A", 5, 10));
        fail(event("A", 5, 10));
        assertThat(rig.metrics.stuckEvents()).containsExactly("stuck " + PARTITION_0);
        assertThat(rig.metrics.stuck()).containsKey(PARTITION_0);
    }

    @Test
    void aHeldRecordMakesItsPartitionStuck() {
        Rig held = heldRig();
        assertThat(held.metrics.stuck()).containsKey(PARTITION_0);
    }

    @Test
    void theCommitOfTheRetryUnsticksThePartition() {
        fail(event("A", 5, 10));
        rig.applyInTx(event("A", 5, 10));
        assertThat(rig.metrics.stuckEvents()).containsExactly("stuck " + PARTITION_0, "unstuck " + PARTITION_0);
        assertThat(rig.metrics.stuck()).isEmpty();
    }

    @Test
    void aRewindAndASkipUnstickThePartition() {
        fail(event("A", 5, 10));
        rig.applyInTx(event("B", 7, 9));
        assertThat(rig.metrics.stuck()).isEmpty();
        fail(event("A", 5, 10));
        rig.store.skip(CONSUMER, key("A"), 5, 8);
        rig.applyInTx(event("B", 8, 11));
        assertThat(rig.metrics.stuck()).isEmpty();
        fail(event("C", 1, 12));
        rig.applyInTx(event("B", 9, 13));   // an unrecorded skip moves the partition on too
        assertThat(rig.metrics.stuck()).isEmpty();
        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void aRecordWithoutPositionNeverMakesAPartitionStuck() {
        fail(noPosition("A", 5));
        assertThat(rig.metrics.stuckEvents()).isEmpty();
    }

    // LLD-core §5.4, LLD-observability §7: a partition that moves to another instance.

    @Test
    void GIVEN_a_stuck_partition_WHEN_this_instance_loses_it_THEN_it_is_no_longer_stuck_here() {
        fail(event("A", 5, 10));

        rig.inbox.released(Rig.STREAM, 0);
        rig.inbox.released(Rig.STREAM, 0);   // Spring Kafka announces a lost partition twice

        assertThat(rig.metrics.stuckEvents()).containsExactly("stuck " + PARTITION_0, "unstuck " + PARTITION_0);
    }

    @Test
    void GIVEN_a_partition_lost_and_back_WHEN_the_same_event_fails_again_THEN_its_age_counts_from_the_first_failure() {
        fail(event("A", 5, 10));
        Instant first = rig.metrics.stuck().get(PARTITION_0);
        rig.inbox.released(Rig.STREAM, 0);

        fail(event("A", 5, 10));
        fail(event("A", 5, 10));

        assertThat(rig.metrics.stuck()).containsEntry(PARTITION_0, first);
        assertThat(rig.metrics.stuckEvents()).containsExactly(
                "stuck " + PARTITION_0, "unstuck " + PARTITION_0, "stuck " + PARTITION_0);
    }

    @Test
    void GIVEN_a_partition_lost_and_back_WHEN_the_event_succeeds_THEN_the_partition_is_not_reported_again() {
        fail(event("A", 5, 10));
        rig.inbox.released(Rig.STREAM, 0);

        rig.applyInTx(event("A", 5, 10));

        assertThat(rig.metrics.stuckEvents()).containsExactly("stuck " + PARTITION_0, "unstuck " + PARTITION_0);
        fail(event("B", 7, 11));   // the next failure is a new one
        assertThat(rig.metrics.stuckEvents()).hasSize(3).last().isEqualTo("stuck " + PARTITION_0);
    }

    @Test
    void GIVEN_a_partition_lost_and_back_WHEN_the_database_fails_on_a_later_event_THEN_it_is_stuck_since_now() {
        // Another instance may have applied the failed event since: its age would raise a false alert.
        // The mark of the failed event cannot be read, so the inbox cannot tell whether it was passed over.
        MarkStore unreadable = new MarkStore() {
            @Override
            public Advance advance(String consumer, InboxEvent event, int window) {
                return rig.store.advance(consumer, event, window);
            }

            @Override
            public Optional<Mark> find(String consumer, MarkKey key) {
                throw new MarkStoreException("connection lost", null);
            }
        };
        MarkInbox inbox = MarkInbox.builder(CONSUMER, unreadable, rig.transactions).metrics(rig.metrics).build();
        assertThatThrownBy(() -> rig.transactions.run(() -> inbox.apply(event("A", 5, 10), () -> {
            throw new IllegalStateException("boom");
        }))).isInstanceOf(IllegalStateException.class);
        Instant first = rig.metrics.stuck().get(PARTITION_0);
        inbox.released(Rig.STREAM, 0);

        assertThatThrownBy(() -> rig.transactions.run(() -> inbox.apply(event("B", 7, 11), () -> { })))
                .isInstanceOf(MarkStoreException.class);

        assertThat(rig.metrics.stuck()).containsOnlyKeys(PARTITION_0);
        assertThat(rig.metrics.stuck().get(PARTITION_0)).isAfter(first);
    }

    @Test
    void GIVEN_an_event_passed_over_WHEN_its_partition_is_released_during_the_check_THEN_it_is_reported_only_once() {
        // Another consumer of the application rebalances while this one reads the mark of the failed event.
        MarkInbox[] inbox = new MarkInbox[1];
        MarkStore store = new MarkStore() {
            @Override
            public Advance advance(String consumer, InboxEvent event, int window) {
                return rig.store.advance(consumer, event, window);
            }

            @Override
            public Optional<Mark> find(String consumer, MarkKey key) {
                inbox[0].released(Rig.STREAM, 0);
                return rig.store.find(consumer, key);
            }
        };
        inbox[0] = MarkInbox.builder(CONSUMER, store, rig.transactions).metrics(rig.metrics).build();
        assertThatThrownBy(() -> rig.transactions.run(() -> inbox[0].apply(event("A", 5, 10), () -> {
            throw new IllegalStateException("boom");
        }))).isInstanceOf(IllegalStateException.class);

        rig.transactions.run(() -> inbox[0].apply(event("B", 7, 11), () -> { }));
        rig.transactions.run(() -> inbox[0].apply(event("B", 8, 12), () -> { }));

        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failure_being_reported_WHEN_another_thread_releases_the_partition_THEN_it_does_not_stay_stuck()
            throws InterruptedException {
        FailureMemory[] memory = new FailureMemory[1];
        Thread release = new Thread(() -> memory[0].release(Rig.STREAM, 0));
        AtomicBoolean stuck = new AtomicBoolean();
        memory[0] = new FailureMemory(new FailureMemory.Listener() {
            @Override
            public void stuck(String stream, int partition, Instant since) {
                release.start();
                try {
                    release.join(200);   // time for the release to overtake this report, if it can
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                stuck.set(true);
            }

            @Override
            public void unstuck(String stream, int partition) {
                stuck.set(false);
            }
        });

        memory[0].remember(event("A", 5, 10), FailureMemory.Kind.FAILED);
        release.join();

        assertThat(stuck).isFalse();
    }

    @Test
    void GIVEN_a_partition_lost_and_back_WHEN_the_failed_event_was_passed_over_THEN_the_skip_is_still_reported() {
        fail(event("A", 5, 10));
        rig.inbox.released(Rig.STREAM, 0);

        rig.applyInTx(event("B", 7, 11));

        assertThat(rig.metrics.unrecordedSkips()).isEqualTo(1);
        assertThat(rig.metrics.stuck()).isEmpty();
    }

    @Test
    void GIVEN_a_stuck_partition_WHEN_this_instance_loses_others_THEN_it_stays_stuck() {
        fail(event("A", 5, 10));

        rig.inbox.released(Rig.STREAM, 1);
        rig.inbox.released("another", 0);

        assertThat(rig.metrics.stuckEvents()).containsExactly("stuck " + PARTITION_0);
    }
}
