package com.codingful.tandem.inbox.core;

import static com.codingful.tandem.inbox.core.Rig.CONSUMER;
import static com.codingful.tandem.inbox.core.Rig.event;
import static com.codingful.tandem.inbox.core.Rig.key;
import static com.codingful.tandem.inbox.core.Rig.noPosition;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
}
