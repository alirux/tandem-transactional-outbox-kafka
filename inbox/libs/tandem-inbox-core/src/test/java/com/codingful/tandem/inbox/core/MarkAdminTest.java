package com.codingful.tandem.inbox.core;

import static com.codingful.tandem.inbox.core.Rig.CONSUMER;
import static com.codingful.tandem.inbox.core.Rig.SOURCE;
import static com.codingful.tandem.inbox.core.Rig.event;
import static com.codingful.tandem.inbox.core.Rig.key;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;

/** {@link MarkAdmin} on the in memory store (LLD-core §12.6). */
class MarkAdminTest {

    private static final Audit AUDIT = new Audit("alice", "poison event, INC-7");

    private final Rig rig = new Rig(OrderViolationPolicy.FAIL, 8);
    private final MarkAdmin admin = MarkAdmin.builder(rig.store, rig.transactions).metrics(rig.metrics).build();

    private void applyAll(String aggregate, long... ids) {
        for (long id : ids) {
            rig.applyInTx(event(aggregate, id, 100 + id));
        }
    }

    @Test
    void everyOperationNeedsATransactionBeforeTouchingTheStore() {
        rig.store.failNext(new SQLException("must not be reached"));
        assertThatThrownBy(() -> admin.mark(CONSUMER, key("A"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.skip(CONSUMER, key("A"), 1, AUDIT)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.reset(MarkSelector.source(CONSUMER, SOURCE), 1, AUDIT))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.resetDryRun(MarkSelector.source(CONSUMER, SOURCE), 1))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.deleteMarks(CONSUMER, AUDIT)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.deleteMarksDryRun(CONSUMER)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.operations(CONSUMER, Long.MAX_VALUE, 10)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.lastWrite(CONSUMER)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.summary(CONSUMER)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admin.lastWrite(MarkSelector.source(CONSUMER, SOURCE)))
                .isInstanceOf(IllegalStateException.class);
        // the injected failure is still pending: no operation reached the store
        assertThatThrownBy(() -> rig.transactions.call(() -> admin.mark(CONSUMER, key("A"))))
                .isInstanceOf(MarkStoreException.class);
    }

    @Test
    void validatesItsArguments() {
        rig.transactions.run(() -> {
            assertThatThrownBy(() -> admin.reset(MarkSelector.source(CONSUMER, SOURCE), Long.MIN_VALUE, AUDIT))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> admin.skip(" ", key("A"), 1, AUDIT)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> admin.skip(CONSUMER, key("A"), 1, null)).isInstanceOf(NullPointerException.class);
        });
        assertThatThrownBy(() -> new Audit("alice", " ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Audit("alice", "x".repeat(Audit.MAX_REASON + 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MarkSelector(CONSUMER, SOURCE, null, "A"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarkAdmin.builder(rig.store, rig.transactions).window(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readsTheAuditTrailNewestFirstWithinItsLimit() {
        applyAll("A", 1, 2);
        rig.transactions.run(() -> {
            admin.skip(CONSUMER, key("A"), 5, AUDIT);
            admin.reset(MarkSelector.source(CONSUMER, SOURCE), 2, AUDIT);
        });
        java.util.List<Operation> all = rig.transactions.call(() -> admin.operations(CONSUMER, Long.MAX_VALUE, 10));
        assertThat(all).extracting(Operation::kind).containsExactly(OperationKind.RESET, OperationKind.SKIP);
        assertThat(all.get(1).operator()).isEqualTo("alice");
        assertThat(rig.transactions.call(() -> admin.operations(CONSUMER, all.get(0).id(), 10)))
                .extracting(Operation::kind).containsExactly(OperationKind.SKIP);
        assertThat(rig.transactions.call(() -> admin.operations(CONSUMER, Long.MAX_VALUE, 1))).hasSize(1);
        rig.transactions.run(() -> {
            assertThatThrownBy(() -> admin.operations(CONSUMER, Long.MAX_VALUE, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> admin.operations(CONSUMER, Long.MAX_VALUE, com.codingful.tandem.inbox.core.port.InboxAdmin.MAX_OPERATIONS + 1))
                    .isInstanceOf(IllegalArgumentException.class);
        });
    }

    @Test
    void readsTheLatestWriteOfASelection() {
        assertThat(rig.transactions.call(() -> admin.lastWrite(CONSUMER))).isEmpty();
        applyAll("A", 1);
        java.time.Instant written = rig.transactions.call(() -> admin.mark(CONSUMER, key("A"))).orElseThrow().updatedAt();
        assertThat(rig.transactions.call(() -> admin.lastWrite(CONSUMER))).contains(written);
        assertThat(rig.transactions.call(() -> admin.lastWrite(MarkSelector.aggregate(CONSUMER, key("A")))))
                .contains(written);
        assertThat(rig.transactions.call(() -> admin.lastWrite(MarkSelector.aggregate(CONSUMER, key("B"))))).isEmpty();
    }

    @Test
    void summarisesTheMarksOfAConsumerName() {
        assertThat(rig.transactions.call(() -> admin.summary(CONSUMER)).marks()).isZero();
        applyAll("A", 1, 2);
        applyAll("B", 1);
        MarkSummary summary = rig.transactions.call(() -> admin.summary(CONSUMER));
        assertThat(summary.consumer()).isEqualTo(CONSUMER);
        assertThat(summary.marks()).isEqualTo(2);
        assertThat(summary.writtenRecently()).isEqualTo(2);
        assertThat(summary.streams()).singleElement().satisfies(s -> {
            assertThat(s.source()).isEqualTo(SOURCE);
            assertThat(s.marks()).isEqualTo(2);
            assertThat(s.partitions()).isNotEmpty();
        });
        assertThatThrownBy(() -> rig.transactions.call(() -> admin.summary(" ")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readsTheMark() {
        applyAll("A", 1, 2);
        Mark mark = rig.transactions.call(() -> admin.mark(CONSUMER, key("A"))).orElseThrow();
        assertThat(mark.mark()).isEqualTo(2);
        assertThat(mark.recentIds()).containsExactly(2L, 1L);
        assertThat(mark.position()).isEqualTo(new Position(0, 102));
        assertThat(rig.transactions.call(() -> admin.mark(CONSUMER, key("none")))).isEmpty();
    }

    @Test
    void GIVEN_an_applied_event_WHEN_a_later_one_is_skipped_THEN_the_mark_stays_and_the_skip_is_counted_and_recorded() {
        applyAll("A", 1);
        Mark after = rig.transactions.call(() -> admin.skip(CONSUMER, key("A"), 5, AUDIT));
        assertThat(after.mark()).isEqualTo(1);
        assertThat(after.recentIds()).containsExactly(5L, 1L);
        assertThat(after.skippedIds()).containsExactly(5L);
        assertThat(rig.metrics.skipped()).isEqualTo(1);
        assertThat(rig.metrics.count("skipped", CONSUMER, SOURCE)).isEqualTo(1);
        assertThat(rig.store.operations()).singleElement()
                .satisfies(op -> {
                    assertThat(op.kind()).isEqualTo("SKIP");
                    assertThat(op.audit()).isEqualTo(AUDIT);
                    assertThat(op.markBefore()).isEqualTo(1L);
                    assertThat(op.markAfter()).isEqualTo(1L);
                });
    }

    @Test
    void GIVEN_a_skip_in_a_larger_transaction_WHEN_it_rolls_back_THEN_no_skip_is_counted() {
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            admin.skip(CONSUMER, key("A"), 5, AUDIT);
            throw new IllegalStateException("the caller's own failure");
        })).hasMessage("the caller's own failure");

        assertThat(rig.store.operations()).isEmpty();
        assertThat(rig.metrics.skipped()).isZero();
    }

    @Test
    void resetLowersBelowFromIdAndItsDryRunWritesNothing() {
        applyAll("A", 1, 2, 3, 4);
        applyAll("B", 1);
        MarkSelector selector = MarkSelector.source(CONSUMER, SOURCE);
        assertThat(rig.transactions.call(() -> admin.resetDryRun(selector, 3))).isEqualTo(1);
        assertThat(rig.store.operations()).isEmpty();
        assertThat(rig.transactions.call(() -> admin.reset(selector, 3, AUDIT))).isEqualTo(1);
        Mark a = rig.transactions.call(() -> admin.mark(CONSUMER, key("A"))).orElseThrow();
        assertThat(a.mark()).isEqualTo(2);
        assertThat(a.recentIds()).containsExactly(2L, 1L);
        assertThat(a.position()).isNull();
        assertThat(rig.metrics.skipped()).isZero();
    }

    @Test
    void deleteRemovesTheConsumersMarksAndItsDryRunWritesNothing() {
        applyAll("A", 1);
        applyAll("B", 1);
        assertThat(rig.transactions.call(() -> admin.deleteMarksDryRun(CONSUMER))).isEqualTo(2);
        assertThat(rig.store.marks()).hasSize(2);
        assertThat(rig.transactions.call(() -> admin.deleteMarks(CONSUMER, AUDIT))).isEqualTo(2);
        assertThat(rig.store.marks()).isEmpty();
    }

    @Test
    void aStoreFailureMarksTheTransactionRollbackOnly() {
        applyAll("A", 1);
        rig.store.failNext(new SQLException("boom"));
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            try {
                admin.skip(CONSUMER, key("A"), 5, AUDIT);
            } catch (MarkStoreException swallowed) {
                // a caller that swallows the failure still gets a rollback
            }
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("rollback only");
        assertThat(rig.metrics.skipped()).isZero();
    }

    // LLD-core §12.5: the operations keep the diagnosis right.

    @Test
    void aSkippedFailedRecordIsADuplicateWhenRetriedAndNeverReported() {
        applyAll("A", 1);
        rig.applyFailing(event("A", 2, 102), new RuntimeException("poison"));
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), 2, AUDIT));
        assertThat(rig.applyInTx(event("A", 2, 102))).isEqualTo(Outcome.DUPLICATE);
        assertThat(rig.applyInTx(event("A", 3, 103))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.orderViolations()).isZero();
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void aSkippedFailedRecordPassedByItsPartitionIsNotReported() {
        rig.applyFailing(event("A", 2, 102), new RuntimeException("poison"));
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), 2, AUDIT));
        assertThat(rig.applyInTx(event("B", 1, 103))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void GIVEN_a_foreign_event_skipped_WHEN_the_producer_goes_on_THEN_its_events_are_applied_and_the_foreign_one_stays_refused() {
        long foreignId = 1_732_000_000_000L;
        applyAll("A", 1);
        rig.applyFailing(event("A", foreignId, 102), new RuntimeException("not of this producer"));
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), foreignId, AUDIT));
        for (long id = 2; id <= 20; id++) {
            assertThat(rig.applyInTx(event("A", id, 200 + id))).isEqualTo(Outcome.APPLIED);
        }
        // Published again at a new offset, long after it left the window of the last ids.
        assertThat(rig.applyInTx(event("A", foreignId, 300))).isEqualTo(Outcome.DUPLICATE);
        assertThat(rig.metrics.orderViolations()).isZero();
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void GIVEN_a_skipped_event_the_mark_has_passed_WHEN_it_is_published_again_THEN_the_window_alone_tells_it_from_a_violation() {
        applyAll("A", 1);
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), 2, AUDIT));
        applyAll("A", 3);
        assertThat(rig.applyInTx(event("A", 2, 200))).isEqualTo(Outcome.DUPLICATE);
        applyAll("A", 4, 5, 6, 7, 8, 9, 10);
        assertThatThrownBy(() -> rig.applyInTx(event("A", 2, 201))).isInstanceOf(OrderViolationException.class);
    }

    @Test
    void GIVEN_a_skip_undone_by_a_reset_WHEN_the_event_is_read_again_THEN_it_is_applied() {
        applyAll("A", 1);
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), 5, AUDIT));
        MarkSelector selector = MarkSelector.aggregate(CONSUMER, key("A"));
        assertThat(rig.transactions.call(() -> admin.resetDryRun(selector, 5))).isEqualTo(1);
        assertThat(rig.transactions.call(() -> admin.reset(selector, 5, AUDIT))).isEqualTo(1);
        assertThat(rig.transactions.call(() -> admin.mark(CONSUMER, key("A"))).orElseThrow().position())
                .isEqualTo(new Position(0, 101));
        assertThat(rig.applyInTx(event("A", 5, 105))).isEqualTo(Outcome.APPLIED);
    }

    @Test
    void aSkippedHeldRecordIsADuplicateWhenRetried() {
        applyAll("A", 5);
        Throwable held = org.assertj.core.api.Assertions.catchThrowable(() -> rig.applyInTx(event("A", 3, 200)));
        assertThat(held).isInstanceOf(OrderViolationException.class);
        rig.transactions.run(() -> admin.skip(CONSUMER, key("A"), 3, AUDIT));
        assertThat(rig.applyInTx(event("A", 3, 200))).isEqualTo(Outcome.DUPLICATE);
        assertThat(rig.applyInTx(event("B", 1, 201))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void aResetHeldRecordPassedByItsPartitionIsNotReported() {
        applyAll("A", 5);
        org.assertj.core.api.Assertions.catchThrowable(() -> rig.applyInTx(event("A", 3, 200)));
        rig.transactions.run(() -> admin.reset(MarkSelector.aggregate(CONSUMER, key("A")), 3, AUDIT));
        assertThat(rig.applyInTx(event("B", 1, 201))).isEqualTo(Outcome.APPLIED);
        assertThat(rig.metrics.unrecordedSkips()).isZero();
    }

    @Test
    void afterAResetTheRewoundEventsAreAppliedAgainInOrder() {
        applyAll("A", 1, 2, 3, 4);
        rig.transactions.run(() -> admin.reset(MarkSelector.aggregate(CONSUMER, key("A")), 2, AUDIT));
        for (long id = 2; id <= 4; id++) {
            assertThat(rig.applyInTx(event("A", id, 100 + id))).isEqualTo(Outcome.APPLIED);
        }
        assertThat(rig.applyInTx(event("A", 1, 101))).isEqualTo(Outcome.DUPLICATE);
        assertThat(rig.metrics.orderViolations()).isZero();
    }
}
