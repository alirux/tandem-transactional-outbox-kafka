package com.codingful.tandem.inbox.core;

import static com.codingful.tandem.inbox.core.Rig.CONSUMER;
import static com.codingful.tandem.inbox.core.Rig.event;
import static com.codingful.tandem.inbox.core.Rig.key;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class MarkInboxTest {

    private final Rig rig = new Rig();
    private final AtomicInteger runs = new AtomicInteger();

    private Outcome apply(InboxEvent event) {
        return rig.transactions.call(() -> rig.inbox.apply(event, runs::incrementAndGet));
    }

    private Mark mark(String aggregate) {
        return rig.store.marks().get(new InMemoryMarkStore.Key(CONSUMER, key(aggregate)));
    }

    @Test
    void newEventIsAppliedAndAdvancesTheMark() {
        assertThat(apply(event("a", 5, 10))).isEqualTo(Outcome.APPLIED);
        assertThat(runs).hasValue(1);
        assertThat(mark("a").mark()).isEqualTo(5);
        assertThat(mark("a").position()).isEqualTo(new Position(0, 10));
    }

    @Test
    void sameRecordTwiceIsADuplicateAndTheHandlerDoesNotRun() {
        apply(event("a", 5, 10));
        assertThat(apply(event("a", 5, 10))).isEqualTo(Outcome.DUPLICATE);
        assertThat(runs).hasValue(1);
        assertThat(rig.metrics.duplicates()).isEqualTo(1);
    }

    @Test
    void republishAtANewOffsetIsADuplicate() {
        apply(event("a", 5, 10));
        assertThat(apply(event("a", 5, 20))).isEqualTo(Outcome.DUPLICATE);
        assertThat(runs).hasValue(1);
        assertThat(mark("a").position()).isEqualTo(new Position(0, 10));
    }

    @Test
    void lowerIdNeverAppliedAtANewOffsetIsAnOrderViolationAndIsDiscarded() {
        apply(event("a", 5, 10));
        assertThat(apply(event("a", 3, 11))).isEqualTo(Outcome.ORDER_VIOLATION);
        assertThat(runs).hasValue(1);
        assertThat(mark("a").mark()).isEqualTo(5);
        assertThat(rig.metrics.orderViolations()).isEqualTo(1);
        assertThat(rig.metrics.applied()).isEqualTo(1);
    }

    @Test
    void aggregatesAreIndependent() {
        apply(event("a", 5, 10));
        assertThat(apply(event("b", 1, 11))).isEqualTo(Outcome.APPLIED);
        assertThat(runs).hasValue(2);
    }

    @Test
    void failPolicyThrowsAndRollsBack() {
        Rig fail = new Rig(OrderViolationPolicy.FAIL, 8);
        fail.applyInTx(event("a", 5, 10));
        InboxEvent late = event("a", 3, 11);
        assertThatThrownBy(() -> fail.transactions.run(() -> fail.inbox.apply(late, runs::incrementAndGet)))
                .isInstanceOf(OrderViolationException.class)
                .satisfies(e -> {
                    OrderViolationException ex = (OrderViolationException) e;
                    assertThat(ex.event()).isEqualTo(late);
                    assertThat(ex.found().mark()).isEqualTo(5);
                });
        assertThat(runs).hasValue(0);
        assertThat(fail.metrics.orderViolations()).isEqualTo(1);
        assertThat(fail.store.marks().get(new InMemoryMarkStore.Key(CONSUMER, key("a"))).mark()).isEqualTo(5);
    }

    @Test
    void failPolicyMarksTheTransactionRollbackOnlyEvenIfTheCallerSwallowsIt() {
        Rig fail = new Rig(OrderViolationPolicy.FAIL, 8);
        fail.applyInTx(event("a", 5, 10));
        assertThatThrownBy(() -> fail.transactions.run(() -> {
            try {
                fail.inbox.apply(event("a", 3, 11), () -> { });
            } catch (OrderViolationException swallowed) {
                // the caller carries on
            }
        })).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void noTransactionFailsBeforeTheStoreIsTouched() {
        assertThatThrownBy(() -> rig.inbox.apply(event("a", 1, 1), runs::incrementAndGet))
                .isInstanceOf(IllegalStateException.class);
        assertThat(runs).hasValue(0);
        assertThat(rig.store.marks()).isEmpty();
        assertThat(rig.metrics.handlerFailures()).isZero();
    }

    @Test
    void uncheckedHandlerExceptionIsRethrownUnchangedAndRollsBack() {
        IllegalArgumentException failure = new IllegalArgumentException("boom");
        assertThatThrownBy(() -> rig.transactions.run(() -> rig.inbox.apply(event("a", 5, 10), () -> {
            throw failure;
        }))).isSameAs(failure);
        assertThat(rig.store.marks()).isEmpty();
        assertThat(rig.metrics.handlerFailures(IllegalArgumentException.class.getName())).isEqualTo(1);
        assertThat(rig.metrics.handlerFailures()).isEqualTo(1);
        assertThat(rig.metrics.applied()).isZero();
    }

    @Test
    void checkedHandlerExceptionIsWrappedWithTheCause() {
        SQLException failure = new SQLException("checked");
        assertThatThrownBy(() -> rig.transactions.run(() -> rig.inbox.apply(event("a", 5, 10), () -> {
            throw failure;
        }))).isInstanceOf(InboxHandlerException.class).hasCause(failure);
        assertThat(rig.store.marks()).isEmpty();
        assertThat(rig.metrics.handlerFailures(SQLException.class.getName())).isEqualTo(1);
        assertThat(rig.metrics.handlerFailures()).isEqualTo(1);
    }

    @Test
    void errorIsRethrownUnchanged() {
        StackOverflowError failure = new StackOverflowError("deep");
        assertThatThrownBy(() -> rig.transactions.run(() -> rig.inbox.apply(event("a", 5, 10), () -> {
            throw failure;
        }))).isSameAs(failure);
        assertThat(rig.store.marks()).isEmpty();
        assertThat(rig.metrics.handlerFailures(StackOverflowError.class.getName())).isEqualTo(1);
    }

    @Test
    void callerSwallowingTheHandlerFailureStillRollsBack() {
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            try {
                rig.inbox.apply(event("a", 5, 10), () -> {
                    throw new RuntimeException("boom");
                });
            } catch (RuntimeException swallowed) {
                // returns normally
            }
        })).isInstanceOf(IllegalStateException.class);
        assertThat(rig.store.marks()).isEmpty();
        assertThat(rig.metrics.handlerFailures()).isEqualTo(1);
    }

    @Test
    void appliedIsCountedOnlyAfterTheCommit() {
        rig.transactions.run(() -> {
            rig.inbox.apply(event("a", 5, 10), () -> { });
            assertThat(rig.metrics.applied()).isZero();
            assertThat(rig.metrics.handleLatencies()).isEmpty();
        });
        assertThat(rig.metrics.applied()).isEqualTo(1);
        assertThat(rig.metrics.handleLatencies()).hasSize(1);
        assertThat(rig.metrics.count("applied", CONSUMER, Rig.SOURCE)).isEqualTo(1);
    }

    @Test
    void transactionRollingBackAfterApplyIsOneFailureWithNoException() {
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            assertThat(rig.inbox.apply(event("a", 5, 10), () -> { })).isEqualTo(Outcome.APPLIED);
            throw new IllegalStateException("flush failed");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(rig.metrics.handlerFailures("none")).isEqualTo(1);
        assertThat(rig.metrics.handlerFailures()).isEqualTo(1);
        assertThat(rig.metrics.applied()).isZero();
        assertThat(rig.metrics.handleLatencies()).isEmpty();
        assertThat(rig.store.marks()).isEmpty();
    }

    @Test
    void duplicateInARolledBackTransactionIsAFailedAttemptToo() {
        apply(event("a", 5, 10));
        assertThatThrownBy(() -> rig.transactions.run(() -> {
            assertThat(rig.inbox.apply(event("a", 5, 10), () -> { })).isEqualTo(Outcome.DUPLICATE);
            throw new IllegalStateException("later failure");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(rig.metrics.handlerFailures("none")).isEqualTo(1);
    }

    @Test
    void storeFailureIsRethrownAndCountedOnce() {
        SQLException cause = new SQLException("down");
        rig.store.failNext(cause);
        assertThatThrownBy(() -> rig.transactions.run(() -> rig.inbox.apply(event("a", 5, 10), runs::incrementAndGet)))
                .isInstanceOf(MarkStoreException.class)
                .hasCause(cause);
        assertThat(runs).hasValue(0);
        assertThat(rig.metrics.handlerFailures()).isEqualTo(1);
        assertThat(rig.metrics.handlerFailures(MarkStoreException.class.getName())).isEqualTo(1);
        assertThat(rig.store.marks()).isEmpty();
    }

    @Test
    void endToEndLatencyIsRecordedOnlyWhenTheEventHasATime() {
        rig.transactions.run(() -> rig.inbox.apply(event("a", 1, 1), () -> { }));
        assertThat(rig.metrics.endToEndLatencies()).isEmpty();
        InboxEvent timed = new InboxEvent("orders", 2, "a", "t", new Position(0, 2),
                Instant.now().minusSeconds(5), java.util.Map.of());
        rig.transactions.run(() -> rig.inbox.apply(timed, () -> { }));
        assertThat(rig.metrics.endToEndLatencies()).hasSize(1);
        assertThat(rig.metrics.endToEndLatencies().get(0)).isGreaterThanOrEqualTo(java.time.Duration.ofSeconds(4));
    }

    @Test
    void duplicatesRecordNeitherAppliedNorLatency() {
        apply(event("a", 5, 10));
        apply(event("a", 5, 10));
        assertThat(rig.metrics.applied()).isEqualTo(1);
        assertThat(rig.metrics.handleLatencies()).hasSize(1);
    }

    @Test
    void windowBoundsRepublishDetection() {
        Rig narrow = new Rig(OrderViolationPolicy.DISCARD, 1);
        narrow.applyInTx(event("a", 1, 1));
        narrow.applyInTx(event("a", 2, 2));
        assertThat(narrow.applyInTx(event("a", 1, 3))).isEqualTo(Outcome.ORDER_VIOLATION);
        assertThat(narrow.applyInTx(event("a", 2, 4))).isEqualTo(Outcome.DUPLICATE);
    }

    @Test
    void builderRejectsBadArguments() {
        assertThatThrownBy(() -> MarkInbox.builder(CONSUMER, rig.store, rig.transactions).window(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarkInbox.builder(" ", rig.store, rig.transactions))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarkInbox.builder("c".repeat(256), rig.store, rig.transactions))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarkInbox.builder(CONSUMER, null, rig.transactions))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> MarkInbox.builder(CONSUMER, rig.store, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void applyRejectsNulls() {
        rig.transactions.run(() -> {
            assertThatThrownBy(() -> rig.inbox.apply(null, () -> { })).isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> rig.inbox.apply(event("a", 1, 1), null)).isInstanceOf(NullPointerException.class);
        });
    }

    @Test
    void theFailureLogCarriesTheMessageOnOneQuotedLine() {
        assertThat(MarkInbox.message(new IllegalStateException("billing refuses customer mallory")))
                .isEqualTo(" message=\"billing refuses customer mallory\"");
        assertThat(MarkInbox.message(new IllegalStateException("two\nlines \"quoted\"\u001b[31m")))
                .isEqualTo(" message=\"two lines \\\"quoted\\\" [31m\"");
        assertThat(MarkInbox.message(new IllegalStateException())).isEmpty();
        assertThat(MarkInbox.message(new IllegalStateException("x".repeat(400))))
                .hasSize(" message=\"".length() + MarkInbox.MESSAGE_LIMIT + "...\"".length());
    }
}
