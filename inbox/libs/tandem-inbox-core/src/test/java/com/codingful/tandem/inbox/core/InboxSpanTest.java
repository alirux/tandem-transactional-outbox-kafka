package com.codingful.tandem.inbox.core;

import static com.codingful.tandem.inbox.core.Rig.CONSUMER;
import static com.codingful.tandem.inbox.core.Rig.event;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The span recorder around {@code apply} and its composite (LLD-observability §2.1, §2.4). */
class InboxSpanTest {

    /** Records what it is told, under a name, into a shared journal. */
    private static final class Journal implements InboxSpanRecorder {
        final String name;
        final List<String> calls;
        volatile boolean inScope;
        boolean enabled = true;
        RuntimeException failOnStart;

        Journal(String name, List<String> calls) {
            this.name = name;
            this.calls = calls;
        }

        @Override
        public boolean isEnabled() {
            return enabled;
        }

        @Override
        public Span start(String consumer, InboxEvent event) {
            if (failOnStart != null) {
                throw failOnStart;
            }
            calls.add(name + " start " + consumer + " " + event.id());
            return new Span() {
                @Override
                public Scope makeCurrent() {
                    calls.add(name + " open");
                    inScope = true;
                    return () -> {
                        inScope = false;
                        calls.add(name + " close");
                    };
                }

                @Override
                public void end(Outcome outcome) {
                    calls.add(name + " end " + outcome);
                }

                @Override
                public void fail(Throwable failure) {
                    calls.add(name + " fail " + failure.getClass().getSimpleName());
                }
            };
        }
    }

    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final Journal journal = new Journal("j", calls);
    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final InMemoryMarkStore store = new InMemoryMarkStore(transactions);

    private MarkInbox inbox(InboxSpanRecorder spans) {
        return MarkInbox.builder(CONSUMER, store, transactions).spans(spans).build();
    }

    @Test
    void eachOutcomeEndsTheSpanAndTheHandlerRunsInsideTheScope() {
        MarkInbox inbox = inbox(journal);
        boolean[] seenInScope = new boolean[1];
        transactions.run(() -> inbox.apply(event("A", 2, 10), () -> seenInScope[0] = journal.inScope));
        transactions.run(() -> inbox.apply(event("A", 2, 10), () -> { }));
        transactions.run(() -> inbox.apply(event("A", 1, 20), () -> { }));

        assertThat(seenInScope[0]).isTrue();
        assertThat(calls).containsExactly(
                "j start billing 2", "j open", "j close", "j end APPLIED",
                "j start billing 2", "j open", "j close", "j end DUPLICATE",
                "j start billing 1", "j open", "j close", "j end ORDER_VIOLATION");
    }

    @Test
    void aFailureEndsTheSpanWithTheHandlersOwnException() {
        MarkInbox inbox = inbox(journal);
        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event("A", 2, 10), () -> {
            throw new IOException("checked");
        }))).isInstanceOf(InboxHandlerException.class);

        assertThat(calls).containsExactly("j start billing 2", "j open", "j close", "j fail IOException");
    }

    @Test
    void aRecorderThatThrowsChangesNothing() {
        journal.failOnStart = new IllegalStateException("broken recorder");
        MarkInbox inbox = inbox(journal);
        assertThat(transactions.call(() -> inbox.apply(event("A", 2, 10), () -> { }))).isEqualTo(Outcome.APPLIED);
    }

    /** Where in the life of a span a tracing library breaks. */
    private enum Stage { MAKE_CURRENT, CLOSE, END, FAIL }

    /** A recorder that starts its span and then breaks at one stage, as an exporter shut down too early does. */
    private static InboxSpanRecorder breakingAt(Stage broken) {
        return new InboxSpanRecorder() {
            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            public Span start(String consumer, InboxEvent event) {
                return new Span() {
                    @Override
                    public Scope makeCurrent() {
                        breakIf(Stage.MAKE_CURRENT);
                        return () -> breakIf(Stage.CLOSE);
                    }

                    @Override
                    public void end(Outcome outcome) {
                        breakIf(Stage.END);
                    }

                    @Override
                    public void fail(Throwable failure) {
                        breakIf(Stage.FAIL);
                    }
                };
            }

            private void breakIf(Stage stage) {
                if (stage == broken) {
                    throw new IllegalStateException("tracing broken at " + stage);
                }
            }
        };
    }

    @ParameterizedTest
    @EnumSource(Stage.class)
    void GIVEN_tracing_that_breaks_midway_WHEN_an_event_is_consumed_THEN_it_is_applied_once_and_committed(Stage broken) {
        MarkInbox inbox = inbox(breakingAt(broken));
        int[] effects = new int[1];

        Outcome first = transactions.call(() -> inbox.apply(event("A", 2, 10), () -> effects[0]++));
        Outcome repeated = transactions.call(() -> inbox.apply(event("A", 2, 10), () -> effects[0]++));

        assertThat(first).isEqualTo(Outcome.APPLIED);
        assertThat(repeated).isEqualTo(Outcome.DUPLICATE);
        assertThat(effects[0]).isEqualTo(1);
    }

    @ParameterizedTest
    @EnumSource(Stage.class)
    void GIVEN_tracing_that_breaks_midway_WHEN_the_effect_fails_THEN_the_caller_sees_the_effects_own_failure(Stage broken) {
        MarkInbox inbox = inbox(breakingAt(broken));
        IllegalArgumentException failure = new IllegalArgumentException("the effect failed");

        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event("A", 2, 10), () -> {
            throw failure;
        }))).isSameAs(failure);

        // Rolled back, so the retry applies it.
        assertThat(transactions.call(() -> inbox.apply(event("A", 2, 10), () -> { }))).isEqualTo(Outcome.APPLIED);
    }

    @ParameterizedTest
    @EnumSource(Stage.class)
    void GIVEN_two_tracers_one_of_which_breaks_WHEN_events_are_consumed_THEN_the_other_still_gets_whole_spans(Stage broken) {
        MarkInbox inbox = inbox(InboxSpanRecorder.composite(breakingAt(broken), journal));

        transactions.run(() -> inbox.apply(event("A", 2, 10), () -> { }));
        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event("A", 3, 11), () -> {
            throw new IllegalArgumentException("the effect failed");
        }))).isInstanceOf(IllegalArgumentException.class);

        assertThat(calls).containsExactly(
                "j start billing 2", "j open", "j close", "j end APPLIED",
                "j start billing 3", "j open", "j close", "j fail IllegalArgumentException");
    }

    @Test
    void theNoopRecorderIsNeverCalled() {
        InboxSpanRecorder never = new InboxSpanRecorder() {
            @Override
            public Span start(String consumer, InboxEvent event) {
                throw new AssertionError("a disabled recorder was started");
            }
        };
        MarkInbox inbox = inbox(never);
        assertThat(transactions.call(() -> inbox.apply(event("A", 2, 10), () -> { }))).isEqualTo(Outcome.APPLIED);
    }

    @Test
    void theCompositeDropsTheDisabledAndReturnsASingleRecorderAsIs() {
        Journal off = new Journal("off", calls);
        off.enabled = false;
        assertThat(InboxSpanRecorder.composite()).isSameAs(InboxSpanRecorder.NOOP);
        assertThat(InboxSpanRecorder.composite(off)).isSameAs(InboxSpanRecorder.NOOP);
        assertThat(InboxSpanRecorder.composite(off, journal)).isSameAs(journal);
    }

    @Test
    void theCompositeCallsEachInOrderClosesInReverseAndIsolatesAFailingOne() {
        Journal second = new Journal("k", calls);
        Journal broken = new Journal("x", calls);
        broken.failOnStart = new IllegalStateException("broken recorder");
        MarkInbox inbox = inbox(InboxSpanRecorder.composite(journal, broken, second));
        transactions.run(() -> inbox.apply(event("A", 2, 10), () -> { }));

        assertThat(calls).containsExactly("j start billing 2", "k start billing 2", "j open", "k open",
                "k close", "j close", "j end APPLIED", "k end APPLIED");
    }

    @Test
    void theOutcomeAttributeIsLowerCase() {
        assertThat(InboxSpanAttributes.outcome(Outcome.ORDER_VIOLATION)).isEqualTo("order_violation");
        assertThat(InboxSpanAttributes.outcome(Outcome.APPLIED)).isEqualTo("applied");
    }
}
