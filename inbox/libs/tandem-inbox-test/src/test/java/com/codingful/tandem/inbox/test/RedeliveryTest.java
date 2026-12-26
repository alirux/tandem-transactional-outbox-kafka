package com.codingful.tandem.inbox.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxHandler;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** {@link Redelivery} on the in memory store with three handlers (LLD-test §7). */
class RedeliveryTest {

    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final InMemoryMarkStore store = new InMemoryMarkStore(transactions);
    private final List<InboxEvent> events = new ArrayList<>();

    RedeliveryTest() {
        long offset = 0;
        for (String aggregate : List.of("a", "b")) {
            for (long id = 1; id <= 3; id++) {
                events.add(InboxEvent.of("billing", id, aggregate, "topic", new Position(0, offset++)));
            }
        }
    }

    private Redelivery redelivery(Function<InboxEvent, InboxHandler> handler, Map<String, Long> state) {
        return Redelivery.of(store, transactions, transactions::run)
                .handler(handler)
                .events(events)
                .state(() -> new HashMap<>(state))
                .reset(store::reset);
    }

    @Test
    void aCorrectSetStateHandlerPasses() {
        Map<String, Long> state = new HashMap<>();
        Redelivery.Report report = redelivery(e -> () -> state.put(e.aggregateId(), e.id()), state).run();

        assertThatCode(report::assertCorrect).doesNotThrowAnyException();
        assertThat(report.steps()).hasSize(5).allMatch(Redelivery.Step::ran);
        assertThat(report.committed(events.get(0))).isEqualTo(2);
        assertThat(report.invocations(events.get(0))).isEqualTo(3);
        assertThat(report.metrics().orderViolations()).isEqualTo(2);
    }

    @Test
    void anIncrementingHandlerFailsOnlyTheResetStep() {
        Map<String, Long> state = new HashMap<>();
        Redelivery.Report report = redelivery(e -> () -> state.merge(e.aggregateId(), 1L, Long::sum), state).run();

        assertThat(report.steps().subList(1, 4)).noneMatch(Redelivery.Step::stateChanged);
        assertThatThrownBy(report::assertCorrect)
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("step 5")
                .hasMessageContaining("adds to it instead of setting it")
                .hasMessageNotContaining("step 1")
                .hasMessageNotContaining("step 2")
                .hasMessageNotContaining("step 3")
                .hasMessageNotContaining("step 4");
    }

    @Test
    void anEffectOutsideTheTransactionShowsInvocationsAboveCommits() {
        AtomicInteger sent = new AtomicInteger();
        Redelivery.Report report = redelivery(e -> sent::incrementAndGet, new HashMap<>()).run();

        assertThatCode(report::assertCorrect).doesNotThrowAnyException();
        assertThat(report.invocations(events.get(0))).isGreaterThan(report.committed(events.get(0)));
        assertThat(sent.get()).isEqualTo(events.size() * 3);
    }

    @Test
    void withoutResetTheLastStepIsSkipped() {
        Map<String, Long> state = new HashMap<>();
        Redelivery.Report report = Redelivery.of(store, transactions, transactions::run)
                .handler(e -> () -> state.put(e.aggregateId(), e.id())).events(events).run();

        assertThat(report.steps().get(4).ran()).isFalse();
        assertThatCode(report::assertCorrect).doesNotThrowAnyException();
    }

    @Test
    void aResetThatFailsStopsTheRunWithItsCause() {
        SQLException refused = new SQLException("connection refused");
        Redelivery redelivery = redelivery(e -> () -> { }, new HashMap<>())
                .reset((consumer, key, mark) -> {
                    throw refused;
                });

        assertThatThrownBy(redelivery::run).isInstanceOf(IllegalStateException.class).hasCause(refused);
    }

    @Test
    void aResetThatFailsUncheckedReachesTheCallerUnchanged() {
        RuntimeException refused = new IllegalArgumentException("no such mark");
        Redelivery redelivery = redelivery(e -> () -> { }, new HashMap<>())
                .reset((consumer, key, mark) -> {
                    throw refused;
                });

        assertThatThrownBy(redelivery::run).isSameAs(refused);
    }
}
