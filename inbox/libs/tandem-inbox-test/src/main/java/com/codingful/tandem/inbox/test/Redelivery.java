package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxHandler;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.core.port.TransactionContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Drives a handler through a crash before the commit, an offset rewind, a republish, an unserialized
 * producer and a reset, on one store, and reports how many times each effect was invoked and committed
 * (LLD-test §5). Plain Java, no test framework, any store.
 *
 * <pre>{@code
 * Redelivery.Report report = Redelivery.of(markStore, transactionContext, unitOfWork)
 *         .handler(event -> () -> balances.credit(event))
 *         .events(events)
 *         .state(() -> balances.all())
 *         .reset(markStore::reset)
 *         .run();
 * report.assertCorrect();
 * }</pre>
 *
 * <p>The events of one aggregate must be at most as many as the window of the inbox it builds (8), or
 * the diagnosis of the republish step could not tell a republish from an ordering violation.
 */
public final class Redelivery {

    private static final String CONSUMER = "redelivery";
    private static final int WINDOW = 8;

    /**
     * Runs work in a new transaction of the store under test: {@code InMemoryTransactions::run}, a
     * {@code JdbcTransactions} unit of work, a Spring {@code TransactionTemplate} (LLD-test §5).
     */
    @FunctionalInterface
    public interface UnitOfWork {

        /**
         * @param work what to run; it commits when it returns and rolls back when it throws
         * @throws Exception when the transaction fails or {@code work} threw
         */
        void inTransaction(Runnable work) throws Exception;
    }

    /**
     * Lowers a mark, outside any transaction, for the reset step: {@code InMemoryMarkStore::reset}, the
     * operator's reset of a real store (LLD-test §5).
     */
    @FunctionalInterface
    public interface MarkResetter {

        /**
         * @param consumer the consumer name
         * @param key      the mark's key
         * @param mark     the new mark; the event ids above it are applied again
         * @throws Exception when the mark cannot be lowered; the run stops
         */
        void reset(String consumer, MarkKey key, long mark) throws Exception;
    }

    /**
     * An event's counts in one step.
     *
     * @param key         the event's mark key
     * @param id          the event's id
     * @param invocations how many times the handler ran
     * @param committed   how many of those ran in a transaction that committed
     */
    public record Application(MarkKey key, long id, int invocations, int committed) {
    }

    /**
     * What one step did.
     *
     * @param number                 the step, 1 to 5
     * @param name                   what the step simulates
     * @param ran                    whether it ran; only the reset step may not
     * @param outcomes               the inbox's outcome per event, in order, of its last attempt
     * @param applications           the counts per event
     * @param stateChanged           whether the state differs from before the step; {@code false} with no
     *                               state supplied
     * @param stateDiffersFromStep1  whether the state differs from the one after step 1; {@code false}
     *                               with no state supplied
     */
    public record Step(int number, String name, boolean ran, List<Outcome> outcomes,
                       List<Application> applications, boolean stateChanged, boolean stateDiffersFromStep1) {
    }

    /**
     * The result of a run (LLD-test §5).
     *
     * @param steps   the five steps, in order
     * @param metrics what the inbox reported over the whole run
     */
    public record Report(List<Step> steps, RecordingMetrics metrics) {

        /**
         * @param event an event of the run
         * @return how many times the handler ran for it, every step
         */
        public int invocations(InboxEvent event) {
            return total(event, Application::invocations);
        }

        /**
         * @param event an event of the run
         * @return how many of those invocations committed, every step
         */
        public int committed(InboxEvent event) {
            return total(event, Application::committed);
        }

        private int total(InboxEvent event, java.util.function.ToIntFunction<Application> count) {
            return steps.stream().flatMap(s -> s.applications().stream())
                    .filter(a -> a.key().equals(event.key()) && a.id() == event.id()).mapToInt(count).sum();
        }

        /**
         * Checks the report against the table of LLD-test §5. Invocations that did not commit are the sign
         * of an effect outside the transaction: they are counted, not a failure.
         *
         * @throws AssertionError listing every departure, naming the step and the event ids, never a
         *                        value of the state
         */
        public void assertCorrect() {
            List<String> violations = new ArrayList<>();
            for (Step step : steps) {
                if (!step.ran()) {
                    continue;
                }
                check(step, violations);
            }
            long expectedViolations = steps.get(3).applications().size();
            if (metrics.orderViolations() != expectedViolations) {
                violations.add("the inbox reported " + metrics.orderViolations()
                        + " ordering violations, expected " + expectedViolations + " (step 4 only)");
            }
            if (!violations.isEmpty()) {
                throw new AssertionError("redelivery: " + violations.size() + " departure(s) from what a correct handler does:\n  "
                        + String.join("\n  ", violations));
            }
        }

        private static void check(Step step, List<String> violations) {
            String at = "step " + step.number() + " (" + step.name() + "): ";
            for (int i = 0; i < step.applications().size(); i++) {
                Application a = step.applications().get(i);
                String event = "event id=" + a.id() + " subject=" + a.key().aggregateId() + " ";
                Outcome outcome = step.outcomes().get(i);
                switch (step.number()) {
                    case 1, 5 -> {
                        if (a.committed() != 1 || outcome != Outcome.APPLIED) {
                            violations.add(at + event + "committed " + a.committed()
                                    + " time(s), outcome " + outcome + ", expected once and APPLIED");
                        }
                    }
                    case 2, 3 -> {
                        if (a.committed() != 0 || outcome == Outcome.APPLIED) {
                            violations.add(at + event + "committed " + a.committed()
                                    + " time(s), outcome " + outcome + ", expected none");
                        }
                        if (step.number() == 3 && outcome == Outcome.ORDER_VIOLATION) {
                            violations.add(at + event + "reported an ordering violation for a republish");
                        }
                    }
                    default -> {
                        if (a.invocations() != 0 || a.committed() != 0 || outcome != Outcome.ORDER_VIOLATION) {
                            violations.add(at + event + "outcome " + outcome + ", " + a.invocations()
                                    + " invocation(s), expected ORDER_VIOLATION and not applied");
                        }
                    }
                }
            }
            if (step.number() >= 2 && step.number() <= 4 && step.stateChanged()) {
                violations.add(at + "the state changed, expected it unchanged");
            }
            if (step.number() == 5 && step.stateDiffersFromStep1()) {
                violations.add(at + "the state differs from the one after the first step, expected equal: a handler that"
                        + " reads the current state and adds to it instead of setting it does this");
            }
        }
    }

    private final MarkStore store;
    private final TransactionContext transactions;
    private final UnitOfWork unitOfWork;
    private Function<InboxEvent, InboxHandler> handler;
    private List<InboxEvent> events;
    private Supplier<?> state;
    private MarkResetter resetter;

    private final RecordingMetrics metrics = new RecordingMetrics();
    private Map<String, int[]> counts;

    private Redelivery(MarkStore store, TransactionContext transactions, UnitOfWork unitOfWork) {
        this.store = Objects.requireNonNull(store, "store");
        this.transactions = Objects.requireNonNull(transactions, "transactions");
        this.unitOfWork = Objects.requireNonNull(unitOfWork, "unitOfWork");
    }

    /**
     * @param store        the store under test
     * @param transactions its transaction context
     * @param unitOfWork   runs work in a new transaction of that store
     * @return a run to configure; {@link #handler} and {@link #events} are required
     * @throws NullPointerException when an argument is {@code null}
     */
    public static Redelivery of(MarkStore store, TransactionContext transactions, UnitOfWork unitOfWork) {
        return new Redelivery(store, transactions, unitOfWork);
    }

    /**
     * @param handler the application's effect for one event, called at every invocation
     * @return this
     */
    public Redelivery handler(Function<InboxEvent, InboxHandler> handler) {
        this.handler = Objects.requireNonNull(handler, "handler");
        return this;
    }

    /**
     * @param events the events with their positions, in the producer's order per aggregate
     * @return this
     */
    public Redelivery events(List<InboxEvent> events) {
        this.events = List.copyOf(events);
        return this;
    }

    /**
     * @param state a snapshot of what the effect writes, compared with {@code equals} between steps; it
     *              must return a copy, not a live view
     * @return this
     */
    public Redelivery state(Supplier<?> state) {
        this.state = Objects.requireNonNull(state, "state");
        return this;
    }

    /**
     * @param resetter lowers a mark, for the last step; without it the step does not run
     * @return this
     */
    public Redelivery reset(MarkResetter resetter) {
        this.resetter = Objects.requireNonNull(resetter, "resetter");
        return this;
    }

    /**
     * Runs the five steps of LLD-test §5 in order.
     *
     * @return the report
     * @throws IllegalStateException    when the handler or the events are missing, or the unit of work or the
     *                                  reset fails with a checked exception, which is its cause
     * @throws IllegalArgumentException when an event has no position, or an aggregate more events than
     *                                  the window
     */
    public Report run() {
        if (handler == null || events == null || events.isEmpty()) {
            throw new IllegalStateException("handler and events are required");
        }
        Map<MarkKey, List<InboxEvent>> byKey = new LinkedHashMap<>();
        long maxOffset = 0;
        for (InboxEvent event : events) {
            if (event.position() == null) {
                throw new IllegalArgumentException("every event needs a position: id=" + event.id());
            }
            maxOffset = Math.max(maxOffset, event.position().offset());
            byKey.computeIfAbsent(event.key(), k -> new ArrayList<>()).add(event);
        }
        byKey.forEach((key, list) -> {
            if (list.size() > WINDOW) {
                throw new IllegalArgumentException("an aggregate has more events than the window of " + WINDOW
                        + ": subject=" + key.aggregateId());
            }
        });
        MarkInbox inbox = MarkInbox.builder(CONSUMER, store, transactions).window(WINDOW).metrics(metrics).build();
        long[] offset = {maxOffset};

        List<InboxEvent> republished = new ArrayList<>();
        events.forEach(e -> republished.add(moved(e, e.id(), ++offset[0])));
        List<InboxEvent> violating = new ArrayList<>();
        byKey.values().forEach(list -> {
            InboxEvent first = list.get(0);
            violating.add(moved(first, first.id() - 1, ++offset[0]));
        });
        List<InboxEvent> replayed = new ArrayList<>();
        events.forEach(e -> replayed.add(e));

        List<Step> steps = new ArrayList<>();
        Object afterStep1;
        steps.add(step(inbox, 1, "crash before the commit, then retry", events, true, null));
        afterStep1 = snapshot();
        steps.add(step(inbox, 2, "offset rewind", events, false, afterStep1));
        steps.add(step(inbox, 3, "republish at new offsets", republished, false, afterStep1));
        steps.add(step(inbox, 4, "id below the first, unserialized producer", violating, false, afterStep1));
        if (resetter == null) {
            steps.add(new Step(5, "reset and reprocess", false, List.of(), List.of(), false, false));
        } else {
            byKey.forEach((key, list) -> lower(key, list.get(0).id() - 1));
            steps.add(step(inbox, 5, "reset and reprocess", replayed, false, afterStep1));
        }
        return new Report(List.copyOf(steps), metrics);
    }

    private void lower(MarkKey key, long mark) {
        try {
            resetter.reset(CONSUMER, key, mark);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("the reset failed", e);
        }
    }

    private static InboxEvent moved(InboxEvent event, long id, long offset) {
        return new InboxEvent(event.source(), id, event.aggregateId(), event.stream(),
                new Position(event.position().partition(), offset), event.time(), event.traceHeaders());
    }

    private Object snapshot() {
        return state == null ? null : state.get();
    }

    private Step step(MarkInbox inbox, int number, String name, List<InboxEvent> input, boolean crash,
                      Object afterStep1) {
        Object before = snapshot();
        counts = new LinkedHashMap<>();
        List<Outcome> outcomes = new ArrayList<>();
        for (InboxEvent event : input) {
            counts.computeIfAbsent(countKey(event), k -> new int[2]);
            Outcome outcome = null;
            if (crash) {
                outcome = attempt(inbox, event, true);
            }
            if (outcome == null) {
                outcome = attempt(inbox, event, false);
            }
            outcomes.add(outcome);
        }
        List<Application> applications = new ArrayList<>();
        for (InboxEvent event : input) {
            int[] c = counts.get(countKey(event));
            applications.add(new Application(event.key(), event.id(), c[0], c[1]));
        }
        Object after = snapshot();
        return new Step(number, name, true, outcomes, applications,
                state != null && !Objects.equals(before, after),
                state != null && number > 1 && !Objects.equals(afterStep1, after));
    }

    private static String countKey(InboxEvent event) {
        return event.key() + "#" + event.id();
    }

    /** One attempt in its own transaction; {@code null} when it crashed on purpose. */
    private Outcome attempt(MarkInbox inbox, InboxEvent event, boolean crash) {
        AtomicReference<Outcome> outcome = new AtomicReference<>();
        InboxHandler counted = counting(event);
        try {
            unitOfWork.inTransaction(() -> {
                outcome.set(inbox.apply(event, counted));
                if (crash) {
                    throw new SimulatedCrash();
                }
            });
        } catch (Exception e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof SimulatedCrash) {
                    return null;
                }
            }
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("the unit of work failed", e);
        }
        return outcome.get();
    }

    private InboxHandler counting(InboxEvent event) {
        InboxHandler effect = handler.apply(event);
        int[] count = counts.get(countKey(event));
        return () -> {
            count[0]++;
            transactions.afterCompletion(committed -> {
                if (committed) {
                    count[1]++;
                }
            });
            effect.handle();
        };
    }

    /** The crash before the commit that step 1 simulates. */
    private static final class SimulatedCrash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SimulatedCrash() {
            super("crash before the commit, simulated by Redelivery", null, false, false);
        }
    }
}
