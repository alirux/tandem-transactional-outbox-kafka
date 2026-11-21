package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Payloads;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.time.Duration;

/**
 * {@code E3}: an unserialized producer, on purpose. For {@code K} aggregates two transactions write without
 * {@code lockedWrite()}: the first inserts and holds its commit until the consumer has applied the event of
 * the second, then commits. The relay publishes the later id first, so the earlier one reaches the consumer
 * behind a higher mark: an order violation, discarded under the policy {@code discard}. The reorder happens
 * every time, so {@code order_violation.count} must equal {@code K} exactly; every other event is applied
 * once.
 */
public final class E3Unserialized implements Scenario {

    /** The amount of the event that must be discarded: if it reaches the balance, the sum shows it. */
    private static final long LOST = 100;
    private static final long KEPT = 1;

    @Override
    public String id() {
        return "E3";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        int k = context.config().reorders();
        int normal = k * 4;
        try (Chain chain = Chain.open(context, id(), null, null)) {
            Ledger ledger = chain.ledger();
            long sum = 0;
            for (int i = 0; i < k; i++) {
                String aggregate = "e3-reordered-" + i;
                chain.orders().writeReordered(aggregate,
                        Payloads.json(Payloads.customerOf(aggregate), LOST, 0),
                        Payloads.json(Payloads.customerOf(aggregate), KEPT, 0),
                        id -> ledger.has(aggregate, id), Duration.ofSeconds(30));
                sum += KEPT;
            }
            for (int i = 0; i < normal; i++) {
                String aggregate = "e3-serialized-" + (i % (k * 2));
                long amount = EventSource.amountOf(i);
                chain.orders().write(aggregate, "bench.event", Payloads.json(Payloads.customerOf(aggregate), amount, 0));
                sum += amount;
            }
            long expectedEffects = k + normal;
            long applied = chain.awaitApplied(expectedEffects, Ledger.CATCH_UP);
            report.check(applied > 0, "unserialized: " + chain.metrics().applied() + " applied, " + expectedEffects
                    + " expected");
            long deadline = System.nanoTime() + Ledger.CATCH_UP.toNanos();
            while (chain.metrics().orderViolations() < k && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            ledger.awaitEffects(expectedEffects, Duration.ofSeconds(5));
            ledger.verify(report, "unserialized", expectedEffects, sum, chain.group().counts().failures.sum());
            report.check(chain.metrics().orderViolations() == k, "unserialized: order_violation.count is "
                    + chain.metrics().orderViolations() + ", " + k + " reorders injected");
            report.row(Row.of("unserialized", "reorders.injected", k, "events"));
            report.row(Row.of("unserialized", "order_violations", chain.metrics().orderViolations(), "events"));
            report.row(Row.of("unserialized", "events.applied", chain.metrics().applied(), "events"));
            report.note(k + " reorders injected, order_violation.count " + chain.metrics().orderViolations() + ", "
                    + ledger.effects() + " effects");
        }
        return report.finish();
    }
}
