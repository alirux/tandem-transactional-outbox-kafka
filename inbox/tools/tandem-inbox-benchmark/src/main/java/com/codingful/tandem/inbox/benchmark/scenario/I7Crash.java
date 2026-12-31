package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.ConsumerGroup;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Pacer;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@code I7}: crash and rebalance under load. Two consumers in one group read a paced load; every few
 * seconds one is killed (closed without committing its offsets, or with its transaction abandoned) and a new
 * one starts, which rebalances the group. At the end every event must have its effect exactly once;
 * what came back is discarded as a duplicate.
 */
public final class I7Crash implements Scenario {

    @Override
    public String id() {
        return "I7";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        String topic = context.newTopic(id(), "");
        int seconds = config.smoke() ? 4 : config.duration();
        Duration every = config.smoke() ? Duration.ofSeconds(1) : Duration.ofSeconds(Math.max(3, seconds / 10));
        long total = (long) seconds * config.rate();
        int aggregates = (int) Math.max(1, Math.min(config.aggregates(), total / 4));

        JdbcTransactions transactions = new JdbcTransactions(environment.billing());
        RecordingMetrics metrics = new RecordingMetrics();
        MarkInbox inbox = MarkInbox.builder("bench-i7", new JdbcMarkStore(transactions), transactions)
                .metrics(metrics).build();
        long amount = 0;
        AtomicBoolean producing = new AtomicBoolean(true);
        try (ConsumerGroup group = new ConsumerGroup(environment, topic, "bench-i7", inbox, transactions, null);
             EventSource source = new EventSource(environment.bootstrapServers())) {
            group.start(2);
            Thread killer = new Thread(() -> {
                int kills = 0;
                try {
                    while (producing.get()) {
                        Thread.sleep(every.toMillis());
                        if (producing.get()) {
                            group.crashOne(kills++ % 2 == 0 ? ConsumerGroup.Crash.AFTER_COMMIT
                                    : ConsumerGroup.Crash.IN_TRANSACTION);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "bench-killer");
            killer.setDaemon(true);
            killer.start();
            Pacer pacer = new Pacer(System.nanoTime(), config.rate());
            for (long n = 0; n < total; n++) {
                long intended = pacer.awaitIntended(n);
                source.send(EventSource.record(topic, "i7", aggregates, n, intended));
                amount += EventSource.amountOf(n);
            }
            source.flush();
            producing.set(false);
            killer.interrupt();
            killer.join();

            Ledger ledger = new Ledger(environment.billing());
            ledger.awaitEffects(total, Ledger.CATCH_UP);
            ConsumerGroup.Counts counts = group.counts();
            ledger.verify(report, "crash", total, amount, counts.failures.sum() + counts.appliedTwice.sum());
            report.check(source.failures() == 0, "crash: " + source.failures() + " sends failed");
            report.check(metrics.applied() == total, "crash: the metrics count " + metrics.applied() + " applied, "
                    + total + " sent");
            report.check(counts.applied.sum() == total, "crash: " + counts.applied.sum() + " applied, " + total + " sent");
            report.check(metrics.orderViolations() == 0, "crash: " + metrics.orderViolations() + " order violations");
            report.row(Row.of("crash", "events.sent", total, "events"));
            report.row(Row.of("crash", "effects", ledger.effects(), "events"));
            report.row(Row.of("crash", "applied", metrics.applied(), "events"));
            report.row(Row.of("crash", "duplicates", metrics.duplicates(), "events"));
            report.row(Row.of("crash", "order_violations", metrics.orderViolations(), "events"));
            report.row(Row.of("crash", "crashes", counts.crashes.sum(), "crashes"));
            report.row(Row.of("crash", "handler_failures", metrics.handlerFailures(), "events"));
            report.note(total + " events, " + counts.crashes.sum() + " crashes, " + metrics.duplicates()
                    + " duplicates discarded, " + ledger.effects() + " effects");
        }
        return report.finish();
    }
}
