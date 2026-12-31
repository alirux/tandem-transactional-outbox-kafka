package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.ConsumerGroup;
import com.codingful.tandem.inbox.benchmark.CpuUsage;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Latency;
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
import java.util.Locale;

/**
 * {@code I8}: the latency of the consumer at a fixed rate, without Tandem's outbox, so that it runs on every database:
 * from the intended time of the send to Kafka to the commit of the effect, four consumers in one group.
 */
public final class I8Latency implements Scenario {

    private static final int CONSUMERS = 4;

    @Override
    public String id() {
        return "I8";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        String topic = context.newTopic(id(), "");
        long warmup = (long) config.warmup() * config.rate();
        long total = warmup + (long) config.duration() * config.rate();
        int aggregates = (int) Math.max(1, Math.min(config.aggregates(), total / 4));
        JdbcTransactions transactions = new JdbcTransactions(environment.billing());
        MarkInbox inbox = MarkInbox.builder("bench-i8", new JdbcMarkStore(transactions), transactions).build();
        Latency latency = new Latency();
        // How late the driver itself sends: a latency is the consumer's only while this stays small.
        Latency lateness = new Latency();
        long amount = 0;
        try (ConsumerGroup group = new ConsumerGroup(environment, topic, "bench-i8", inbox, transactions, latency);
             EventSource source = new EventSource(environment.bootstrapServers())) {
            group.start(CONSUMERS);
            ConsumerGroup.Counts counts = group.counts();
            environment.timeline().variant("paced", counts.applied::sum);
            Pacer pacer = new Pacer(System.nanoTime(), config.rate());
            CpuUsage.Mark from = null;
            for (long n = 0; n < total; n++) {
                if (n == warmup) {
                    latency.discard();
                    lateness.discard();
                    from = environment.mark(counts.applied.sum());
                }
                long intended = pacer.awaitIntended(n);
                lateness.record(System.nanoTime() - intended);
                source.send(EventSource.record(topic, "i8", aggregates, n, intended));
                amount += EventSource.amountOf(n);
            }
            source.flush();
            CpuUsage.Mark to = environment.mark(counts.applied.sum());
            report.rows(environment.window(from, to).rows("paced", environment.database()));
            report.row(Row.of("paced", "memory." + environment.database().label() + ".peak",
                    Sizes.mib(environment.databasePeakMemory(from, to)), "MiB"));
            Ledger ledger = new Ledger(environment.billing());
            ledger.awaitEffects(total, Ledger.CATCH_UP);
            ledger.verify(report, "paced", total, amount, counts.failures.sum() + counts.appliedTwice.sum());
            report.check(source.failures() == 0, "paced: " + source.failures() + " sends failed");
            report.check(counts.duplicates.sum() == 0, "paced: " + counts.duplicates.sum() + " duplicates without a fault");
            report.check(counts.violations.sum() == 0, "paced: " + counts.violations.sum() + " order violations");
            report.row(Row.of("paced", "rate.target", config.rate(), "events/s"));
            report.row(Row.of("paced", "transactions.retried", counts.retries(), "transactions"));
            report.rows(latency.rows("paced", "latency"));
            report.rows(lateness.rows("paced", "driver.lateness"));
            report.note(String.format(Locale.ROOT, "%d events at %d/s, latency p50 %.1fms p99 %.1fms, driver late p99 %.1fms",
                    total, config.rate(), latency.p50Ms(), latency.p99Ms(), lateness.p99Ms()));
        }
        return report.finish();
    }
}
