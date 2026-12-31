package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.CpuUsage;
import com.codingful.tandem.inbox.benchmark.E1Probe;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Latency;
import com.codingful.tandem.inbox.benchmark.PacedWriters;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.time.Duration;
import java.util.Locale;

/**
 * {@code E1}: steady load through the whole chain. Tandem writes (outbox, {@code lockedWrite()}) at a fixed
 * rate, an open model; Tandem's relay publishes; the consumers apply with {@code MarkInbox}. The latency is
 * measured from the intended time of the write to the commit on the consumer, so a late write counts its
 * delay (no coordinated omission); the warm up is discarded. The outbox is analyzed early in the warm up, as
 * an outbox in production has its statistics ({@link com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment#analyzeOrders()}).
 */
public final class E1Latency implements Scenario {

    @Override
    public String id() {
        return "E1";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        Latency latency = new Latency();
        Latency fromPublish = new Latency();
        E1Probe probe = null;
        try (Chain chain = Chain.open(context, id(), null, latency)) {
            chain.group().recordFromPublish(fromPublish);
            if (config.probe()) {
                probe = new E1Probe(context.environment(), context.out(), chain.metrics()::applied);
                chain.group().tap(probe);
                probe.start();
            }
            long total = (long) config.rate() * (config.warmup() + config.duration());
            PacedWriters writers = chain.writers("e1", config.rate(), total);
            context.environment().timeline().variant("paced", chain.metrics()::applied);
            writers.start();
            // The outbox holds rows a few seconds into the warm up: its statistics, then the rest of it.
            long warmup = Duration.ofSeconds(config.warmup()).toMillis();
            long analyzeAt = Math.min(3_000, warmup / 2);
            Thread.sleep(analyzeAt);
            context.environment().analyzeOrders();
            Thread.sleep(warmup - analyzeAt);
            latency.discard();
            fromPublish.discard();
            // The CPU of the measured window: the load driver, the relay and the consumers are all in this JVM.
            CpuUsage.Mark from = context.environment().mark(chain.metrics().applied());
            PacedWriters.Result written = writers.await();
            report.rows(context.environment().window(from, context.environment().mark(chain.metrics().applied()))
                    .rows("paced", context.environment().database()));
            long applied = chain.awaitApplied(written.written(), Ledger.CATCH_UP);
            report.check(applied > 0, "the consumers did not apply " + written.written() + " events in "
                    + Ledger.CATCH_UP + ": " + chain.metrics().applied() + " applied");
            double seconds = ((applied > 0 ? applied : System.nanoTime()) - writers.startNanos()) / 1e9;
            Ledger ledger = chain.ledger();
            ledger.awaitEffects(written.written(), Duration.ofSeconds(5));
            ledger.verify(report, "paced", written.written(), written.amount(), chain.group().counts().failures.sum());
            report.check(written.failed() == 0, "paced: " + written.failed() + " writes failed");
            report.check(chain.metrics().orderViolations() == 0, "paced: " + chain.metrics().orderViolations()
                    + " order violations with lockedWrite()");
            report.check(chain.metrics().duplicates() == 0, "paced: " + chain.metrics().duplicates()
                    + " duplicates without a fault");
            report.row(Row.of("paced", "rate.target", config.rate(), "events/s"));
            report.row(Row.of("paced", "events.written", written.written(), "events"));
            report.row(Row.of("paced", "throughput.chain", written.written() / seconds, "events/s"));
            report.rows(latency.rows("paced", "latency"));
            report.rows(fromPublish.rows("paced", "latency.from_publish"));
            report.note(String.format(Locale.ROOT, "%d events at %d/s, latency p50 %.1fms p99 %.1fms p99.9 %.1fms, chain %.0f/s;"
                            + " from the relay's publish p50 %.1fms p99 %.1fms",
                    written.written(), config.rate(), latency.p50Ms(), latency.p99Ms(),
                    latency.histogram().getValueAtPercentile(99.9) / 1e6, written.written() / seconds,
                    fromPublish.p50Ms(), fromPublish.p99Ms()));
        } finally {
            if (probe != null) {
                probe.close();
            }
        }
        return report.finish();
    }
}
