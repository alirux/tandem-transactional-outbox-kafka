package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.ConsumerGroup;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.PacedWriters;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.time.Duration;
import org.testcontainers.DockerClientFactory;

/**
 * {@code E2}: the same paced load through three faults, one after the other: the relay stopped without
 * releasing anything and a second one started (a failover that republishes what was in flight); a consumer
 * killed after a commit and before its offset; the broker paused with {@code docker pause}. At the end the
 * effects counted equal the events written, each once; what came back is discarded as a duplicate.
 */
public final class E2Faults implements Scenario {

    @Override
    public String id() {
        return "E2";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        long phase = config.smoke() ? 3 : Math.max(5, config.duration() / 4);
        long pause = config.smoke() ? 3 : 10;
        try (Chain chain = Chain.open(context, id(), null, null)) {
            long total = (long) config.rate() * (4 * phase + pause);
            PacedWriters writers = chain.writers("e2", config.rate(), total);
            writers.start();

            Thread.sleep(Duration.ofSeconds(phase).toMillis());
            chain.failover();
            report.row(Row.of("faults", "fault.relay_failover", 1, "count"));

            Thread.sleep(Duration.ofSeconds(phase).toMillis());
            chain.group().crashOne(ConsumerGroup.Crash.AFTER_COMMIT);
            report.row(Row.of("faults", "fault.consumer_crash", 1, "count"));

            Thread.sleep(Duration.ofSeconds(phase).toMillis());
            String broker = context.environment().kafkaContainerId();
            DockerClientFactory.instance().client().pauseContainerCmd(broker).exec();
            try {
                Thread.sleep(Duration.ofSeconds(pause).toMillis());
            } finally {
                DockerClientFactory.instance().client().unpauseContainerCmd(broker).exec();
            }
            report.row(Row.of("faults", "fault.broker_pause", pause, "s"));

            PacedWriters.Result written = writers.await();
            Duration catchUp = Ledger.CATCH_UP.plus(Duration.ofSeconds(30));
            long applied = chain.awaitApplied(written.written(), catchUp);
            report.check(applied > 0, "faults: " + chain.metrics().applied() + " applied of " + written.written()
                    + " written after " + catchUp);
            Ledger ledger = chain.ledger();
            ledger.awaitEffects(written.written(), Duration.ofSeconds(5));
            ConsumerGroup.Counts counts = chain.group().counts();
            ledger.verify(report, "faults", written.written(), written.amount(), counts.failures.sum());
            report.check(written.failed() == 0, "faults: " + written.failed() + " writes failed");
            report.check(chain.metrics().applied() == written.written(), "faults: the metrics count "
                    + chain.metrics().applied() + " applied, " + written.written() + " written");
            report.row(Row.of("faults", "events.written", written.written(), "events"));
            report.row(Row.of("faults", "effects", ledger.effects(), "events"));
            report.row(Row.of("faults", "duplicates", chain.metrics().duplicates(), "events"));
            report.row(Row.of("faults", "order_violations", chain.metrics().orderViolations(), "events"));
            report.row(Row.of("faults", "consumer_crashes", counts.crashes.sum(), "crashes"));
            report.note(written.written() + " events written, " + ledger.effects() + " effects, "
                    + chain.metrics().duplicates() + " duplicates discarded, " + chain.metrics().orderViolations()
                    + " order violations");
        }
        return report.finish();
    }
}
