package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.Database;
import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Processors;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;

/**
 * {@code I3}: the cost of discarding. A topic with 0%, 10% and 100% duplicates (an event written again
 * straight after itself, as a relay failover republishes), drained with the plain and with the guarded
 * form of the conditional write. At 100%, a second consumer group then reads the whole topic again: every
 * record is a redelivery, discarded, and none is an order violation.
 */
public final class I3Duplicates implements Scenario {

    @Override
    public String id() {
        return "I3";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        for (int percent : new int[] {0, 10, 100}) {
            String topic = context.newTopic(id(), "dup" + percent);
            EventSource.Sent sent;
            try (EventSource source = new EventSource(context.environment().bootstrapServers())) {
                sent = source.fill(topic, "i3-" + percent, config.drainRecords(), config.drainAggregates(), percent);
            }
            for (boolean guarded : config.ordered(forms(context))) {
                String variant = "dup" + percent + (guarded ? "-guarded" : "-plain");
                context.environment().resetBilling();
                try (Processors.Closeable processor = Processors.inbox(context.environment().billing(),
                        "bench-i3-" + variant, guarded, false)) {
                    Drain.Result result = DrainSupport.drainAndVerify(context, report, variant, topic,
                            "bench-i3-" + variant, sent, processor);
                    report.note(variant + " " + DrainSupport.figure(result));
                    if (percent == 100) {
                        reread(context, report, variant, topic, sent, processor);
                    }
                }
            }
        }
        return report.finish();
    }

    /** MySQL has one form of the write: the guarded one is PostgreSQL's. */
    private static java.util.List<Boolean> forms(ScenarioContext context) {
        return context.environment().database() == Database.MYSQL ? java.util.List.of(false)
                : java.util.List.of(false, true);
    }

    /** A second consumer group reads the topic from the start: every record is discarded. */
    private static void reread(ScenarioContext context, Report report, String variant, String topic,
                               EventSource.Sent sent, Processors.Processor processor) throws Exception {
        String name = variant + "-reread";
        Drain.Result result = Drain.run(context.environment(), name, topic, "bench-i3-reread-" + variant,
                sent.records(), context.config().warmup(), processor);
        report.rows(result.rows());
        report.row(Row.of(name, "duplicates", result.duplicates(), "events"));
        report.row(Row.of(name, "order_violations", result.violations(), "events"));
        report.check(!result.timedOut(), name + ": the re read did not finish");
        report.check(result.applied() == 0, name + ": " + result.applied() + " applied on a re read");
        report.check(result.duplicates() == sent.records(),
                name + ": " + result.duplicates() + " duplicates, " + sent.records() + " records read");
        report.check(result.violations() == 0, name + ": order_violation.count is " + result.violations()
                + " on a full re read");
        Ledger ledger = new Ledger(context.environment().billing());
        report.check(ledger.effects() == sent.distinct() && ledger.balance() == sent.amountSum(),
                name + ": the ledger changed on a re read");
        report.note(name + " " + DrainSupport.figure(result));
    }
}
