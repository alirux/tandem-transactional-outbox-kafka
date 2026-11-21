package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Processors;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;

/**
 * {@code I1}: the cost of the inbox in inline mode. One topic is filled and drained three times: the effect
 * alone ({@code baseline}), the effect behind {@code MarkInbox} on the plain form ({@code inline}), and the
 * same with the metrics, the MDC recorder and an OpenTelemetry span on ({@code inline-observed}).
 */
public final class I1Overhead implements Scenario {

    @Override
    public String id() {
        return "I1";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        String topic = context.newTopic(id(), "");
        EventSource.Sent sent;
        try (EventSource source = new EventSource(context.environment().bootstrapServers())) {
            sent = source.fill(topic, "i1", config.drainRecords(), config.drainAggregates(), 0);
        }
        context.environment().resetBilling();
        Drain.Result baseline = DrainSupport.drainAndVerify(context, report, "baseline", topic, "bench-i1-baseline",
                sent, Processors.baseline(context.environment().billing()));
        report.note("baseline " + DrainSupport.figure(baseline));
        for (boolean observed : new boolean[] {false, true}) {
            String variant = observed ? "inline-observed" : "inline";
            context.environment().resetBilling();
            try (Processors.Closeable processor = Processors.inbox(context.environment().billing(),
                    "bench-i1-" + variant, false, observed)) {
                Drain.Result result = DrainSupport.drainAndVerify(context, report, variant, topic,
                        "bench-i1-" + variant, sent, processor);
                report.rows(DrainSupport.overhead(variant, baseline, result));
                report.note(variant + " " + DrainSupport.figure(result) + " (throughput "
                        + String.format(java.util.Locale.ROOT, "%+.1f%%", DrainSupport.pct(
                        result.meter().throughput() - baseline.meter().throughput(), baseline.meter().throughput()))
                        + " against baseline)");
            }
        }
        return report.finish();
    }
}
