package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Processors;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code I1}: the cost of the inbox in inline mode. One topic is filled and drained three times: the effect
 * alone ({@code baseline}), the effect behind {@code MarkInbox} on the plain form ({@code inline}), and the
 * same with the metrics, the MDC recorder and an OpenTelemetry span on ({@code inline-observed}), in this
 * order or, with {@code --reverse}, the reverse.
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
        Map<String, Drain.Result> drained = new LinkedHashMap<>();
        for (String variant : config.ordered(List.of("baseline", "inline", "inline-observed"))) {
            context.environment().resetBilling();
            String group = "bench-i1-" + variant;
            if (variant.equals("baseline")) {
                drained.put(variant, DrainSupport.drainAndVerify(context, report, variant, topic, group, sent,
                        Processors.baseline(context.environment().billing())));
            } else {
                try (Processors.Closeable processor = Processors.inbox(context.environment().billing(), group, false,
                        variant.equals("inline-observed"))) {
                    drained.put(variant, DrainSupport.drainAndVerify(context, report, variant, topic, group, sent,
                            processor));
                }
            }
        }
        Drain.Result baseline = drained.get("baseline");
        report.note("baseline " + DrainSupport.figure(baseline));
        for (String variant : List.of("inline", "inline-observed")) {
            Drain.Result result = drained.get(variant);
            report.rows(DrainSupport.overhead(variant, baseline, result));
            report.note(variant + " " + DrainSupport.figure(result) + " (throughput "
                    + String.format(java.util.Locale.ROOT, "%+.1f%%", DrainSupport.pct(
                    result.meter().throughput() - baseline.meter().throughput(), baseline.meter().throughput()))
                    + " against baseline)");
        }
        return report.finish();
    }
}
