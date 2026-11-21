package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.Drain;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Processors;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import java.util.List;

/** What the drain scenarios share: one drain of a filled topic, checked against the ledger. */
final class DrainSupport {

    private DrainSupport() {
    }

    /**
     * Drains the topic with a consumer under test and checks the outcome: the effects once, the counts of
     * the inbox equal to what was sent, no order violation.
     *
     * @param context   the run
     * @param report    the report of the scenario
     * @param variant   the variant, for the rows and the messages
     * @param topic     the filled topic
     * @param group     the Kafka group of the drain
     * @param sent      what was sent to the topic
     * @param processor the consumer under test
     * @return the result of the drain
     * @throws Exception when the drain cannot run
     */
    static Drain.Result drainAndVerify(ScenarioContext context, Report report, String variant, String topic,
                                       String group, EventSource.Sent sent, Processors.Processor processor)
            throws Exception {
        Drain.Result result = Drain.run(context.environment(), variant, topic, group, sent.records(),
                context.config().warmup(), processor);
        report.rows(result.rows());
        report.row(Row.of(variant, "applied", result.applied(), "events"));
        report.row(Row.of(variant, "duplicates", result.duplicates(), "events"));
        report.row(Row.of(variant, "order_violations", result.violations(), "events"));
        report.check(!result.timedOut(), variant + ": the drain did not finish in " + Drain.TIMEOUT);
        report.check(result.applied() == sent.distinct(),
                variant + ": " + result.applied() + " applied, " + sent.distinct() + " expected");
        report.check(result.duplicates() == sent.duplicates(),
                variant + ": " + result.duplicates() + " duplicates, " + sent.duplicates() + " sent");
        report.check(result.violations() == 0, variant + ": " + result.violations() + " order violations");
        new Ledger(context.environment().billing())
                .verify(report, variant, sent.distinct(), sent.amountSum(), result.meter().failures());
        return result;
    }

    /**
     * The overhead of a variant against the baseline of the same run: in percent, so that it travels
     * between hosts (docs/LLD-benchmark.md §7).
     *
     * @param variant  the variant
     * @param baseline the baseline's drain
     * @param result   the variant's drain
     * @return the rows
     */
    static List<Row> overhead(String variant, Drain.Result baseline, Drain.Result result) {
        double baseThroughput = baseline.meter().throughput();
        double throughput = result.meter().throughput();
        double p50 = baseline.latency().p50Ms();
        double p99 = baseline.latency().p99Ms();
        return List.of(
                Row.of(variant, "overhead.throughput_loss", pct(baseThroughput - throughput, baseThroughput), "%"),
                Row.of(variant, "overhead.service_time.p50", pct(result.latency().p50Ms() - p50, p50), "%"),
                Row.of(variant, "overhead.service_time.p99", pct(result.latency().p99Ms() - p99, p99), "%"));
    }

    static double pct(double difference, double base) {
        return base == 0 ? 0 : difference / base * 100.0;
    }

    /**
     * @param result a drain
     * @return a figure for the summary line
     */
    static String figure(Drain.Result result) {
        return String.format(java.util.Locale.ROOT, "%.0f/s p50 %.2fms p99 %.2fms", result.meter().throughput(),
                result.latency().p50Ms(), result.latency().p99Ms());
    }
}
