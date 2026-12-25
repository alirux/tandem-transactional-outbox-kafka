package com.codingful.tandem.benchmark;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.distribution.CountAtBucket;
import java.util.concurrent.TimeUnit;

/**
 * What a relay's own meters say, window by window: the figures an operator would alert on, read from the registry its
 * exporter publishes (LLD-benchmark §8.6). Counters and the latency histogram are cumulative, so each reading keeps
 * the previous one and reports the difference. Used by one thread.
 */
public final class RelayReadings {

    private static final double PERCENTILE = 0.95;

    private final MeterRegistry registry;
    private double publishedBefore;
    private double[] bucketsBefore = new double[0];
    private long latenciesBefore;

    public RelayReadings(MeterRegistry registry) {
        this.registry = registry;
    }

    /**
     * One window, as the relay reports it.
     *
     * @param latencySeconds      the 95th percentile of the publish latency, as the upper bound of its histogram
     *                            bucket; NaN when nothing was published, infinite above the histogram's ceiling
     * @param oldestSeconds       age of the oldest row waiting
     * @param cycleAgeSeconds     time since the slowest worker last completed a cycle
     * @param stoppedDestinations destinations the relay holds rows back for
     */
    public record Reading(double publishedPerSecond, double latencySeconds, double oldestSeconds,
                          double cycleAgeSeconds, int stoppedDestinations) {
    }

    /** What changed since the last reading, {@code seconds} ago; gauges as they are now. */
    public Reading next(double seconds) {
        double published = registry.get("tandem.outbox.published").counter().count();
        double rate = (published - publishedBefore) / seconds;
        publishedBefore = published;
        return new Reading(rate, latencySinceLast(), gauge("tandem.outbox.lag.age_seconds"),
                gauge("tandem.outbox.workers.cycle_age_seconds"), (int) gauge("tandem.outbox.destination.stopped"));
    }

    private double latencySinceLast() {
        var snapshot = registry.get("tandem.outbox.publish.latency").timer().takeSnapshot();
        CountAtBucket[] buckets = snapshot.histogramCounts();
        long latencies = snapshot.count() - latenciesBefore;
        latenciesBefore = snapshot.count();
        double result = latencies == 0 ? Double.NaN : Double.POSITIVE_INFINITY;
        double[] now = new double[buckets.length];
        for (int i = buckets.length - 1; i >= 0; i--) {
            now[i] = buckets[i].count();   // cumulative, as Prometheus has them
            double inWindow = now[i] - (i < bucketsBefore.length ? bucketsBefore[i] : 0);
            if (latencies > 0 && inWindow >= PERCENTILE * latencies) {
                result = buckets[i].bucket(TimeUnit.SECONDS);
            }
        }
        bucketsBefore = now;
        return result;
    }

    private double gauge(String name) {
        return registry.get(name).gauge().value();
    }
}
