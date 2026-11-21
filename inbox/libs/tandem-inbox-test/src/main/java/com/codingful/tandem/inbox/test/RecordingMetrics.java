package com.codingful.tandem.inbox.test;

import com.codingful.tandem.inbox.core.port.InboxMetrics;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An enabled {@link InboxMetrics} that keeps what it is told (LLD-test §2): counters per metric,
 * consumer, source and exception class; latencies as lists. Thread safe.
 */
public final class RecordingMetrics implements InboxMetrics {

    private final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();
    private final List<Duration> handleLatencies = new CopyOnWriteArrayList<>();
    private final List<Duration> endToEndLatencies = new CopyOnWriteArrayList<>();
    private final Map<String, Instant> stuck = new ConcurrentHashMap<>();
    private final List<String> stuckEvents = new CopyOnWriteArrayList<>();

    /** Creates an empty recorder. */
    public RecordingMetrics() {
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void applied(String consumer, String source) {
        increment("applied", consumer, source);
    }

    @Override
    public void duplicate(String consumer, String source) {
        increment("duplicate", consumer, source);
    }

    @Override
    public void orderViolation(String consumer, String source) {
        increment("orderViolation", consumer, source);
    }

    @Override
    public void handlerFailed(String consumer, String source, String exceptionClass) {
        increment("handlerFailed", consumer, source);
        counters.computeIfAbsent("handlerFailed/" + exceptionClass, k -> new AtomicLong()).incrementAndGet();
    }

    @Override
    public void unrecordedSkip(String consumer, String source) {
        increment("unrecordedSkip", consumer, source);
    }

    @Override
    public void stuck(String consumer, String stream, int partition, Instant since) {
        stuck.put(consumer + "/" + stream + "/" + partition, since);
        stuckEvents.add("stuck " + consumer + "/" + stream + "/" + partition);
    }

    @Override
    public void unstuck(String consumer, String stream, int partition) {
        stuck.remove(consumer + "/" + stream + "/" + partition);
        stuckEvents.add("unstuck " + consumer + "/" + stream + "/" + partition);
    }

    @Override
    public void skipped(String consumer, String source) {
        increment("skipped", consumer, source);
    }

    @Override
    public void handleLatency(String consumer, String source, Duration latency) {
        handleLatencies.add(latency);
    }

    @Override
    public void endToEndLatency(String consumer, String source, Duration latency) {
        endToEndLatencies.add(latency);
    }

    private void increment(String metric, String consumer, String source) {
        counters.computeIfAbsent(metric, k -> new AtomicLong()).incrementAndGet();
        counters.computeIfAbsent(metric + "/" + consumer + "/" + source, k -> new AtomicLong()).incrementAndGet();
    }

    private long count(String key) {
        AtomicLong counter = counters.get(key);
        return counter == null ? 0 : counter.get();
    }

    /** @return events applied, every consumer and source */
    public long applied() {
        return count("applied");
    }

    /** @return duplicates, every consumer and source */
    public long duplicates() {
        return count("duplicate");
    }

    /** @return ordering violations, every consumer and source */
    public long orderViolations() {
        return count("orderViolation");
    }

    /** @return failed attempts, every consumer, source and exception class */
    public long handlerFailures() {
        return count("handlerFailed");
    }

    /**
     * @param exceptionClass a fully qualified class name, or {@code none}
     * @return failed attempts with that exception class
     */
    public long handlerFailures(String exceptionClass) {
        return count("handlerFailed/" + exceptionClass);
    }

    /** @return unrecorded skips, every consumer and source */
    public long unrecordedSkips() {
        return count("unrecordedSkip");
    }

    /** @return events skipped by an operator, every consumer and source */
    public long skipped() {
        return count("skipped");
    }

    /**
     * @param metric   one of {@code applied}, {@code duplicate}, {@code orderViolation},
     *                 {@code handlerFailed}, {@code unrecordedSkip}, {@code skipped}
     * @param consumer the consumer name
     * @param source   the producer
     * @return the count for that consumer and source
     */
    public long count(String metric, String consumer, String source) {
        return count(metric + "/" + consumer + "/" + source);
    }

    /**
     * @return the partitions stuck now, as {@code consumer/stream/partition}, with the time their record
     *         first failed
     */
    public Map<String, Instant> stuck() {
        return Map.copyOf(stuck);
    }

    /** @return every {@code stuck} and {@code unstuck} call, as {@code "stuck consumer/stream/partition"}, in order */
    public List<String> stuckEvents() {
        return List.copyOf(stuckEvents);
    }

    /** @return the handle latencies recorded, in order */
    public List<Duration> handleLatencies() {
        return List.copyOf(handleLatencies);
    }

    /** @return the end to end latencies recorded, in order */
    public List<Duration> endToEndLatencies() {
        return List.copyOf(endToEndLatencies);
    }
}
