package com.codingful.tandem.inbox.micrometer;

import com.codingful.tandem.inbox.core.port.InboxMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The {@link InboxMetrics} on a Micrometer {@link MeterRegistry} (HLD-observability §1,
 * LLD-observability §3). Every meter is tagged with the consumer name and {@code ce_source}, never with
 * the aggregate; the stuck gauge, per partition, with the consumer, the stream and the partition.
 *
 * <pre>{@code
 * Inbox inbox = MarkInbox.builder("billing", store, transactions)
 *         .metrics(new MicrometerInboxMetrics(meterRegistry))
 *         .build();
 * }</pre>
 *
 * <p>The latencies are histograms that publish their buckets, so a percentile across instances is
 * computed by the time series database. Thread safe; one instance per registry.
 */
public final class MicrometerInboxMetrics implements InboxMetrics {

    /** Events applied. */
    public static final String APPLIED = "tandem.inbox.applied";
    /** Events discarded by the mark as a redelivery or a republish. */
    public static final String DUPLICATES = "tandem.inbox.duplicates";
    /** Probable ordering violations. Critical. */
    public static final String ORDER_VIOLATIONS = "tandem.inbox.order_violation.count";
    /** Failed attempts, tagged with the exception class. */
    public static final String HANDLER_FAILURES = "tandem.inbox.handler.failures";
    /** Failed records passed over without the recorded skip. Critical. */
    public static final String UNRECORDED_SKIPS = "tandem.inbox.unrecorded_skip.count";
    /** Events skipped by an operator. */
    public static final String SKIPPED = "tandem.inbox.skipped";
    /** Per partition, seconds since the record it is retrying first failed; 0 when not stuck. Critical. */
    public static final String STUCK_AGE = "tandem.inbox.stuck.age_seconds";
    /** The transaction of one event: mark, handler, commit. */
    public static final String HANDLE_LATENCY = "tandem.inbox.handle.latency";
    /** From the event's {@code ce_time} to the commit, across two clocks. */
    public static final String END_TO_END_LATENCY = "tandem.inbox.end_to_end.latency";

    /** The highest bucket of {@link #HANDLE_LATENCY}. */
    static final Duration MAX_HANDLE_LATENCY = Duration.ofMinutes(1);
    /** The highest bucket of {@link #END_TO_END_LATENCY}. */
    static final Duration MAX_END_TO_END_LATENCY = Duration.ofHours(1);

    private static final long NOT_STUCK = 0;

    private final MeterRegistry registry;
    private final Clock clock;
    private final Map<Tags, Counter> applied = new ConcurrentHashMap<>();
    private final Map<Tags, Counter> duplicates = new ConcurrentHashMap<>();
    private final Map<Tags, Counter> orderViolations = new ConcurrentHashMap<>();
    private final Map<Tags, Counter> failures = new ConcurrentHashMap<>();
    private final Map<Tags, Counter> unrecordedSkips = new ConcurrentHashMap<>();
    private final Map<Tags, Counter> skipped = new ConcurrentHashMap<>();
    private final Map<Tags, Timer> handleLatency = new ConcurrentHashMap<>();
    private final Map<Tags, Timer> endToEndLatency = new ConcurrentHashMap<>();
    /** Per partition, the epoch millisecond its record first failed, or {@link #NOT_STUCK}. */
    private final Map<Tags, AtomicLong> stuckSince = new ConcurrentHashMap<>();

    /**
     * @param registry the application's registry
     * @throws NullPointerException when {@code registry} is {@code null}
     */
    public MicrometerInboxMetrics(MeterRegistry registry) {
        this(registry, Clock.systemUTC());
    }

    MicrometerInboxMetrics(MeterRegistry registry, Clock clock) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public void applied(String consumer, String source) {
        counter(applied, APPLIED, tags(consumer, source)).increment();
    }

    @Override
    public void duplicate(String consumer, String source) {
        counter(duplicates, DUPLICATES, tags(consumer, source)).increment();
    }

    @Override
    public void orderViolation(String consumer, String source) {
        counter(orderViolations, ORDER_VIOLATIONS, tags(consumer, source)).increment();
    }

    @Override
    public void handlerFailed(String consumer, String source, String exceptionClass) {
        counter(failures, HANDLER_FAILURES, tags(consumer, source).and("exception", exceptionClass)).increment();
    }

    @Override
    public void unrecordedSkip(String consumer, String source) {
        counter(unrecordedSkips, UNRECORDED_SKIPS, tags(consumer, source)).increment();
    }

    @Override
    public void skipped(String consumer, String source) {
        counter(skipped, SKIPPED, tags(consumer, source)).increment();
    }

    @Override
    public void stuck(String consumer, String stream, int partition, Instant since) {
        gauge(consumer, stream, partition).set(since.toEpochMilli());
    }

    @Override
    public void unstuck(String consumer, String stream, int partition) {
        gauge(consumer, stream, partition).set(NOT_STUCK);
    }

    @Override
    public void handleLatency(String consumer, String source, Duration latency) {
        timer(handleLatency, HANDLE_LATENCY, MAX_HANDLE_LATENCY, tags(consumer, source)).record(latency);
    }

    @Override
    public void endToEndLatency(String consumer, String source, Duration latency) {
        // ce_time comes from another clock: a negative difference is skew, recorded as zero.
        timer(endToEndLatency, END_TO_END_LATENCY, MAX_END_TO_END_LATENCY, tags(consumer, source))
                .record(latency.isNegative() ? Duration.ZERO : latency);
    }

    private static Tags tags(String consumer, String source) {
        return Tags.of("consumer", consumer, "source", source);
    }

    private Counter counter(Map<Tags, Counter> counters, String name, Tags tags) {
        return counters.computeIfAbsent(tags, t -> Counter.builder(name).tags(t).register(registry));
    }

    private Timer timer(Map<Tags, Timer> timers, String name, Duration max, Tags tags) {
        return timers.computeIfAbsent(tags, t -> Timer.builder(name).tags(t)
                .publishPercentileHistogram(true)
                .maximumExpectedValue(max)
                .register(registry));
    }

    /** The state of the partition's gauge, registered on first use; the adapter keeps it alive. */
    private AtomicLong gauge(String consumer, String stream, int partition) {
        Tags tags = Tags.of("consumer", consumer, "stream", stream, "partition", Integer.toString(partition));
        return stuckSince.computeIfAbsent(tags, t -> {
            AtomicLong since = new AtomicLong(NOT_STUCK);
            Gauge.builder(STUCK_AGE, since, this::ageSeconds).tags(t).baseUnit("seconds").register(registry);
            return since;
        });
    }

    private double ageSeconds(AtomicLong since) {
        long millis = since.get();
        return millis == NOT_STUCK ? 0 : Math.max(0, clock.millis() - millis) / 1000d;
    }
}
