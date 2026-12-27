package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.core.port.TandemMetrics;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Relay engine configuration with the basic-round defaults (LLD-jdbc §6). Immutable; built via
 * {@link #builder()} or {@link #defaults()}.
 *
 * <p>{@code deliveryTimeoutMs} is a <b>fallback</b> for the hard invariant
 * {@code rowLease > delivery.timeout.ms} enforced at startup (§3.5) — the relay itself has no Kafka
 * dependency. When the wired dispatcher reports its own effective timeout (the Kafka dispatcher does,
 * via {@link com.codingful.tandem.core.port.OutboxDispatcher#deliveryTimeoutMillis()}), the relay
 * validates against <b>that</b> authoritative value instead, so this field only matters for a
 * dispatcher that does not report one.
 */
public final class RelayConfig {

    /** Metric/log identifier for the row-lease invariant (LLD-jdbc §3.5). */
    public static final String CHECK_ROW_LEASE = "row_lease_not_above_delivery_timeout";

    /** Upper bound for {@code bucketCount}: the {@code tandem_outbox.bucket} column is {@code SMALLINT}. */
    public static final int MAX_BUCKET_COUNT = 32_767;

    private final int bucketCount;
    private final Coordination coordination;
    private final String instanceId;
    private final Duration bucketLease;
    private final int workersPerInstance;
    private final Duration pollInterval;
    private final Duration pollIntervalFloor;
    private final double pollBackoffFactor;
    private final int batchSize;
    private final int maxRowsPerAggregate;
    private final Duration rowLease;
    private final int maxAttempts;
    private final int discardGuardLimit;
    private final Duration discardGuardWindow;
    private final Duration retention;
    private final int cleanupBatchSize;
    private final Duration reclaimInterval;
    private final Duration cleanupInterval;
    private final Duration metricsInterval;
    private final long deliveryTimeoutMs;
    private final boolean deliveryTimeoutSet;
    private final long logEveryRows;
    private final boolean orderViolationDetection;

    private RelayConfig(Builder b) {
        if (b.coordination == Coordination.LEASE && b.bucketLease.compareTo(b.reclaimInterval) <= 0) {
            // The heartbeat renews ownership every reclaimInterval: a lease that does not outlast it expires
            // before it is renewed, and the instance's buckets go uncovered without a word (§3.2).
            throw new IllegalArgumentException("bucketLease must be longer than reclaimInterval under LEASE"
                    + " coordination bucketLeaseMs:" + b.bucketLease.toMillis()
                    + ", reclaimIntervalMs:" + b.reclaimInterval.toMillis());
        }
        this.bucketCount = b.bucketCount;
        this.coordination = b.coordination;
        this.instanceId = b.instanceId != null ? b.instanceId : deriveInstanceId();
        this.bucketLease = b.bucketLease;
        this.workersPerInstance = b.workersPerInstance;
        this.pollInterval = b.pollInterval;
        this.pollIntervalFloor = b.pollIntervalFloor;
        this.pollBackoffFactor = b.pollBackoffFactor;
        this.batchSize = b.batchSize;
        this.maxRowsPerAggregate = b.maxRowsPerAggregate;
        this.rowLease = b.rowLease;
        this.maxAttempts = b.maxAttempts;
        this.discardGuardLimit = b.discardGuardLimit;
        this.discardGuardWindow = b.discardGuardWindow;
        this.retention = b.retention;
        this.cleanupBatchSize = b.cleanupBatchSize;
        this.reclaimInterval = b.reclaimInterval;
        this.cleanupInterval = b.cleanupInterval;
        this.metricsInterval = b.metricsInterval;
        this.deliveryTimeoutMs = b.deliveryTimeoutMs;
        this.deliveryTimeoutSet = b.deliveryTimeoutSet;
        this.logEveryRows = b.logEveryRows;
        this.orderViolationDetection = b.orderViolationDetection;
    }

    public int bucketCount() {
        return bucketCount;
    }

    /** How concurrent relay instances share buckets — {@code SINGLE} (default) or {@code LEASE} (§3.2). */
    public Coordination coordination() {
        return coordination;
    }

    /**
     * This instance's unique identity, used as the {@code tandem_bucket_lease.owner} under
     * {@link Coordination#LEASE}. Never null — a stable {@code host-pid-<rand>} is derived when unset.
     */
    public String instanceId() {
        return instanceId;
    }

    /**
     * The bucket-ownership lease held under {@link Coordination#LEASE}, renewed each
     * {@link #reclaimInterval()}. <b>Independent</b> of {@link #rowLease()} (the per-row IN_FLIGHT lease).
     */
    public Duration bucketLease() {
        return bucketLease;
    }

    public int workersPerInstance() {
        return workersPerInstance;
    }

    /**
     * The <b>ceiling</b> on the idle backoff, and so on discovery latency: a worker that has found
     * nothing for a while waits no longer than this between claims (§3.1).
     */
    public Duration pollInterval() {
        return pollInterval;
    }

    /**
     * The idle backoff a worker starts from after a claim that returned rows, before it ramps towards
     * {@link #pollInterval()} (§3.1). Capped to {@code pollInterval} when configured above it.
     */
    public Duration pollIntervalFloor() {
        return pollIntervalFloor;
    }

    /** Factor by which the idle backoff grows on each consecutive empty claim (§3.1). */
    public double pollBackoffFactor() {
        return pollBackoffFactor;
    }

    public int batchSize() {
        return batchSize;
    }

    /** @since 1.1 */
    public int maxRowsPerAggregate() {
        return maxRowsPerAggregate;
    }

    public Duration rowLease() {
        return rowLease;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    /**
     * How many events a {@link FailureHandler} may have discarded in one {@link #discardGuardWindow()}.
     *
     * @since 1.1
     */
    public int discardGuardLimit() {
        return discardGuardLimit;
    }

    /** @since 1.1 */
    public Duration discardGuardWindow() {
        return discardGuardWindow;
    }

    public Duration retention() {
        return retention;
    }

    public int cleanupBatchSize() {
        return cleanupBatchSize;
    }

    public Duration reclaimInterval() {
        return reclaimInterval;
    }

    public Duration cleanupInterval() {
        return cleanupInterval;
    }

    public Duration metricsInterval() {
        return metricsInterval;
    }

    public long deliveryTimeoutMs() {
        return deliveryTimeoutMs;
    }

    /**
     * Whether {@link #deliveryTimeoutMs()} was set by the caller rather than left at its default. Only a
     * value somebody chose can be "overridden" by the dispatcher's own, which is what the relay warns
     * about at startup; the untouched default differing from it is the ordinary case.
     */
    boolean deliveryTimeoutSet() {
        return deliveryTimeoutSet;
    }

    public long logEveryRows() {
        return logEveryRows;
    }

    /** Whether the relay watches for a write-side ordering violation as it publishes (§3.9). Default {@code true}. */
    public boolean orderViolationDetection() {
        return orderViolationDetection;
    }

    /** The §6 defaults. */
    public static RelayConfig defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Enforce the hard invariant against this config's own {@link #deliveryTimeoutMs()} — the fallback
     * when the dispatcher does not report its effective timeout. Prefer
     * {@link #checkRowLeaseSafe(long, TandemMetrics, Logger)} from the relay, which passes the
     * dispatcher's authoritative value.
     */
    public void checkRowLeaseSafe(TandemMetrics metrics, Logger logger) {
        checkRowLeaseSafe(deliveryTimeoutMs, metrics, logger);
    }

    /**
     * Enforce the hard invariant {@code rowLease > effectiveDeliveryTimeoutMs} (LLD-jdbc §3.5) against
     * the <b>effective</b> delivery timeout — the value the dispatcher actually enforces
     * ({@link com.codingful.tandem.core.port.OutboxDispatcher#deliveryTimeoutMillis()}), so the check
     * cannot pass against a stale configured default while the real producer is unsafe. Records the
     * {@code config.invalid} metric (best-effort, before the throw), logs one ERROR line with the
     * canonical message and structured fields, then throws {@link TandemConfigurationException} with
     * that same message. Called once at relay startup.
     *
     * @param effectiveDeliveryTimeoutMs the delivery timeout to validate against, in milliseconds
     */
    public void checkRowLeaseSafe(long effectiveDeliveryTimeoutMs, TandemMetrics metrics, Logger logger) {
        long rowLeaseMs = rowLease.toMillis();
        if (rowLeaseMs > effectiveDeliveryTimeoutMs) {
            return;
        }
        long recommendedMinRowLeaseMs = 2 * effectiveDeliveryTimeoutMs;
        String message = rowLeaseInvariantMessage(rowLeaseMs, effectiveDeliveryTimeoutMs, recommendedMinRowLeaseMs);
        metrics.recordConfigInvalid(CHECK_ROW_LEASE);   // best-effort, before aborting
        logger.log(Level.ERROR, message
                + " rowLeaseMs:" + rowLeaseMs
                + ", deliveryTimeoutMs:" + effectiveDeliveryTimeoutMs
                + ", recommendedMinRowLeaseMs:" + recommendedMinRowLeaseMs);
        throw new TandemConfigurationException(message);
    }

    /** The single canonical message reused verbatim by the exception and the log (LLD-jdbc §3.5). */
    static String rowLeaseInvariantMessage(long rowLeaseMs, long deliveryTimeoutMs, long recommendedMinRowLeaseMs) {
        return "Unsafe relay config: rowLease (=" + rowLeaseMs + " ms) must be > Kafka producer "
                + "delivery.timeout.ms (=" + deliveryTimeoutMs + " ms). When rowLease <= delivery.timeout.ms, "
                + "a row's lease can expire while its publish is still in progress, so lease-reclaim resets it "
                + "to PENDING and another worker re-publishes it -> duplicate events. Required: rowLease > "
                + "delivery.timeout.ms (recommended rowLease >= 2 x delivery.timeout.ms = "
                + recommendedMinRowLeaseMs + " ms). Fix: raise `tandem.relay.row-lease` above "
                + "delivery.timeout.ms, or lower the producer `delivery.timeout.ms` below rowLease.";
    }

    /**
     * A stable, unique-enough default lease owner: {@code tandem-<host>-<pid>-<rand>}, capped to the
     * {@code tandem_bucket_lease.owner} length (64). Stable for the process lifetime; operators may
     * override via {@link Builder#instanceId(String)} for stability across restarts.
     */
    static String deriveInstanceId() {
        String host = System.getenv().getOrDefault("HOSTNAME",
                System.getenv().getOrDefault("COMPUTERNAME", "host"));
        if (host.length() > 30) {
            host = host.substring(0, 30);
        }
        long pid = ProcessHandle.current().pid();
        String rand = Integer.toHexString(ThreadLocalRandom.current().nextInt() & 0xffff);
        String id = "tandem-" + host + "-" + pid + "-" + rand;
        return id.length() > 64 ? id.substring(0, 64) : id;
    }

    /** Validates a bucket count against the schema bound: {@code 0 < bucketCount <= MAX_BUCKET_COUNT}. */
    static int boundedBucketCount(int bucketCount) {
        if (bucketCount <= 0) {
            throw new IllegalArgumentException("bucketCount must be positive");
        }
        if (bucketCount > MAX_BUCKET_COUNT) {
            throw new IllegalArgumentException("bucketCount exceeds the tandem_outbox.bucket SMALLINT bound ("
                    + MAX_BUCKET_COUNT + "): " + bucketCount);
        }
        return bucketCount;
    }

    public static final class Builder {
        private int bucketCount = 256;
        private Coordination coordination = Coordination.SINGLE;
        private String instanceId = null;   // derived at build() when unset
        private Duration bucketLease = Duration.ofSeconds(30);
        private int workersPerInstance = 4;
        private Duration pollInterval = Duration.ofMillis(100);
        private Duration pollIntervalFloor = Duration.ofMillis(10);
        private double pollBackoffFactor = 2.0;
        private int batchSize = 100;
        private int maxRowsPerAggregate = 16;
        private Duration rowLease = Duration.ofSeconds(60);
        private int maxAttempts = 10;
        private int discardGuardLimit = 10;
        private Duration discardGuardWindow = Duration.ofMinutes(1);
        private Duration retention = Duration.ofDays(14);
        private int cleanupBatchSize = 1000;
        private Duration reclaimInterval = Duration.ofSeconds(5);
        private Duration cleanupInterval = Duration.ofMinutes(15);
        private Duration metricsInterval = Duration.ofSeconds(10);
        private long deliveryTimeoutMs = 30_000;   // Kafka producer default (LLD-kafka §1)
        private boolean deliveryTimeoutSet;
        private long logEveryRows = 10_000;
        private boolean orderViolationDetection = true;

        private Builder() {
        }

        /**
         * Must never change after first deployment — it is baked into every outbox row's bucket.
         * At most {@link #MAX_BUCKET_COUNT} (the {@code bucket SMALLINT} column). Default 256.
         */
        public Builder bucketCount(int bucketCount) {
            this.bucketCount = boundedBucketCount(bucketCount);
            return this;
        }

        /**
         * How concurrent relay instances share buckets. {@code SINGLE} (default) = one instance owns all
         * buckets, no table; {@code LEASE} = lease-partitioned for any number of instances (§3.2). Must be
         * declared statically — running more than one instance under {@code SINGLE} wastes DB work.
         * {@code LEASE} also needs the pool's bucket source ({@code WorkerPool.Builder#bucketSource}),
         * without which {@code WorkerPool#start()} refuses to run.
         */
        public Builder coordination(Coordination coordination) {
            this.coordination = Objects.requireNonNull(coordination, "coordination");
            return this;
        }

        /**
         * This instance's unique {@code LEASE} owner id (≤ 64 chars). When unset, a stable
         * {@code host-pid-<rand>} is derived. Ignored under {@code SINGLE}.
         */
        public Builder instanceId(String instanceId) {
            if (instanceId != null) {
                if (instanceId.isBlank()) {
                    throw new IllegalArgumentException("instanceId must not be blank");
                }
                if (instanceId.length() > 64) {
                    throw new IllegalArgumentException("instanceId exceeds the tandem_bucket_lease.owner length (64)");
                }
            }
            this.instanceId = instanceId;
            return this;
        }

        /**
         * The bucket-ownership lease held under {@code LEASE}, renewed each {@code reclaimInterval}, so it
         * must be longer than that ({@link #build()} refuses it otherwise). Independent of {@code rowLease}.
         * Default 30s.
         */
        public Builder bucketLease(Duration bucketLease) {
            this.bucketLease = Objects.requireNonNull(bucketLease, "bucketLease");
            return this;
        }

        /** Worker threads in this instance's pool. Default 4, whatever the host's CPU count. */
        public Builder workersPerInstance(int workersPerInstance) {
            this.workersPerInstance = positive(workersPerInstance, "workersPerInstance");
            return this;
        }

        /**
         * <b>Ceiling</b> of the idle backoff between claim attempts when nothing was claimed, applied
         * with ±20% jitter so concurrent workers do not poll in lockstep. A worker starts from
         * {@link #pollIntervalFloor} after each productive claim and grows towards this value while it
         * keeps finding nothing, so this is what bounds both discovery latency and the idle query load
         * (§3.1). Also the first delay after a failed cycle, from which the relay backs off
         * exponentially up to {@link #reclaimInterval}. Default 100ms.
         *
         * @throws IllegalArgumentException if not positive: a zero wait would make an idle relay
         *     query the outbox without pause
         */
        public Builder pollInterval(Duration pollInterval) {
            Objects.requireNonNull(pollInterval, "pollInterval");
            if (pollInterval.isNegative() || pollInterval.isZero()) {
                throw new IllegalArgumentException("pollInterval must be positive");
            }
            this.pollInterval = pollInterval;
            return this;
        }

        /**
         * Where the idle backoff restarts after a claim that returned rows, before it ramps back
         * towards {@link #pollInterval} (§3.1). This is what a row waits when its bucket is under a
         * live stream, so it sets the latency of the common case; {@code pollInterval} only bounds the
         * first row arriving after a genuinely quiet stretch. Capped to {@code pollInterval} when
         * configured above it, and setting the two equal restores a fixed poll interval. Default 10ms,
         * around the relay's own service time, below which faster polling buys nothing.
         *
         * @throws IllegalArgumentException if not positive
         */
        public Builder pollIntervalFloor(Duration pollIntervalFloor) {
            Objects.requireNonNull(pollIntervalFloor, "pollIntervalFloor");
            if (pollIntervalFloor.isNegative() || pollIntervalFloor.isZero()) {
                throw new IllegalArgumentException("pollIntervalFloor must be positive");
            }
            this.pollIntervalFloor = pollIntervalFloor;
            return this;
        }

        /**
         * How fast the idle backoff climbs from {@link #pollIntervalFloor} to {@link #pollInterval},
         * one step per consecutive empty claim. Default 2.0 (doubling), which reaches a 100ms ceiling
         * from a 10ms floor in four steps; a smaller factor trades a slower climb for more queries in
         * the pauses of a bursty stream.
         *
         * @throws IllegalArgumentException if not greater than 1
         */
        public Builder pollBackoffFactor(double pollBackoffFactor) {
            if (!(pollBackoffFactor > 1.0) || Double.isInfinite(pollBackoffFactor)) {
                throw new IllegalArgumentException("pollBackoffFactor must be greater than 1");
            }
            this.pollBackoffFactor = pollBackoffFactor;
            return this;
        }

        /** Max rows claimed per poll. Default 100. */
        public Builder batchSize(int batchSize) {
            this.batchSize = positive(batchSize, "batchSize");
            return this;
        }

        /**
         * Up to how many consecutive rows of one aggregate a claim takes, head included, sent one after
         * another; {@link #batchSize} stays the claim's overall cap, filled every head first. Default 16, at
         * least 1. It is also the crash duplicate bound: after a relay crash up to this many rows per aggregate
         * may be delivered again, in order. A value of 1 claims one row per aggregate, which falls far behind
         * an aggregate taking most of the traffic (LLD-jdbc §3.3).
         *
         * @throws IllegalArgumentException if not positive
         * @since 1.1
         */
        public Builder maxRowsPerAggregate(int maxRowsPerAggregate) {
            this.maxRowsPerAggregate = positive(maxRowsPerAggregate, "maxRowsPerAggregate");
            return this;
        }

        /**
         * How long a claimed row's lease is held before another worker may reclaim it. Must be
         * {@code > deliveryTimeoutMs} ({@link #checkRowLeaseSafe}) — otherwise a lease can expire
         * while its publish is still in flight, causing a duplicate. Default 60s.
         */
        public Builder rowLease(Duration rowLease) {
            this.rowLease = Objects.requireNonNull(rowLease, "rowLease");
            return this;
        }

        /** Retriable failures allowed before a row is quarantined to {@code FAILED}. Default 10. */
        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = positive(maxAttempts, "maxAttempts");
            return this;
        }

        /**
         * How many events a {@link FailureHandler} may have discarded in one {@link #discardGuardWindow}, over all the
         * workers of this instance. Past it, failed rows are blocked instead, until no window held more than a fifth
         * of this limit for five windows in a row. 0 never discards. Default 10.
         *
         * @throws IllegalArgumentException if negative
         * @since 1.1
         */
        public Builder discardGuardLimit(int discardGuardLimit) {
            if (discardGuardLimit < 0) {
                throw new IllegalArgumentException("discardGuardLimit must not be negative");
            }
            this.discardGuardLimit = discardGuardLimit;
            return this;
        }

        /**
         * The time over which {@link #discardGuardLimit} counts. Default 1 minute.
         *
         * @throws IllegalArgumentException if not positive
         * @since 1.1
         */
        public Builder discardGuardWindow(Duration discardGuardWindow) {
            Objects.requireNonNull(discardGuardWindow, "discardGuardWindow");
            if (discardGuardWindow.isNegative() || discardGuardWindow.isZero()) {
                throw new IllegalArgumentException("discardGuardWindow must be positive");
            }
            this.discardGuardWindow = discardGuardWindow;
            return this;
        }

        /**
         * How long a {@code DONE} or {@code DISCARDED} row is kept before {@code cleanup} deletes it,
         * counted from its creation. Zero keeps none: the next cleanup pass deletes every such row.
         * Default 14 days.
         *
         * @throws IllegalArgumentException if negative: the cutoff would lie in the future, and
         *     cleanup would delete rows delivered a moment ago
         */
        public Builder retention(Duration retention) {
            Objects.requireNonNull(retention, "retention");
            if (retention.isNegative()) {
                throw new IllegalArgumentException("retention must not be negative");
            }
            this.retention = retention;
            return this;
        }

        /** Max rows deleted per cleanup statement; one pass repeats it until no row past retention is left. Default 1000. */
        public Builder cleanupBatchSize(int cleanupBatchSize) {
            this.cleanupBatchSize = positive(cleanupBatchSize, "cleanupBatchSize");
            return this;
        }

        /**
         * How often the maintenance job reclaims expired leases — and the cap of a worker's backoff
         * after a failing cycle, which grows from {@link #pollInterval}. At least 1 ms; default 5s.
         */
        public Builder reclaimInterval(Duration reclaimInterval) {
            this.reclaimInterval = atLeastOneMillisecond(reclaimInterval, "reclaimInterval");
            return this;
        }

        /**
         * How often the lag gauges are read. At least 1 ms; default 10s. Only used when a metrics adapter is wired —
         * with the no-op default the reading job is never scheduled, so the query never runs (§4).
         */
        public Builder metricsInterval(Duration metricsInterval) {
            this.metricsInterval = atLeastOneMillisecond(metricsInterval, "metricsInterval");
            return this;
        }

        /** How often the maintenance job runs {@code cleanup}. At least 1 ms; default 15min. */
        public Builder cleanupInterval(Duration cleanupInterval) {
            this.cleanupInterval = atLeastOneMillisecond(cleanupInterval, "cleanupInterval");
            return this;
        }

        /**
         * Fallback {@code delivery.timeout.ms} used to validate {@link #rowLease} at startup
         * ({@link #checkRowLeaseSafe}) only when the wired dispatcher does not report its own effective
         * timeout — this module has no Kafka dependency itself. The Kafka dispatcher does report one, so
         * it overrides this value; setting it then has no effect, and the relay says so at startup when the
         * two differ. Default 30000 (the Kafka producer default).
         */
        public Builder deliveryTimeoutMs(long deliveryTimeoutMs) {
            this.deliveryTimeoutMs = positive(deliveryTimeoutMs, "deliveryTimeoutMs");
            this.deliveryTimeoutSet = true;
            return this;
        }

        /**
         * How many dispatch outcomes (success or failure, each worker counted separately) between one
         * coarse-grained {@code INFO} progress log line — independent of whether a metrics adapter is
         * wired. Default 10,000.
         */
        public Builder logEveryRows(long logEveryRows) {
            this.logEveryRows = positive(logEveryRows, "logEveryRows");
            return this;
        }

        /**
         * Whether each worker watches the {@code seq} order it actually publishes per aggregate and
         * reports a regression (§3.9) — the only signal for a violated write-side ordering precondition
         * (HLD §4.2/§8). Default {@code true}.
         *
         * <p>Turn it off where writers to one aggregate are serialised by construction and the signal is
         * not wanted: the detection is bounded and therefore partial by design (a relay restart, or LRU
         * eviction past the 4096 most-recently-published aggregates of a worker, loses the watermark),
         * and it holds one entry per tracked aggregate per worker. Disabled, no watermark map is
         * allocated at all.
         */
        public Builder orderViolationDetection(boolean orderViolationDetection) {
            this.orderViolationDetection = orderViolationDetection;
            return this;
        }

        /** @throws IllegalArgumentException if, under {@code LEASE}, {@code bucketLease} is not longer than {@code reclaimInterval} */
        public RelayConfig build() {
            return new RelayConfig(this);
        }

        /** The maintenance jobs are scheduled in whole milliseconds, so a shorter interval is no interval at all. */
        private static Duration atLeastOneMillisecond(Duration value, String field) {
            Objects.requireNonNull(value, field);
            if (value.compareTo(Duration.ofMillis(1)) < 0) {
                throw new IllegalArgumentException(field + " must be at least 1 ms");
            }
            return value;
        }

        private static int positive(int value, String field) {
            if (value <= 0) {
                throw new IllegalArgumentException(field + " must be positive");
            }
            return value;
        }

        private static long positive(long value, String field) {
            if (value <= 0) {
                throw new IllegalArgumentException(field + " must be positive");
            }
            return value;
        }
    }
}
