package com.codingful.tandem.spring.relay;

import com.codingful.tandem.jdbc.Coordination;
import java.time.Duration;

/**
 * Binds {@code tandem.relay.*} — the relay engine settings (LLD-spring-config §2.2), one key per
 * {@link com.codingful.tandem.jdbc.RelayConfig} setting.
 *
 * <p>Every component is <b>nullable</b> on purpose: an unset property leaves {@code RelayConfig}'s own
 * default in force, so the config object stays the single source of truth for behaviour and the two can
 * never drift. {@code tandem.relay.enabled} is <em>not</em> here — it gates the whole autoconfiguration
 * via {@code @ConditionalOnProperty} rather than binding into a config object.
 *
 * @param coordination       {@code SINGLE} (default) or {@code LEASE} — how concurrent relay instances share buckets
 * @param instanceId         unique instance id; unset → a derived {@code tandem-<host>-<pid>-<rand>}
 * @param bucketLease        LEASE bucket-lease duration; default {@code 30s}
 * @param workersPerInstance worker threads; default {@code 4}, whatever the host's CPU count
 * @param pollInterval       ceiling of the idle backoff between empty claims (±20% jitter), so what the
 *                           first row after a quiet stretch waits; default {@code 100ms}
 * @param pollIntervalFloor  where that backoff restarts after a claim that returned rows, so what a row
 *                           of a live stream waits; default {@code 10ms}
 * @param pollBackoffFactor  how fast the idle backoff climbs from the floor to the interval, one step
 *                           per empty claim; default {@code 2.0}
 * @param batchSize          per-shard in-flight window; default {@code 100}
 * @param maxRowsPerAggregate up to how many consecutive rows of one aggregate a claim takes, sent one
 *                           after another; default {@code 16}, at least 1. Also the crash duplicate
 *                           bound: after a relay crash up to this many rows per aggregate may be
 *                           delivered again. {@code 1} falls far behind an aggregate taking most of
 *                           the traffic
 * @param rowLease           per-row claim lease; default {@code 60s} (must exceed the delivery timeout)
 * @param maxAttempts        delivery attempts before a row is quarantined; default {@code 10}
 * @param retention          how long DONE rows are kept before cleanup; default {@code 14d}
 * @param cleanupBatchSize   rows deleted per cleanup statement; a pass repeats it until no row past
 *                           retention is left; default {@code 1000}
 * @param reclaimInterval    how often expired row leases are reclaimed, and the cap of the relay's
 *                           backoff after a failing cycle; default {@code 5s}
 * @param cleanupInterval    how often DONE rows are cleaned up; default {@code 15m}
 * @param metricsInterval    how often the relay reports backlog, backlog age and live workers; default {@code 10s}
 * @param logEveryRows       per-worker INFO progress log every N dispatch outcomes (ok + ko); default {@code 10000}
 * @param orderViolationDetection whether the relay watches the {@code seq} order it publishes per aggregate
 *                           and reports a violated write-side ordering precondition; default {@code true}.
 *                           Set {@code false} where writers to one aggregate are serialised by
 *                           construction: the detection is bounded and therefore partial (a restart or
 *                           LRU eviction loses a watermark) and costs one entry per tracked aggregate
 *                           per worker
 */
@org.springframework.boot.context.properties.ConfigurationProperties("tandem.relay")
record TandemRelayProperties(
        Coordination coordination,
        String instanceId,
        Duration bucketLease,
        Integer workersPerInstance,
        Duration pollInterval,
        Duration pollIntervalFloor,
        Double pollBackoffFactor,
        Integer batchSize,
        Integer maxRowsPerAggregate,
        Duration rowLease,
        Integer maxAttempts,
        Duration retention,
        Integer cleanupBatchSize,
        Duration reclaimInterval,
        Duration cleanupInterval,
        Duration metricsInterval,
        Long logEveryRows,
        Boolean orderViolationDetection) {
}
