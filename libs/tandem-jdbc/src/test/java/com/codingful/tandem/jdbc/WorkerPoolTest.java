package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.LagSnapshot;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.test.ControllableClock;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import com.codingful.tandem.test.RecordingMetrics;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class WorkerPoolTest {

    private static final int BUCKETS = 256;

    @Test
    void GIVEN_a_worker_still_blocked_after_shutdown_times_out_WHEN_the_relay_restarts_THEN_the_old_worker_exits_after_unblocking()
            throws InterruptedException {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder().aggregateId("blocked-during-shutdown")
                .aggregateType("Order").unsequenced().payload("{}".getBytes()).build());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var originalThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
        OutboxDispatcher dispatcher = record -> {
            if (originalThread.compareAndSet(null, Thread.currentThread())) {
                entered.countDown();
                while (release.getCount() != 0) {
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        // Models an I/O operation that does not finish when its caller is interrupted.
                    }
                }
            }
            return CompletableFuture.completedFuture(null);
        };
        WorkerPool pool = new WorkerPool(outbox, dispatcher,
                RelayConfig.builder().workersPerInstance(1).build());
        try {
            pool.start();
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            pool.stop();
            assertThat(originalThread.get().isAlive()).as("The original I/O has not returned yet").isTrue();
            pool.start();
            release.countDown();
            originalThread.get().join(1_000);

            assertThat(originalThread.get().isAlive()).as("A worker from the previous run must terminate").isFalse();
        } finally {
            release.countDown();
            pool.stop();
            if (originalThread.get() != null) {
                originalThread.get().join(5_000);
            }
        }
    }

    @Test
    void GIVEN_a_fatal_failure_once_the_workers_are_running_WHEN_startup_fails_THEN_the_relay_is_left_stopped() {
        // An optional wakeup driver missing from the classpath: an Error, past the point the workers start.
        NoClassDefFoundError missingDriver = new NoClassDefFoundError("org/postgresql/PGConnection");
        WakeupSource unloadable = new WakeupSource() {
            @Override
            public void start(Listener listener) {
                throw missingDriver;
            }
        };
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(),
                        RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2).build())
                .wakeupSource(unloadable)
                .build();
        try {
            assertThatThrownBy(pool::start).isSameAs(missingDriver);

            assertThat(pool.status().state()).isEqualTo(RelayStatus.State.STOPPED);
            assertThat(pool.status().workersAlive()).isZero();
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_lease_coordination_and_no_bucket_source_WHEN_the_relay_starts_THEN_it_refuses_and_nothing_runs() {
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2)
                .coordination(Coordination.LEASE).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), new RecordingDispatcher(), cfg);
        try {
            assertThatThrownBy(pool::start).isInstanceOf(TandemConfigurationException.class)
                    .hasMessageContaining("bucketSource");
            assertThat(pool.status().state()).isEqualTo(RelayStatus.State.STOPPED);
            assertThat(pool.status().workersAlive()).isZero();
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_lease_coordination_and_a_bucket_source_WHEN_the_relay_starts_THEN_it_runs() {
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2)
                .coordination(Coordination.LEASE).build();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();
        try {
            pool.start();

            assertThat(pool.status().state()).isEqualTo(RelayStatus.State.RUNNING);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_an_unsafe_row_lease_WHEN_the_relay_starts_THEN_it_aborts_startup() {
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).rowLease(Duration.ofSeconds(20)).deliveryTimeoutMs(30_000).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), new RecordingDispatcher(), cfg);

        assertThatThrownBy(pool::start).isInstanceOf(TandemConfigurationException.class);
    }

    @Test
    void GIVEN_a_config_that_looks_safe_but_a_dispatcher_reporting_a_larger_timeout_WHEN_the_relay_starts_THEN_it_aborts() {
        // The footgun: config says deliveryTimeout=10s (rowLease 60s > 10s → looks safe), but the
        // dispatcher actually enforces 90s. The relay must validate against the dispatcher's reported
        // value, not the stale configured one, and abort.
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).rowLease(Duration.ofSeconds(60)).deliveryTimeoutMs(10_000).build();
        OutboxDispatcher reportsUnsafeTimeout = new OutboxDispatcher() {
            @Override
            public CompletableFuture<Void> dispatch(OutboxRecord record) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public OptionalLong deliveryTimeoutMillis() {
                return OptionalLong.of(90_000);
            }
        };
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), reportsUnsafeTimeout, cfg);

        assertThatThrownBy(pool::start).isInstanceOf(TandemConfigurationException.class);
    }

    /**
     * A dispatcher that reports its own delivery timeout is the normal case (the Kafka one always
     * does), and its value rarely equals the engine's fallback: a producer setting, or just the client's
     * own defaults, move it. With nothing configured on the relay there is nothing being overridden, so
     * a healthy start must not warn about it.
     */
    @Test
    void GIVEN_a_dispatcher_reporting_its_own_delivery_timeout_and_none_configured_WHEN_the_relay_starts_THEN_nothing_is_warned() {
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), reporting(cfg.deliveryTimeoutMs() + 5), cfg);

        assertThat(warningsWhileStarting(pool)).isEmpty();
    }

    @Test
    void GIVEN_a_configured_delivery_timeout_the_dispatcher_overrides_WHEN_the_relay_starts_THEN_the_override_is_warned() {
        long reported = 30_005;
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).deliveryTimeoutMs(10_000).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), reporting(reported), cfg);

        assertThat(warningsWhileStarting(pool)).singleElement()
                .satisfies(warning -> assertThat(warning.getMessage()).contains(Long.toString(reported)));
    }

    @ParameterizedTest
    @CsvSource({"40, 10, true", "41, 10, false", "60, 60, true"})
    void GIVEN_a_dispatcher_whose_sends_may_block_WHEN_the_relay_starts_THEN_it_runs_and_warns_only_if_the_lease_does_not_cover_a_whole_send(
            long rowLeaseSeconds, long maxBlockSeconds, boolean warned) {
        long maxBlockMs = Duration.ofSeconds(maxBlockSeconds).toMillis();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS)
                .rowLease(Duration.ofSeconds(rowLeaseSeconds)).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), reporting(30_000, maxBlockMs), cfg);

        List<LogRecord> warnings = warningsWhileStarting(pool);

        if (warned) {
            assertThat(warnings).singleElement()
                    .satisfies(warning -> assertThat(warning.getMessage()).contains("maxBlockMs:" + maxBlockMs));
        } else {
            assertThat(warnings).isEmpty();
        }
    }

    private static OutboxDispatcher reporting(long deliveryTimeoutMillis) {
        return reporting(deliveryTimeoutMillis, 0);
    }

    private static OutboxDispatcher reporting(long deliveryTimeoutMillis, long maxBlockMillis) {
        return new OutboxDispatcher() {
            @Override
            public OptionalLong maxBlockMillis() {
                return OptionalLong.of(maxBlockMillis);
            }

            @Override
            public CompletableFuture<Void> dispatch(OutboxRecord record) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public OptionalLong deliveryTimeoutMillis() {
                return OptionalLong.of(deliveryTimeoutMillis);
            }
        };
    }

    /** Starts and stops the relay, returning what it logged at WARNING through the JDK's own logging. */
    private static List<LogRecord> warningsWhileStarting(WorkerPool pool) {
        return loggedWhile(() -> {
            try {
                pool.start();
            } finally {
                pool.stop();
            }
        }).stream().filter(record -> record.getLevel() == Level.WARNING).toList();
    }

    /** What the relay logs while {@code action} runs, through the JDK's own logging. */
    private static List<LogRecord> loggedWhile(Runnable action) {
        List<LogRecord> logged = new CopyOnWriteArrayList<>();
        Handler collector = new Handler() {
            @Override
            public void publish(LogRecord record) {
                logged.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger relayLogger = Logger.getLogger(WorkerPool.class.getName());
        relayLogger.addHandler(collector);
        try {
            action.run();
        } finally {
            relayLogger.removeHandler(collector);
        }
        return logged;
    }

    @Test
    void GIVEN_many_events_across_aggregates_WHEN_the_running_relay_drains_them_THEN_all_are_delivered_in_per_aggregate_order() {
        InMemoryOutbox outbox = new InMemoryOutbox();   // system clock, B=256
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        int aggregates = 20;
        int perAggregate = 10;
        for (int a = 0; a < aggregates; a++) {
            for (int seq = 1; seq <= perAggregate; seq++) {
                outbox.insert(OutboxMessage.builder()
                        .aggregateId("order-" + a).aggregateType("Order").seq(seq)
                        .payload(("p-" + a + '-' + seq).getBytes()).build());
            }
        }
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(4).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(outbox, dispatcher, cfg);

        pool.start();
        try {
            int total = aggregates * perAggregate;
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "all " + total + " events delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == total);
        } finally {
            pool.stop();
        }

        // Every event delivered exactly once, and per aggregate the published seqs are increasing.
        assertThat(dispatcher.dispatchCount()).isEqualTo(aggregates * perAggregate);
        Map<String, List<Long>> seqsByAggregate = dispatcher.dispatched().stream()
                .collect(Collectors.groupingBy(r -> r.aggregateId().value(),
                        Collectors.mapping(OutboxRecord::seq, Collectors.toList())));
        assertThat(seqsByAggregate).hasSize(aggregates);
        seqsByAggregate.forEach((aggregate, seqs) ->
                assertThat(seqs).as("order within %s", aggregate).isSorted());
    }

    @Test
    void GIVEN_the_relay_is_paused_WHEN_events_are_pending_THEN_nothing_is_claimed() throws InterruptedException {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).pollInterval(Duration.ofMillis(10)).build();
        MutableControlSource control = new MutableControlSource();
        control.setWholeRelayPaused(true);
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .controlSource(control)
                .build();

        pool.start();
        try {
            Thread.sleep(200);   // several poll intervals - nothing should ever be claimed
            assertThat(dispatcher.dispatchCount()).isZero();
            assertThat(outbox.byStatus(OutboxStatus.PENDING)).hasSize(1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_paused_bucket_WHEN_the_relay_runs_THEN_only_that_buckets_events_stay_pending() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        long pausedId = outbox.all().get(0).id();
        int pausedBucket = outbox.bucketOf(pausedId);
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).pollInterval(Duration.ofMillis(10)).build();
        MutableControlSource control = new MutableControlSource();
        control.pauseBucket(pausedBucket);
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .controlSource(control)
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the unpaused aggregate delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
            assertThat(outbox.byId(pausedId).status()).isEqualTo(OutboxStatus.PENDING);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_row_written_into_a_quiet_bucket_WHEN_the_write_side_signals_it_THEN_it_is_delivered_without_waiting_for_the_poll() {
        // The whole point of the wakeup, stated as a measurement: the poll interval here is 30s at both
        // ends, so a delivery inside ten seconds cannot be a poll finding the row.
        InMemoryOutbox outbox = new InMemoryOutbox();
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
            long id = outbox.all().get(0).id();

            wakeup.signal(outbox.bucketOf(id));

            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the signalled row delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_signal_for_a_bucket_another_instance_owns_WHEN_it_arrives_THEN_no_worker_is_woken_for_it()
            throws InterruptedException {
        // The notification names a bucket, not an instance, and the database sends it to everyone
        // listening. Acting on the ones this instance does not own is the largest part of what the
        // wakeup costs under LEASE: a claim that can only find nothing, over a slice that excludes the
        // bucket it was woken for.
        InMemoryOutbox outbox = new InMemoryOutbox();
        int ownedBucket = BucketHash.bucketFor("order-1", BUCKETS);
        int someoneElsesBucket = (ownedBucket + 1) % BUCKETS;
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        // One worker, so every bucket maps to it: without the ownership filter this signal would wake
        // the very worker holding the pending row, and the test could not tell the two apart.
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(() -> Set.of(ownedBucket))
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            // The row is written only once the worker is parked on its 30-second wait: written before
            // start() it would be delivered by the pool's very first claim, and the test would be
            // watching startup rather than the signal.
            Thread.sleep(300);
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());

            wakeup.signal(someoneElsesBucket);
            Thread.sleep(1_000);
            assertThat(dispatcher.dispatchCount()).as("a signal for an unowned bucket must wake nobody").isZero();

            wakeup.signal(ownedBucket);

            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the owned bucket's row delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_subscription_that_missed_signals_WHEN_it_asks_for_a_sweep_THEN_ownership_does_not_filter_it()
            throws InterruptedException {
        // A sweep means "something was written while nobody was listening, and I cannot say to which
        // bucket". Filtering it by ownership would be filtering on the one thing it does not claim to
        // know, so it must reach every worker and let each one's own slice decide.
        InMemoryOutbox outbox = new InMemoryOutbox();
        int ownedBucket = BucketHash.bucketFor("order-1", BUCKETS);
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(() -> Set.of(ownedBucket))
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            Thread.sleep(300);   // as above: the row must arrive after the worker is parked
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());

            wakeup.signalAll();

            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the row delivered after the sweep, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_paused_bucket_WHEN_a_signal_names_it_THEN_no_worker_is_woken_for_it() throws InterruptedException {
        // A pause is an operator saying "claim nothing from this bucket" (HLD-admin-api §4.1), and the
        // claim already honours it: the bucket is simply not in the worker's slice. Acting on the signal
        // anyway would cost a cycle per notification for a bucket that cannot yield a row. Nothing is
        // delivered either way, so the worker's own cycle timestamp is what tells the two apart.
        int pausedBucket = BucketHash.bucketFor("order-1", BUCKETS);
        int liveBucket = (pausedBucket + 1) % BUCKETS;
        MutableControlSource control = new MutableControlSource();
        control.pauseBucket(pausedBucket);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .controlSource(control)
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            Thread.sleep(300);   // the worker must be parked on its 30-second wait, not still starting
            Instant parked = pool.status().oldestWorkerCycle().orElseThrow();

            wakeup.signal(pausedBucket);
            Thread.sleep(1_000);

            assertThat(pool.status().oldestWorkerCycle())
                    .as("a signal for a paused bucket must wake nobody").hasValue(parked);

            // The control: one worker, so the same thread and the same signal path, on a bucket the
            // operator has not paused.
            wakeup.signal(liveBucket);

            awaitUpTo(Duration.ofSeconds(10), () -> "a cycle run for the bucket that is not paused",
                    () -> pool.status().oldestWorkerCycle().orElseThrow().isAfter(parked));
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_paused_relay_WHEN_a_signal_arrives_for_a_bucket_it_owns_THEN_no_worker_is_woken_for_it()
            throws InterruptedException {
        // The same reasoning one level up: while the whole relay is paused every slice is empty, so a
        // signal can only take a worker out of its wait and straight back into it. A write side under
        // load would otherwise keep the entire pool churning for work nobody may claim.
        int bucket = BucketHash.bucketFor("order-1", BUCKETS);
        MutableControlSource control = new MutableControlSource();
        control.setWholeRelayPaused(true);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .controlSource(control)
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            Thread.sleep(300);
            Instant parked = pool.status().oldestWorkerCycle().orElseThrow();

            wakeup.signal(bucket);
            Thread.sleep(1_000);

            assertThat(pool.status().oldestWorkerCycle())
                    .as("a signal must wake nobody while the relay is paused").hasValue(parked);

            control.setWholeRelayPaused(false);   // resumed: the very same signal now reaches its worker
            wakeup.signal(bucket);

            awaitUpTo(Duration.ofSeconds(10), () -> "a cycle run once the relay is resumed",
                    () -> pool.status().oldestWorkerCycle().orElseThrow().isAfter(parked));
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_an_ownership_read_that_fails_WHEN_a_signal_arrives_THEN_the_last_known_ownership_still_admits_it()
            throws InterruptedException {
        // The snapshot the filter reads is refreshed by a query, and a query can fail. Emptying it on
        // failure would silence every signal until one succeeds again, which is the worse of the two
        // wrong answers: ownership a few seconds old costs at most a claim that finds nothing, while a
        // silenced wakeup costs every row a full poll interval.
        InMemoryOutbox outbox = new InMemoryOutbox();
        RecordingBucketSource buckets = new RecordingBucketSource(BUCKETS);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30))
                .reclaimInterval(Duration.ofMillis(500)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher(), cfg)
                .bucketSource(buckets)
                .wakeupSource(wakeup)
                .build();

        pool.start();
        try {
            Thread.sleep(300);   // parked, so the heartbeat is now the only reader of ownership
            buckets.failReads(true);
            awaitUpTo(Duration.ofSeconds(5), () -> "the heartbeat's ownership read to have failed",
                    () -> buckets.failedReads() > 0);
            // Back up before the signal: the woken worker reads its own slice through this same source,
            // and a source still failing would fail the claim rather than the filter under test.
            buckets.failReads(false);

            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
            wakeup.signal(outbox.bucketOf(outbox.all().get(0).id()));

            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the signalled row delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_relay_that_does_not_use_wakeups_WHEN_it_runs_THEN_it_never_reads_ownership_for_them()
            throws InterruptedException {
        // Wakeups are opt-in, so the default must pay nothing for them (HLD §1.1). The filter's snapshot
        // has no other reader, and refreshing it is a lease query every reclaim interval — plus, when
        // that query fails, a warning naming a feature the operator never turned on.
        RecordingBucketSource buckets = new RecordingBucketSource(BUCKETS);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30))
                .reclaimInterval(Duration.ofMillis(100)).build();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .bucketSource(buckets)
                .build();

        pool.start();
        try {
            Thread.sleep(300);   // the worker has taken its slice once and parked; the ticks keep firing
            int afterStartup = buckets.ownershipReads();

            Thread.sleep(1_000);   // ten heartbeats at this reclaim interval

            assertThat(buckets.ownershipReads())
                    .as("ownership reads while parked with no wakeup source wired").isEqualTo(afterStartup);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_bucket_heartbeat_that_keeps_failing_WHEN_the_relay_runs_THEN_the_following_ticks_still_run()
            throws InterruptedException {
        // A scheduled task that lets an exception escape is never run again, so one failed lease renewal
        // would end lease renewal, ownership refresh and the wakeup filter with it, permanently and
        // without a word. That the rest of the tick carries on is what says the failure was contained:
        // the ownership read the tick makes after the heartbeat keeps happening.
        RecordingBucketSource buckets = new RecordingBucketSource(BUCKETS);
        buckets.failHeartbeat(true);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30))
                .reclaimInterval(Duration.ofMillis(100)).build();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .bucketSource(buckets)
                .wakeupSource(new RecordingWakeupSource())
                .build();

        pool.start();
        try {
            Thread.sleep(300);   // the worker has parked, so the tick is the only ownership reader left
            int afterStartup = buckets.ownershipReads();

            awaitUpTo(Duration.ofSeconds(5), () -> "the ticks that follow a failed heartbeat",
                    () -> buckets.ownershipReads() >= afterStartup + 3);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_lease_reclaim_that_fails_WHEN_the_database_is_back_THEN_the_abandoned_event_is_delivered_and_counted() {
        // A scheduled job that lets a failure escape is never run again: one refused reclaim would leave every
        // event of a crashed relay in flight, and its aggregate blocked, until a restart.
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, InMemoryOutbox.DEFAULT_MAX_ATTEMPTS, clock);
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        Duration rowLease = Duration.ofSeconds(60);
        Set<Integer> everyBucket = BucketSource.embedded(BUCKETS).ownedBuckets();
        assertThat(outbox.claimBatch(everyBucket, "crashed-relay", rowLease, 1)).hasSize(1);
        clock.advance(rowLease.plusSeconds(1));
        MaintenanceRefusedTwice store = new MaintenanceRefusedTwice(outbox);
        RecordingMetrics metrics = new RecordingMetrics();
        WorkerPool pool = WorkerPool.builder(store, new RecordingDispatcher(), RelayConfig.builder()
                        .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                        .rowLease(rowLease).reclaimInterval(Duration.ofMillis(50)).build())
                .metrics(metrics).clock(clock).bucketSource(BucketSource.embedded(BUCKETS)).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the abandoned event delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }

        assertThat(metrics.leaseExpired()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_cleanup_that_fails_WHEN_the_database_is_back_THEN_the_expired_events_are_still_purged() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        WorkerPool pool = new WorkerPool(new MaintenanceRefusedTwice(outbox), new RecordingDispatcher(),
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                        .retention(Duration.ZERO).cleanupInterval(Duration.ofMillis(50)).build());

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "an empty outbox, still holding " + outbox.statusCounts(),
                    () -> outbox.size() == 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_pause_state_that_cannot_be_read_WHEN_the_database_is_back_THEN_an_operators_pause_still_takes_effect() {
        // Without the next refresh the relay would go on publishing after an operator paused it.
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger heartbeats = new AtomicInteger();
        MutableControlSource control = new MutableControlSource() {
            @Override
            public void refresh() {
                int refresh = refreshes.incrementAndGet();
                if (refresh == 1) {
                    return;   // the reading of the start, which has to succeed
                }
                if (refresh <= 3) {
                    throw new RuntimeException("simulated failure reading the pause state");
                }
                setWholeRelayPaused(true);
            }

            @Override
            public void heartbeat() {
                heartbeats.incrementAndGet();
            }
        };
        InMemoryOutbox outbox = new InMemoryOutbox();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher(), RelayConfig.builder()
                        .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                        .reclaimInterval(Duration.ofMillis(50)).build())
                .bucketSource(BucketSource.embedded(BUCKETS)).controlSource(control).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "a refresh after the failed ones, got " + refreshes.get(),
                    () -> control.wholeRelayPaused() && heartbeats.get() > 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_buckets_that_cannot_be_released_WHEN_the_relay_stops_THEN_it_is_stopped_and_can_start_again() {
        // The database is often what is going away during a shutdown; the leases then expire by themselves.
        BucketSource unreleasable = new BucketSource() {
            @Override
            public Set<Integer> ownedBuckets() {
                return BucketSource.embedded(BUCKETS).ownedBuckets();
            }

            @Override
            public void release() {
                throw new RuntimeException("simulated failure releasing the buckets");
            }
        };
        InMemoryOutbox outbox = new InMemoryOutbox();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher(), RelayConfig.builder()
                        .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build())
                .bucketSource(unreleasable).build();
        pool.start();

        pool.stop();

        assertThat(pool.status().state()).isEqualTo(RelayStatus.State.STOPPED);
        assertThat(pool.status().workersAlive()).isZero();
        pool.start();
        try {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
            awaitUpTo(Duration.ofSeconds(20), () -> "a delivery after the restart, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_relay_with_a_wakeup_source_WHEN_it_starts_and_stops_THEN_the_source_follows_its_lifecycle() {
        // Both halves matter and neither fails loudly: a source never started delivers nothing, and one
        // never stopped leaves a connection and a thread behind every relay restart.
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2).build())
                .bucketSource(BucketSource.embedded(BUCKETS))
                .wakeupSource(wakeup)
                .build();

        pool.start();
        assertThat(wakeup.startCalls()).isEqualTo(1);

        pool.stop();

        assertThat(wakeup.stopCalls()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_wakeup_source_that_cannot_start_WHEN_the_relay_starts_THEN_it_runs_and_delivers_by_polling() {
        // A broken signal must never be a broken relay: discovery falls back to the poll interval, which
        // is what bounds it in every configuration anyway.
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).pollInterval(Duration.ofMillis(10)).build();
        WakeupSource unstartable = new WakeupSource() {
            @Override
            public void start(Listener listener) {
                throw new IllegalStateException("no listening connection");
            }
        };
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .wakeupSource(unstartable)
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the row delivered by polling, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_an_ack_arriving_while_the_worker_writes_the_previous_one_WHEN_nothing_else_is_in_flight_THEN_it_is_written_without_waiting_out_the_idle_poll() {
        // The last ack lands after the worker emptied its queue and before it decides how long to wait:
        // with nothing left in flight it would take the idle wait, here 30 s, and leave a delivered row
        // IN_FLIGHT, holding back the rest of its aggregate, until the next cycle.
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        HeldDispatcher dispatcher = new HeldDispatcher();
        AckDuringWrite store = new AckDuringWrite(outbox, dispatcher);
        WorkerPool pool = WorkerPool.builder(store, dispatcher, idlePollingEveryThirtySeconds()).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "both rows written DONE, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 2);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_acks_the_database_refuses_to_record_WHEN_the_relay_stops_THEN_the_failures_it_holds_are_still_recorded() {
        // The ack's row stays IN_FLIGHT for the lease to hand back; the failure's row must not join it, or
        // its retry waits out the lease instead of its own backoff.
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        HeldDispatcher dispatcher = new HeldDispatcher();
        WorkerPool pool = WorkerPool.builder(new DoneUnwritable(outbox), dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build()).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "both rows dispatched, got " + dispatcher.held.size(),
                    () -> dispatcher.held.size() == 2);
            dispatcher.ack(0);
            dispatcher.held.get(1).completeExceptionally(new OutboxDispatchException("broker unavailable", true));
        } finally {
            pool.stop();
        }

        assertThat(outbox.statusCounts()).containsEntry(OutboxStatus.IN_FLIGHT, 1L)
                .containsEntry(OutboxStatus.PENDING, 1L);
    }

    @Test
    void GIVEN_a_failed_publish_the_database_refuses_to_record_WHEN_the_relay_stops_THEN_it_stops_cleanly_and_the_row_is_left_to_its_lease() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        HeldDispatcher dispatcher = new HeldDispatcher();
        RetryUnwritable store = new RetryUnwritable(outbox, Integer.MAX_VALUE);
        WorkerPool pool = WorkerPool.builder(store, dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build()).build();

        List<LogRecord> logged = loggedWhile(() -> {
            pool.start();
            try {
                awaitUpTo(Duration.ofSeconds(5), () -> "the row dispatched", () -> dispatcher.held.size() == 1);
                dispatcher.held.get(0).completeExceptionally(new OutboxDispatchException("broker unavailable", true));
            } finally {
                pool.stop();
            }
        });

        assertThat(outbox.statusCounts()).containsEntry(OutboxStatus.IN_FLIGHT, 1L);
        assertThat(logged).filteredOn(record -> record.getLevel() == Level.WARNING).singleElement()
                .satisfies(warning -> assertThat(warning.getThrown()).hasMessage(RetryUnwritable.REFUSED));
        assertThat(logged).extracting(LogRecord::getMessage).as("The worker ended, it did not crash")
                .noneMatch(message -> message.contains("worker died"));
    }

    @Test
    void GIVEN_a_failed_publish_the_database_refuses_to_record_WHEN_the_database_accepts_writes_again_THEN_the_running_relay_records_it() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        RetryUnwritable store = new RetryUnwritable(outbox, 2);
        HeldDispatcher dispatcher = new HeldDispatcher();
        WorkerPool pool = WorkerPool.builder(store, dispatcher, RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build()).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "the row dispatched", () -> dispatcher.held.size() == 1);
            dispatcher.held.get(0).completeExceptionally(new OutboxDispatchException("broker unavailable", true));
            awaitUpTo(Duration.ofSeconds(10), () -> "the failure recorded, got " + outbox.byId(1),
                    () -> outbox.byId(1).attempts() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_claim_that_keeps_failing_WHEN_publishes_of_an_earlier_claim_settle_THEN_their_outcomes_are_still_recorded() {
        // A claim can fail on its own (a timeout on the heavier query) while single-row writes go through:
        // the delivered row must not sit IN_FLIGHT until its lease hands it back for a second publish.
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        HeldDispatcher dispatcher = new HeldDispatcher();
        WorkerPool pool = WorkerPool.builder(new ClaimsOnlyOnce(outbox), dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build()).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "both rows dispatched, got " + dispatcher.held.size(),
                    () -> dispatcher.held.size() == 2);
            dispatcher.ack(0);
            dispatcher.held.get(1).completeExceptionally(new OutboxDispatchException("broker unavailable", true));
            awaitUpTo(Duration.ofSeconds(5), () -> "one row DONE and one back to PENDING, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1
                            && outbox.byStatus(OutboxStatus.PENDING).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_acks_the_database_refuses_to_record_WHEN_a_publish_fails_while_the_relay_runs_THEN_the_failure_is_recorded_without_waiting_for_the_stop() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("p".getBytes()).build());
        HeldDispatcher dispatcher = new HeldDispatcher();
        WorkerPool pool = WorkerPool.builder(new DoneUnwritable(outbox), dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build()).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "both rows dispatched, got " + dispatcher.held.size(),
                    () -> dispatcher.held.size() == 2);
            dispatcher.ack(0);
            dispatcher.held.get(1).completeExceptionally(new OutboxDispatchException("broker unavailable", true));
            awaitUpTo(Duration.ofSeconds(5), () -> "the failed row back to PENDING, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.PENDING).size() == 1);
        } finally {
            pool.stop();
        }
    }

    // --- a failure handler (LLD-failure-handler §3, §5) ---

    private static final OutboxDispatchException TOO_LARGE = OutboxDispatchException.messageFault("too large");

    private static RelayConfig.Builder promptSingleWorker() {
        return RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollInterval(Duration.ofMillis(10)).reclaimInterval(Duration.ofMillis(20))
                .metricsInterval(Duration.ofMillis(20));
    }

    /** One event for each of the given aggregates; the outbox numbers its rows from 1. */
    private static void insertOneFor(InMemoryOutbox outbox, String... aggregates) {
        for (String aggregate : aggregates) {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId(aggregate).aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        }
    }

    @Test
    void GIVEN_a_failure_handler_that_cannot_run_WHEN_an_event_fails_for_good_THEN_the_row_blocks_and_the_relay_goes_on() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1");
        AtomicInteger asked = new AtomicInteger();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher().failRecord(1, TOO_LARGE),
                        promptSingleWorker().build())
                .failureHandler(failure -> {
                    asked.incrementAndGet();
                    throw new NoClassDefFoundError("com/acme/Archive");
                }).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the row blocked, got " + outbox.statusCounts(),
                    () -> outbox.byId(1).status() == OutboxStatus.FAILED);
            insertOneFor(outbox, "order-2");
            awaitUpTo(Duration.ofSeconds(20), () -> "the next event delivered, got " + outbox.statusCounts(),
                    () -> outbox.byId(2).status() == OutboxStatus.DONE);
        } finally {
            pool.stop();
        }

        assertThat(asked).hasValue(1);
        assertThat(outbox.byId(1).attempts()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_relay_that_suspended_its_discards_WHEN_it_is_stopped_and_started_THEN_it_discards_again() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1", "order-2");
        RecordingMetrics metrics = new RecordingMetrics();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher().failAll(false),
                        promptSingleWorker().discardGuardLimit(1).discardGuardWindow(Duration.ofHours(1)).build())
                .metrics(metrics).failureHandler(failure -> FailureDecision.discard("Given up")).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "one row discarded and one blocked, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DISCARDED).size() == 1
                            && outbox.byStatus(OutboxStatus.FAILED).size() == 1);
            awaitUpTo(Duration.ofSeconds(20), () -> "discards reported as suspended", metrics::discardSuspended);
            pool.stop();
            insertOneFor(outbox, "order-3");
            pool.start();
            awaitUpTo(Duration.ofSeconds(20), () -> "the new event discarded, got " + outbox.byId(3),
                    () -> outbox.byId(3).status() == OutboxStatus.DISCARDED);
            awaitUpTo(Duration.ofSeconds(20), () -> "discards reported as allowed", () -> !metrics.discardSuspended());
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_suspended_discards_and_nobody_reading_metrics_WHEN_no_event_fails_any_more_THEN_they_are_allowed_again() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1", "order-2");
        // Its reclaim always fails, which must not hold the guard's check back.
        WorkerPool pool = WorkerPool.builder(new ReclaimFails(outbox), new RecordingDispatcher().failAll(false),
                        promptSingleWorker().discardGuardLimit(1).discardGuardWindow(Duration.ofMillis(400)).build())
                .failureHandler(failure -> FailureDecision.discard("Given up")).build();

        try (LogCapture log = new LogCapture(DiscardGuard.class)) {
            pool.start();
            try {
                awaitUpTo(Duration.ofSeconds(20), () -> "discards suspended, got " + log.messages(),
                        () -> !log.at(Level.SEVERE).isEmpty());
                awaitUpTo(Duration.ofSeconds(20), () -> "discards allowed again, got " + log.messages(),
                        () -> !log.at(Level.INFO).isEmpty());
            } finally {
                pool.stop();
            }
        }
    }

    @Test
    void GIVEN_suspended_discards_and_rare_maintenance_WHEN_no_event_fails_any_more_THEN_the_gauge_comes_down_by_itself() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1", "order-2");
        RecordingMetrics metrics = new RecordingMetrics();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher().failAll(false),
                        promptSingleWorker().reclaimInterval(Duration.ofHours(1))
                                .discardGuardLimit(1).discardGuardWindow(Duration.ofMillis(400)).build())
                .metrics(metrics).failureHandler(failure -> FailureDecision.discard("Given up")).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "discards reported as suspended", metrics::discardSuspended);
            awaitUpTo(Duration.ofSeconds(20), () -> "discards reported as allowed", () -> !metrics.discardSuspended());
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_failure_handler_at_work_WHEN_the_stop_interrupts_it_THEN_its_row_is_handed_back() throws InterruptedException {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1");
        CountDownLatch atWork = new CountDownLatch(1);
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher().failRecord(1, TOO_LARGE),
                        promptSingleWorker().build())
                .failureHandler(failure -> {
                    atWork.countDown();
                    try {
                        Thread.sleep(Duration.ofMinutes(1).toMillis());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    return FailureDecision.discard("Given up");
                }).build();

        pool.start();
        try {
            assertThat(atWork.await(20, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.stop();
        }

        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(1).attempts()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"false, FAILED, 1", "true, PENDING, 0"})
    void GIVEN_an_event_that_fails_for_good_during_the_stop_WHEN_the_relay_has_stopped_THEN_it_is_blocked_or_with_a_handler_handed_back(
            boolean withHandler, OutboxStatus expected, int attempts) throws InterruptedException {
        InMemoryOutbox outbox = new InMemoryOutbox();
        insertOneFor(outbox, "order-1");
        HeldDispatcher dispatcher = new HeldDispatcher();
        AtomicInteger asked = new AtomicInteger();
        WorkerPool.Builder builder = WorkerPool.builder(outbox, dispatcher, promptSingleWorker().build());
        if (withHandler) {
            builder.failureHandler(failure -> {
                asked.incrementAndGet();
                return FailureDecision.discard("Given up");
            });
        }
        WorkerPool pool = builder.build();

        pool.start();
        Thread stop = new Thread(pool::stop);
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the row dispatched", () -> dispatcher.held.size() == 1);
            stop.start();
            awaitUpTo(Duration.ofSeconds(20), () -> "the stop begun, got " + pool.status(),
                    () -> pool.status().state() == RelayStatus.State.STOPPING);
            dispatcher.held.get(0).completeExceptionally(TOO_LARGE);
            stop.join(Duration.ofSeconds(20).toMillis());
        } finally {
            pool.stop();
        }

        assertThat(outbox.byId(1).status()).isEqualTo(expected);
        assertThat(outbox.byId(1).attempts()).isEqualTo(attempts);
        assertThat(asked).hasValue(0);
    }

    @Test
    void GIVEN_the_longest_possible_window_of_discards_WHEN_the_relay_starts_THEN_it_runs() {
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), new RecordingDispatcher(),
                RelayConfig.builder().bucketCount(BUCKETS).discardGuardWindow(Duration.ofSeconds(Long.MAX_VALUE)).build());
        try {
            pool.start();

            assertThat(pool.status().state()).isEqualTo(RelayStatus.State.RUNNING);
        } finally {
            pool.stop();
        }
    }

    private static RelayConfig idlePollingEveryThirtySeconds() {
        return RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
    }

    @Test
    void GIVEN_a_running_relay_WHEN_stopped_THEN_it_shuts_down_cleanly() {
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), new RecordingDispatcher(),
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2).build());

        pool.start();
        pool.stop();   // must return without hanging; idempotent
        pool.stop();
    }

    @Test
    void GIVEN_a_running_relay_WHEN_stopped_gracefully_THEN_the_bucket_source_is_released() {
        RecordingBucketSource buckets = new RecordingBucketSource(BUCKETS);
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2).build())
                .bucketSource(buckets)
                .build();

        pool.start();
        pool.stop();

        assertThat(buckets.releaseCalls()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_bucket_heartbeat_still_running_WHEN_the_relay_stops_gracefully_THEN_the_buckets_are_released_only_after_it()
            throws Exception {
        // A heartbeat that finished after the release would register the stopped instance again and claim
        // buckets for it, which then sit idle until their lease expires, as if the instance had crashed.
        UninterruptibleHeartbeat buckets = new UninterruptibleHeartbeat(BUCKETS);
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(),
                        RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build())
                .bucketSource(buckets)
                .build();
        pool.start();
        assertThat(buckets.inHeartbeat.await(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> stopped = CompletableFuture.runAsync(pool::stop);
        Thread.sleep(300);   // ample for the workers to be joined, which is what stop() waits for before releasing
        buckets.finishHeartbeat.countDown();
        stopped.get(15, TimeUnit.SECONDS);

        assertThat(buckets.events).containsExactly("heartbeat finished", "released");
    }

    @Test
    void GIVEN_a_running_relay_WHEN_killed_THEN_threads_stop_but_the_bucket_source_is_NOT_released() {
        // The distinction kill() exists for: a graceful stop() releases immediately (LEASE: buckets +
        // presence freed at once); kill() simulates a crash, where nothing is released explicitly —
        // ownership is only discovered stale once the lease itself expires (§3.2).
        RecordingBucketSource buckets = new RecordingBucketSource(BUCKETS);
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(2).build())
                .bucketSource(buckets)
                .build();

        pool.start();
        pool.kill();   // must return without hanging; idempotent
        pool.kill();

        assertThat(buckets.releaseCalls()).isZero();
    }

    @Test
    void GIVEN_a_worker_killed_by_a_fatal_error_WHEN_events_are_waiting_THEN_the_relay_recovers_and_delivers_them() {
        // The supervision contract (§3.1): an Error escaping a worker kills its thread, and with it the
        // buckets it owns — nothing else would ever pick them up. A single worker makes that fatal if
        // the restart does not happen: the event below would simply never be delivered.
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        CrashingOnceStore store = new CrashingOnceStore(outbox);
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(store, dispatcher, cfg);

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "the waiting event to be delivered after the worker restart, got "
                            + outbox.statusCounts() + ", crashed:" + store.crashed(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }

        assertThat(store.crashed()).as("the worker really did die").isTrue();
        assertThat(dispatcher.dispatchCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_delivered_events_older_than_the_retention_window_WHEN_the_relay_runs_THEN_they_are_purged_from_the_outbox() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        for (int seq = 1; seq <= 3; seq++) {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(seq).payload("{}".getBytes()).build());
        }
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(2).pollInterval(Duration.ofMillis(10))
                .retention(Duration.ZERO).cleanupInterval(Duration.ofMillis(50)).build();
        WorkerPool pool = new WorkerPool(outbox, new RecordingDispatcher(), cfg);

        pool.start();
        try {
            // Delivered is not enough — the rows must actually leave the table, or the outbox grows forever.
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "an empty outbox, still holding " + outbox.statusCounts(),
                    () -> outbox.size() == 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_more_expired_rows_than_one_cleanup_batch_WHEN_cleanup_runs_THEN_a_single_pass_removes_them_all() {
        // With the defaults (1000 rows every 15 minutes) a cleanup that deletes one batch per interval
        // removes at most ~1.1 rows/s, so any steadier traffic makes the table grow without bound.
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, InMemoryOutbox.DEFAULT_MAX_ATTEMPTS, clock);
        int rows = 25;
        for (int i = 0; i < rows; i++) {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-" + i).aggregateType("Order").unsequenced().payload("{}".getBytes()).build());
        }
        outbox.all().forEach(row -> outbox.forceDone(row.id()));
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .retention(Duration.ofDays(1)).cleanupBatchSize(10).cleanupInterval(Duration.ofSeconds(2)).build();
        clock.advance(Duration.ofDays(2));
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher(), cfg).clock(clock).build();

        pool.start();
        try {
            // The first pass runs one interval in and the second one interval later: waiting less than
            // that second interval leaves room for exactly one pass.
            awaitUpTo(Duration.ofMillis(3_500),
                    () -> "every expired row gone after one pass, got " + outbox.size() + " left",
                    () -> outbox.size() == 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_delivery_that_never_completes_WHEN_the_lease_expires_THEN_the_event_is_claimed_again_and_delivered() {
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, InMemoryOutbox.DEFAULT_MAX_ATTEMPTS, clock);
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        AtomicInteger attempts = new AtomicInteger();
        // First attempt never settles — the relay instance that owned it is, from the outbox's point of
        // view, gone; the row would stay IN_FLIGHT forever without reclaim.
        OutboxDispatcher stallsOnce = record -> attempts.incrementAndGet() == 1
                ? new CompletableFuture<>()
                : CompletableFuture.completedFuture(null);
        Duration rowLease = Duration.ofSeconds(60);
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .rowLease(rowLease).reclaimInterval(Duration.ofMillis(50)).build();
        WorkerPool pool = new WorkerPool(outbox, stallsOnce, cfg);

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "the event to be claimed, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.IN_FLIGHT).size() == 1);
            clock.advance(rowLease.plusSeconds(1));
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "the reclaimed event to be delivered, got " + outbox.statusCounts()
                            + ", attempts:" + attempts.get(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }

        assertThat(attempts).hasValueGreaterThan(1);   // at-least-once: the stalled attempt was retried
    }

    @Test
    void GIVEN_a_backlog_and_a_metrics_adapter_WHEN_the_relay_runs_THEN_it_reports_the_backlog_its_age_and_the_live_workers() {
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, InMemoryOutbox.DEFAULT_MAX_ATTEMPTS, clock);
        // One chain: only its head is claimable, so the two successors stay PENDING no matter how many
        // workers run — a backlog that does not depend on claim timing.
        for (int seq = 1; seq <= 3; seq++) {
            outbox.insert(OutboxMessage.builder()
                    .aggregateId("order-1").aggregateType("Order").seq(seq).payload("{}".getBytes()).build());
        }
        clock.advance(Duration.ofSeconds(30));   // the backlog has been waiting half a minute
        RecordingMetrics metrics = new RecordingMetrics();
        // Nothing ever completes, so the backlog stays put and the reading is stable to assert.
        OutboxDispatcher stalls = record -> new CompletableFuture<>();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(2).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(50)).build();
        WorkerPool pool = WorkerPool.builder(outbox, stalls, cfg)
                .metrics(metrics)
                .clock(clock)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            // Wait for a *complete* reading taken after the head was claimed. Two things make a
            // partial one visible: the first reading is taken the instant the relay starts, which can
            // be before the head is claimed (all three rows still waiting), and a reading is three
            // separate gauge writes, so a tick can be caught half-written — every gauge must have
            // been set at least once before any of them is worth asserting.
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "a complete metrics reading of the claimed backlog, observed lag:" + metrics.lag()
                            + ", lagAgeSeconds:" + metrics.lagAgeSeconds()
                            + ", activeWorkers:" + metrics.activeWorkers()
                            + ", workerCycleAgeSeconds:" + metrics.workerCycleAgeSeconds()
                            + ", inFlight:" + outbox.byStatus(OutboxStatus.IN_FLIGHT).size(),
                    () -> outbox.byStatus(OutboxStatus.IN_FLIGHT).size() == 1
                            && metrics.lag() == 2
                            && metrics.lagAgeSeconds() >= 0
                            && metrics.activeWorkers() >= 0
                            && metrics.workerCycleAgeSeconds() >= 0);

            // Assert on the running relay, never after the stop: the gauges keep their latest reading,
            // and a metrics tick that races stop() reports the workers it finds already interrupted —
            // a truthful reading of a stopping relay, but not the one under test here.
            // The head is in flight; its two successors are still waiting, and have been for 30s.
            assertThat(metrics.lag()).isEqualTo(2);
            assertThat(metrics.lagAgeSeconds()).isEqualTo(30);
            assertThat(metrics.activeWorkers()).isEqualTo(2);
            // Both workers keep completing cycles against the same frozen clock used to stamp them, so
            // a healthy, busy relay reads exactly zero here — never a stale, ever-growing age.
            assertThat(metrics.workerCycleAgeSeconds()).isZero();
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_relay_never_started_WHEN_its_status_is_read_THEN_it_reports_stopped_with_no_live_workers() {
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(3).build();
        WorkerPool pool = new WorkerPool(new InMemoryOutbox(), new RecordingDispatcher(), cfg);

        RelayStatus status = pool.status();

        assertThat(status.state()).isEqualTo(RelayStatus.State.STOPPED);
        assertThat(status.workersConfigured()).isEqualTo(3);
        assertThat(status.workersAlive()).isZero();
        assertThat(status.oldestWorkerCycle()).isEmpty();
    }

    @Test
    void GIVEN_a_running_relay_WHEN_its_status_is_read_THEN_it_reports_every_worker_alive_and_progressing() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(2).instanceId("relay-under-test")
                .pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(outbox, new RecordingDispatcher(), cfg);
        // Truncated to millis: cycle timestamps are kept as epoch millis (§3.8), so a microsecond-precision
        // baseline taken in the same millisecond would sit after the cycle instant and fail spuriously.
        Instant beforeStart = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "every worker to have completed a cycle, got " + pool.status(),
                    () -> pool.status().workersAlive() == 2);

            RelayStatus status = pool.status();

            assertThat(status.instanceId()).isEqualTo("relay-under-test");
            assertThat(status.state()).isEqualTo(RelayStatus.State.RUNNING);
            assertThat(status.coordination()).isEqualTo(Coordination.SINGLE);
            assertThat(status.workersConfigured()).isEqualTo(2);
            assertThat(status.workersAlive()).isEqualTo(2);
            // Not before pool.start() was called: a worker's first cycle timestamp is set no earlier
            // than the moment its thread was started (§3.8), never left over from construction.
            assertThat(status.oldestWorkerCycle()).isPresent().get().satisfies(cycleAt ->
                    assertThat(cycleAt).isAfterOrEqualTo(beforeStart));
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_worker_thread_alive_but_stuck_failing_every_claim_WHEN_its_status_is_read_THEN_its_cycle_timestamp_does_not_advance() {
        // A live thread is not a working one: mark_only-on-success (§3.8) means a worker whose every
        // iteration throws before completing keeps its start-time cycle forever, even while its thread
        // stays alive and its uncaught-exception handler never fires (the exception is caught per
        // iteration inside runWorker, not escaping the thread).
        ControllableClock clock = ControllableClock.atEpochDay();
        OutboxStore alwaysThrows = new OutboxStore() {
            @Override
            public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
                throw new RuntimeException("simulated stuck claim");
            }

            @Override
            public void markDone(OutboxRecord claimed) {
            }

            @Override
            public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            }

            @Override
            public void markFailed(OutboxRecord claimed, String error) {
            }

            @Override
            public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
                return false;
            }

            @Override
            public int release(Collection<OutboxRecord> claimed) {
                return 0;
            }

            @Override
            public int reclaimExpiredLeases() {
                return 0;
            }

            @Override
            public int cleanup(Instant doneBefore, int batchSize) {
                return 0;
            }
        };
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = WorkerPool.builder(alwaysThrows, new RecordingDispatcher(), cfg)
                .clock(clock)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();
        Instant startedAt = clock.instant();

        pool.start();
        try {
            // The thread is alive from the first status() read onward; give it several failing
            // iterations to prove the timestamp really is pinned, not merely not-yet-updated.
            awaitUpTo(Duration.ofSeconds(20), () -> "the worker thread to be alive, got " + pool.status(),
                    () -> pool.status().workersAlive() == 1);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            RelayStatus status = pool.status();

            assertThat(status.workersAlive()).isEqualTo(1);
            assertThat(status.oldestWorkerCycle()).contains(startedAt);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_worker_stuck_failing_every_claim_WHEN_the_metrics_adapter_reads_THEN_the_cycle_age_gauge_climbs() {
        // The behaviour recordWorkerCycleAgeSeconds exists for: a relay running but not making progress
        // (HLD §7) must be visible as a single climbing gauge, not only inferred by correlating four
        // others. The clock is frozen except for the explicit advance below, so the reading is exact,
        // not merely "eventually positive".
        ControllableClock clock = ControllableClock.atEpochDay();
        OutboxStore alwaysThrows = new OutboxStore() {
            @Override
            public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
                throw new RuntimeException("simulated stuck claim");
            }

            @Override
            public void markDone(OutboxRecord claimed) {
            }

            @Override
            public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            }

            @Override
            public void markFailed(OutboxRecord claimed, String error) {
            }

            @Override
            public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
                return false;
            }

            @Override
            public int release(Collection<OutboxRecord> claimed) {
                return 0;
            }

            @Override
            public int reclaimExpiredLeases() {
                return 0;
            }

            @Override
            public int cleanup(Instant doneBefore, int batchSize) {
                return 0;
            }
        };
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(alwaysThrows, new RecordingDispatcher(), cfg)
                .metrics(metrics)
                .clock(clock)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            // A first, unstuck reading: the clock has not moved since the worker's start-time stamp.
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "a first reading of a not-yet-stuck worker, got " + metrics.workerCycleAgeSeconds(),
                    () -> metrics.workerCycleAgeSeconds() == 0);

            clock.advance(Duration.ofSeconds(45));   // the worker has been failing to progress ever since

            awaitUpTo(Duration.ofSeconds(20),
                    () -> "the cycle-age gauge to reflect 45s of no progress, got " + metrics.workerCycleAgeSeconds(),
                    () -> metrics.workerCycleAgeSeconds() == 45);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_long_cleanup_pass_WHEN_it_runs_THEN_the_relays_other_jobs_keep_their_cadence() throws InterruptedException {
        // A pass clears the whole retention backlog (§3.7), which on a large outbox takes minutes. The
        // lease heartbeat, the pause refresh and the lease reclaim must not wait for it: a bucket lease
        // left unrenewed that long expires, and the instance stops delivering.
        CountDownLatch cleanupEntered = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        SlowCleanupStore store = new SlowCleanupStore(new InMemoryOutbox(), cleanupEntered, releaseCleanup);
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1)
                .reclaimInterval(Duration.ofMillis(20)).cleanupInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(store, new RecordingDispatcher(), cfg);

        pool.start();
        try {
            assertThat(cleanupEntered.await(20, TimeUnit.SECONDS)).as("a cleanup pass to start").isTrue();
            int reclaimsSoFar = store.reclaims();

            awaitUpTo(Duration.ofSeconds(20), () -> "lease reclaims to go on during the cleanup pass, got "
                            + (store.reclaims() - reclaimsSoFar),
                    () -> store.reclaims() >= reclaimsSoFar + 3);
        } finally {
            releaseCleanup.countDown();
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_slow_backlog_reading_WHEN_the_metrics_are_read_THEN_the_relays_other_jobs_keep_their_cadence() throws InterruptedException {
        // The backlog gauges count every PENDING row, which after an outage is the largest the outbox ever
        // gets: the reading slows down exactly when the backlog is worth seeing. The lease heartbeat, the
        // pause refresh and the lease reclaim must not wait for it, for the same reason as for cleanup.
        CountDownLatch readingEntered = new CountDownLatch(1);
        CountDownLatch releaseReading = new CountDownLatch(1);
        SlowLagStore store = new SlowLagStore(new InMemoryOutbox(), readingEntered, releaseReading);
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1)
                .reclaimInterval(Duration.ofMillis(20)).metricsInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = WorkerPool.builder(store, new RecordingDispatcher(), cfg).metrics(new RecordingMetrics()).build();

        pool.start();
        try {
            assertThat(readingEntered.await(20, TimeUnit.SECONDS)).as("a backlog reading to start").isTrue();
            int reclaimsSoFar = store.reclaims();

            awaitUpTo(Duration.ofSeconds(20), () -> "lease reclaims to go on during the backlog reading, got "
                            + (store.reclaims() - reclaimsSoFar),
                    () -> store.reclaims() >= reclaimsSoFar + 3);
        } finally {
            releaseReading.countDown();
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_relay_reading_its_metrics_WHEN_it_stops_THEN_no_thread_of_the_relay_survives() {
        String instanceId = "ms-" + UUID.randomUUID().toString().substring(0, 8);
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).instanceId(instanceId)
                .metricsInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .metrics(new RecordingMetrics()).build();

        pool.start();
        pool.stop();

        awaitUpTo(Duration.ofSeconds(20), () -> "the relay's threads to end, got " + relayThreadNames(instanceId),
                () -> relayThreadNames(instanceId).isEmpty());
    }

    private static List<String> relayThreadNames(String instanceId) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.contains(instanceId))
                .toList();
    }

    @Test
    void GIVEN_a_database_that_is_down_WHEN_the_metrics_adapter_reads_THEN_the_in_process_gauges_still_report_the_stall() {
        // The outage the cycle-age gauge exists to show: every query fails, the backlog gauges included.
        // Those cannot be read, but the worker gauges come from the process itself, and an outage is
        // exactly when they must keep moving.
        ControllableClock clock = ControllableClock.atEpochDay();
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(new DatabaseDownStore(new InMemoryOutbox()), new RecordingDispatcher(), cfg)
                .metrics(metrics)
                .clock(clock)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "a first reading of the worker gauges, got activeWorkers:" + metrics.activeWorkers(),
                    () -> metrics.activeWorkers() == 1 && metrics.workerCycleAgeSeconds() == 0);

            clock.advance(Duration.ofSeconds(45));

            awaitUpTo(Duration.ofSeconds(20),
                    () -> "the cycle-age gauge to reflect 45s of no progress, got " + metrics.workerCycleAgeSeconds(),
                    () -> metrics.workerCycleAgeSeconds() == 45);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_database_that_keeps_failing_WHEN_the_relay_retries_THEN_it_slows_down_instead_of_hammering_it()
            throws InterruptedException {
        // Without a growing backoff a worker retries at pollInterval forever — here ~100 times a
        // second, each writing an ERROR with a stack trace, so an outage becomes a log flood on top
        // of itself (§3.1). The bound is deliberately loose: this pins the order of magnitude, not a
        // schedule, so it cannot go flaky on a slow machine.
        AlwaysFailingStore store = new AlwaysFailingStore(new InMemoryOutbox());
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .reclaimInterval(Duration.ofMillis(500)).build();
        WorkerPool pool = new WorkerPool(store, new RecordingDispatcher(), cfg);

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the worker to have tried at least once",
                    () -> store.claimAttempts() >= 1);
            Thread.sleep(1_000);

            // A fixed 10 ms retry would be ~100 attempts here; the backoff reaches its 500 ms cap
            // (reclaimInterval) after six doublings, so a handful is what a second buys.
            assertThat(store.claimAttempts()).isLessThan(20);
            // ...and it must still be retrying: backing off is not the same as giving up, or the
            // relay would never notice the database coming back.
            int soFar = store.claimAttempts();
            awaitUpTo(Duration.ofSeconds(20), () -> "the worker to keep retrying after backing off",
                    () -> store.claimAttempts() > soFar);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_shutdown_in_progress_WHEN_its_status_is_read_THEN_it_is_reported_as_draining_not_stopped() {
        // Deliberately latch-driven, not timing-driven: a worker is parked inside claimBatch() until
        // released, so the window in which stop() is mid-join is fully under the test's control —
        // this is the one status a caller must be able to tell apart from a hard STOPPED (§3.8), since
        // an application draining an instance out of a load balancer must not report it as a failure.
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        OutboxStore parksOnClaim = new OutboxStore() {
            @Override
            public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    // interrupt() is exactly how stop() wakes this worker; clear the flag and hold the
                    // window open a little longer so the assertion below cannot race the actual exit.
                    Thread.interrupted();
                    try {
                        Thread.sleep(200);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
                return List.of();
            }

            @Override
            public void markDone(OutboxRecord claimed) {
            }

            @Override
            public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            }

            @Override
            public void markFailed(OutboxRecord claimed, String error) {
            }

            @Override
            public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
                return false;
            }

            @Override
            public int release(Collection<OutboxRecord> claimed) {
                return 0;
            }

            @Override
            public int reclaimExpiredLeases() {
                return 0;
            }

            @Override
            public int cleanup(Instant doneBefore, int batchSize) {
                return 0;
            }
        };
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = WorkerPool.builder(parksOnClaim, new RecordingDispatcher(), cfg)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            entered.await();   // the worker is now parked inside claimBatch()

            Thread stopper = new Thread(pool::stop);
            stopper.start();
            try {
                awaitUpTo(Duration.ofSeconds(5), () -> "status to report a draining shutdown, got " + pool.status(),
                        () -> pool.status().state() == RelayStatus.State.STOPPING);
                assertThat(pool.status().state()).isEqualTo(RelayStatus.State.STOPPING);
            } finally {
                release.countDown();
                stopper.join(TimeUnit.SECONDS.toMillis(20));
            }

            assertThat(pool.status().state()).isEqualTo(RelayStatus.State.STOPPED);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while awaiting the worker to park", e);
        }
    }

    @Test
    void GIVEN_a_stopped_relay_WHEN_its_status_is_read_after_shutdown_THEN_no_worker_is_reported_alive() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(2).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(outbox, new RecordingDispatcher(), cfg);
        pool.start();
        awaitUpTo(Duration.ofSeconds(20), () -> "every worker to have started", () -> pool.status().workersAlive() == 2);

        pool.stop();

        RelayStatus status = pool.status();
        assertThat(status.state()).isEqualTo(RelayStatus.State.STOPPED);
        assertThat(status.workersAlive()).isZero();
        assertThat(status.oldestWorkerCycle()).isEmpty();
    }

    @Test
    void GIVEN_a_permanently_failing_dispatch_WHEN_the_relay_runs_THEN_it_reports_the_row_as_failed() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        RecordingDispatcher dispatcher = new RecordingDispatcher().failAll(false);   // permanent
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .metrics(metrics)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "failed:" + metrics.failed(), () -> metrics.failed() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_backoff_of_its_own_WHEN_a_dispatch_fails_retriably_THEN_the_row_waits_the_delay_it_returns() {
        ControllableClock clock = ControllableClock.atEpochDay();
        InMemoryOutbox outbox = new InMemoryOutbox(BUCKETS, InMemoryOutbox.DEFAULT_MAX_ATTEMPTS, clock);
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        Duration delay = Duration.ofMinutes(7);
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = WorkerPool.builder(outbox, new RecordingDispatcher().failAll(true), cfg)
                .backoff(attempts -> delay)
                .build();

        pool.start();
        try {
            // The clock stands still, so the row stays scheduled for later and is not claimed again.
            awaitUpTo(Duration.ofSeconds(20), () -> "nextAttemptAt:" + nextAttemptAt(outbox),
                    () -> nextAttemptAt(outbox) != null);
        } finally {
            pool.stop();
        }

        assertThat(nextAttemptAt(outbox)).isEqualTo(clock.instant().plus(delay));
    }

    private static Instant nextAttemptAt(InMemoryOutbox outbox) {
        return outbox.findById(1).orElseThrow().nextAttemptAt();
    }

    @Test
    void GIVEN_a_chain_stuck_behind_a_failure_WHEN_the_relay_reports_metrics_THEN_the_blocked_rows_are_counted_apart() {
        InMemoryOutbox outbox = new InMemoryOutbox();
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(2).payload("{}".getBytes()).build());
        RecordingDispatcher dispatcher = new RecordingDispatcher().failAll(false);   // permanent
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(outbox, dispatcher, cfg)
                .metrics(metrics)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            // The backlog gauge keeps counting the same row, on purpose: it is an undelivered event and
            // hiding it would report an empty outbox while the aggregate is stalled. What the two
            // readings together say is "everything still waiting is waiting on a failure", a different
            // incident from a relay that cannot keep up, and one that needs a different response.
            //
            // Both gauges are sampled one after the other inside the same metrics tick, so a tick that
            // lands while the row is failing can pair a lag read from before the failure with a blocked
            // count from after it. Wait for the pair to settle instead of for either half alone.
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "blocked:" + metrics.blocked() + ", lag:" + metrics.lag(),
                    () -> metrics.blocked() == 1 && metrics.lag() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_the_stores_failed_count_drops_WHEN_the_relay_reads_it_again_THEN_the_reported_value_drops_too() {
        // The property a tally-of-events implementation cannot have: a live read must be able to go
        // down, exactly as it would once an operator resolves a stuck row (moved out of FAILED,
        // LLD-core §1.2) — a count that only ever grows would misreport a resolved incident forever.
        StubFailedCountStore store = new StubFailedCountStore(new InMemoryOutbox());
        store.setFailedCount(3);
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(store, new RecordingDispatcher(), cfg)
                .metrics(metrics)
                .bucketSource(BucketSource.embedded(BUCKETS))
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "failed:" + metrics.failed(), () -> metrics.failed() == 3);

            store.setFailedCount(0);
            awaitUpTo(Duration.ofSeconds(20), () -> "failed:" + metrics.failed(), () -> metrics.failed() == 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_the_bucket_sources_uncovered_count_changes_WHEN_the_relay_reads_it_again_THEN_it_reports_the_new_value() {
        StubUncoveredBucketsSource buckets = new StubUncoveredBucketsSource(BUCKETS);
        buckets.setUncoveredBuckets(2);
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(20)).build();
        WorkerPool pool = WorkerPool.builder(new InMemoryOutbox(), new RecordingDispatcher(), cfg)
                .metrics(metrics)
                .bucketSource(buckets)
                .build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "uncoveredBuckets:" + metrics.uncoveredBuckets(),
                    () -> metrics.uncoveredBuckets() == 2);

            // Coverage stalls resolve (a heartbeat rebalances, or an operator scales the fleet) — the
            // reported value must follow, not stick at whatever it first observed.
            buckets.setUncoveredBuckets(0);
            awaitUpTo(Duration.ofSeconds(20), () -> "uncoveredBuckets:" + metrics.uncoveredBuckets(),
                    () -> metrics.uncoveredBuckets() == 0);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_no_metrics_adapter_WHEN_the_relay_runs_THEN_the_backlog_is_never_queried() {
        CountingStore store = new CountingStore(new InMemoryOutbox());
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1).pollInterval(Duration.ofMillis(10))
                .metricsInterval(Duration.ofMillis(10)).build();
        WorkerPool pool = new WorkerPool(store, new RecordingDispatcher(), cfg);   // metrics: the no-op default

        pool.start();
        try {
            // 20 poll cycles at a 10ms interval leave ample room for a 10ms metrics tick to have fired.
            awaitUpTo(Duration.ofSeconds(20),
                    () -> "20 poll cycles, reached only " + store.claims(),
                    () -> store.claims() >= 20);
        } finally {
            pool.stop();
        }

        // An outbox nobody is watching must not pay for the gauges — not even one query.
        assertThat(store.lagQueries()).isZero();
    }

    @Test
    void GIVEN_a_publish_the_broker_never_answers_WHEN_the_worker_waits_for_it_THEN_it_claims_no_more_often_than_an_idle_one()
            throws InterruptedException {
        // A slow or unreachable broker keeps a send in flight for up to delivery.timeout.ms. Waiting for
        // it is the draining case, and it must not re-query the database every few milliseconds for the
        // whole outage: the claim load stays bounded by the idle ramp, floor to pollInterval (§3.1).
        InMemoryOutbox outbox = new InMemoryOutbox();
        CountingStore store = new CountingStore(outbox);
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        OutboxDispatcher stalls = record -> new CompletableFuture<>();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofMillis(10)).pollInterval(Duration.ofMillis(100))
                .build();
        WorkerPool pool = new WorkerPool(store, stalls, cfg);

        pool.start();
        int claimsDuringTheWait;
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the row in flight",
                    () -> outbox.byStatus(OutboxStatus.IN_FLIGHT).size() == 1);
            int before = store.claims();
            Thread.sleep(1000);
            claimsDuringTheWait = store.claims() - before;
        } finally {
            pool.stop();
        }

        // Climbing 10, 20, 40, 80 ms and then 100 ms (+20% jitter) is about 13 claims in a second; a
        // claim every 5 ms is about 200.
        assertThat(claimsDuringTheWait).isBetween(1, 20);
    }

    @Test
    void GIVEN_a_worker_waiting_on_a_publish_the_broker_never_answers_WHEN_a_wakeup_arrives_THEN_it_claims_the_new_row_at_once()
            throws InterruptedException {
        // Spacing out a draining worker's claims must not cost the wakeup its point: a signal says a row
        // was just written, and the worker claims on its next cycle instead of when its ramp comes round.
        InMemoryOutbox outbox = new InMemoryOutbox();
        String stalled = "order-1";
        String fresh = "order-2";
        outbox.insert(OutboxMessage.builder()
                .aggregateId(stalled).aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        OutboxDispatcher stallsOne = record -> stalled.equals(record.aggregateId().value())
                ? new CompletableFuture<>()
                : CompletableFuture.completedFuture(null);
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1)
                .pollIntervalFloor(Duration.ofSeconds(30)).pollInterval(Duration.ofSeconds(30)).build();
        RecordingWakeupSource wakeup = new RecordingWakeupSource();
        WorkerPool pool = WorkerPool.builder(outbox, stallsOne, cfg).wakeupSource(wakeup).build();

        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(20), () -> "the stalled row in flight",
                    () -> outbox.byStatus(OutboxStatus.IN_FLIGHT).size() == 1);
            Thread.sleep(300);   // the empty claim after it has run: the next one is 30 seconds away
            outbox.insert(OutboxMessage.builder()
                    .aggregateId(fresh).aggregateType("Order").seq(1).payload("{}".getBytes()).build());

            wakeup.signalAll();

            awaitUpTo(Duration.ofSeconds(10),
                    () -> "the new row delivered, got " + outbox.statusCounts(),
                    () -> outbox.byStatus(OutboxStatus.DONE).size() == 1);
        } finally {
            pool.stop();
        }
    }

    @Test
    void GIVEN_a_relay_that_polls_at_most_once_a_second_WHEN_events_keep_arriving_THEN_none_of_them_waits_that_long() {
        // The whole point of the adaptive idle backoff: the configured interval bounds what the first
        // row after a quiet stretch waits, not what every row of a live stream waits. With a 3s
        // ceiling and a 5ms floor, a worker that keeps finding work must keep discovering it in
        // milliseconds; one that never came back to the floor would make each row wait seconds.
        InMemoryOutbox outbox = new InMemoryOutbox();
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayConfig cfg = RelayConfig.builder()
                .bucketCount(BUCKETS).workersPerInstance(1)
                .pollInterval(Duration.ofSeconds(3)).pollIntervalFloor(Duration.ofMillis(5))
                .build();
        WorkerPool pool = new WorkerPool(outbox, dispatcher, cfg);

        pool.start();
        try {
            for (int seq = 1; seq <= 6; seq++) {
                int delivered = seq;
                outbox.insert(OutboxMessage.builder()
                        .aggregateId("order-1").aggregateType("Order").seq(seq)
                        .payload(("p-" + seq).getBytes()).build());
                // The first row arrives into a worker that has been idle since startup, so it may
                // legitimately wait the ceiling; every later one follows a claim that found work.
                Duration budget = seq == 1 ? Duration.ofSeconds(10) : Duration.ofSeconds(1);
                awaitUpTo(budget,
                        () -> "event " + delivered + " delivered, got " + outbox.statusCounts(),
                        () -> outbox.byStatus(OutboxStatus.DONE).size() == delivered);
            }
        } finally {
            pool.stop();
        }

        assertThat(dispatcher.dispatchCount()).isEqualTo(6);
    }

    /** Delegates every call to a real {@link InMemoryOutbox}; each subclass bends exactly one of them. */
    private abstract static class DelegatingStore implements OutboxStore {
        private final InMemoryOutbox delegate;

        DelegatingStore(InMemoryOutbox delegate) {
            this.delegate = delegate;
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            return delegate.claimBatch(buckets, workerId, lease, batchSize);
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            delegate.markDone(claimed);
        }

        @Override
        public void markDoneBatch(Collection<OutboxRecord> claimed) {
            delegate.markDoneBatch(claimed);
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            delegate.markForRetry(claimed, error, retryDelay);
        }

        @Override
        public void markFailed(OutboxRecord claimed, String error) {
            delegate.markFailed(claimed, error);
        }

        @Override
        public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
            return delegate.markDiscarded(claimed, reason, error);
        }

        @Override
        public int release(Collection<OutboxRecord> claimed) {
            return delegate.release(claimed);
        }

        @Override
        public int reclaimExpiredLeases() {
            return delegate.reclaimExpiredLeases();
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            return delegate.cleanup(doneBefore, batchSize);
        }

        @Override
        public Optional<LagSnapshot> lag() {
            return delegate.lag();
        }

        @Override
        public OptionalLong failedCount() {
            return delegate.failedCount();
        }
    }

    private static final class ReclaimFails extends DelegatingStore {
        ReclaimFails(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public int reclaimExpiredLeases() {
            throw new IllegalStateException("simulated reclaim failure");
        }
    }

    /** A database that refuses the first {@code refusals} attempts to record a failed publish. */
    private static final class RetryUnwritable extends DelegatingStore {
        static final String REFUSED = "simulated failure recording a failed publish";
        private final AtomicInteger refusalsLeft;

        RetryUnwritable(InMemoryOutbox delegate, int refusals) {
            super(delegate);
            this.refusalsLeft = new AtomicInteger(refusals);
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration delay) {
            if (refusalsLeft.getAndDecrement() > 0) {
                throw new RuntimeException(REFUSED);
            }
            super.markForRetry(claimed, error, delay);
        }
    }

    /** A database that refuses the first two reclaims and the first two cleanups, then recovers. */
    private static final class MaintenanceRefusedTwice extends DelegatingStore {
        private final AtomicInteger reclaims = new AtomicInteger();
        private final AtomicInteger cleanups = new AtomicInteger();

        MaintenanceRefusedTwice(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public int reclaimExpiredLeases() {
            if (reclaims.incrementAndGet() <= 2) {
                throw new RuntimeException("simulated failure reclaiming expired leases");
            }
            return super.reclaimExpiredLeases();
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            if (cleanups.incrementAndGet() <= 2) {
                throw new RuntimeException("simulated failure deleting old events");
            }
            return super.cleanup(doneBefore, batchSize);
        }
    }

    /** A database that refuses to record a delivery, and only that: every other write goes through. */
    private static final class DoneUnwritable extends DelegatingStore {

        DoneUnwritable(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            throw new RuntimeException("simulated failure recording a delivery");
        }

        @Override
        public void markDoneBatch(Collection<OutboxRecord> claimed) {
            throw new RuntimeException("simulated failure recording a delivery");
        }
    }

    /** A database whose claim works once and then always fails, while every other write goes through. */
    private static final class ClaimsOnlyOnce extends DelegatingStore {
        private final AtomicBoolean claimed = new AtomicBoolean();

        ClaimsOnlyOnce(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            if (claimed.getAndSet(true)) {
                throw new RuntimeException("simulated claim timeout");
            }
            return super.claimBatch(buckets, workerId, lease, batchSize);
        }
    }

    /** Counts how often the relay claimed work and how often it read the lag gauge. */
    private static final class CountingStore extends DelegatingStore {
        private final AtomicInteger claims = new AtomicInteger();
        private final AtomicInteger lagQueries = new AtomicInteger();

        CountingStore(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            claims.incrementAndGet();
            return super.claimBatch(buckets, workerId, lease, batchSize);
        }

        @Override
        public Optional<LagSnapshot> lag() {
            lagQueries.incrementAndGet();
            return super.lag();
        }

        int claims() {
            return claims.get();
        }

        int lagQueries() {
            return lagQueries.get();
        }
    }

    /** A database that is down: every claim throws, and the attempts are counted. */
    private static final class AlwaysFailingStore extends DelegatingStore {
        private final AtomicInteger claimAttempts = new AtomicInteger();

        AlwaysFailingStore(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            claimAttempts.incrementAndGet();
            throw new RuntimeException("simulated database outage");
        }

        int claimAttempts() {
            return claimAttempts.get();
        }
    }

    /** A cleanup pass that lasts until the test releases it, and a count of the lease reclaims. */
    private static final class SlowCleanupStore extends DelegatingStore {
        private final CountDownLatch entered;
        private final CountDownLatch release;
        private final AtomicInteger reclaims = new AtomicInteger();

        SlowCleanupStore(InMemoryOutbox delegate, CountDownLatch entered, CountDownLatch release) {
            super(delegate);
            this.entered = entered;
            this.release = release;
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }

        @Override
        public int reclaimExpiredLeases() {
            reclaims.incrementAndGet();
            return super.reclaimExpiredLeases();
        }

        int reclaims() {
            return reclaims.get();
        }
    }

    /** A backlog reading that lasts until the test releases it, and a count of the lease reclaims. */
    private static final class SlowLagStore extends DelegatingStore {
        private final CountDownLatch entered;
        private final CountDownLatch release;
        private final AtomicInteger reclaims = new AtomicInteger();

        SlowLagStore(InMemoryOutbox delegate, CountDownLatch entered, CountDownLatch release) {
            super(delegate);
            this.entered = entered;
            this.release = release;
        }

        @Override
        public Optional<LagSnapshot> lag() {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return super.lag();
        }

        @Override
        public int reclaimExpiredLeases() {
            reclaims.incrementAndGet();
            return super.reclaimExpiredLeases();
        }

        int reclaims() {
            return reclaims.get();
        }
    }

    /** A database that is unreachable for every query, the backlog readings included. */
    private static final class DatabaseDownStore extends DelegatingStore {

        DatabaseDownStore(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            throw new RuntimeException("simulated database outage");
        }

        @Override
        public Optional<LagSnapshot> lag() {
            throw new RuntimeException("simulated database outage");
        }

        @Override
        public OptionalLong failedCount() {
            throw new RuntimeException("simulated database outage");
        }
    }

    /** Lets the first claim kill its worker thread with an {@link Error}, then behaves normally. */
    private static final class CrashingOnceStore extends DelegatingStore {
        private final AtomicBoolean crashed = new AtomicBoolean();

        CrashingOnceStore(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            if (crashed.compareAndSet(false, true)) {
                throw new Error("simulated fatal failure while claiming");
            }
            return super.claimBatch(buckets, workerId, lease, batchSize);
        }

        boolean crashed() {
            return crashed.get();
        }
    }

    /** Reports whatever {@code failedCount} was last set to, independent of the delegate's own rows. */
    private static final class StubFailedCountStore extends DelegatingStore {
        private final AtomicLong failedCount = new AtomicLong();

        StubFailedCountStore(InMemoryOutbox delegate) {
            super(delegate);
        }

        @Override
        public OptionalLong failedCount() {
            return OptionalLong.of(failedCount.get());
        }

        void setFailedCount(long value) {
            failedCount.set(value);
        }
    }

    /** Reports whatever {@code uncoveredBuckets} was last set to; owns every bucket unconditionally. */
    private static final class StubUncoveredBucketsSource implements BucketSource {
        private final Set<Integer> all;
        private final AtomicInteger uncovered = new AtomicInteger();

        StubUncoveredBucketsSource(int bucketCount) {
            all = new HashSet<>();
            for (int b = 0; b < bucketCount; b++) {
                all.add(b);
            }
        }

        @Override
        public Set<Integer> ownedBuckets() {
            return all;
        }

        @Override
        public OptionalInt uncoveredBuckets() {
            return OptionalInt.of(uncovered.get());
        }

        void setUncoveredBuckets(int value) {
            uncovered.set(value);
        }
    }

    /**
     * A real, in-memory {@link BucketSource} that counts what a test needs to tell two behaviours apart
     * — {@link #release()} calls and ownership reads — and can be made to fail its reads or its
     * heartbeat, as a lease query against an unreachable database does. No mocks.
     */
    /** Holds every publish until the test completes it, in dispatch order. */
    private static final class HeldDispatcher implements OutboxDispatcher {
        private final List<CompletableFuture<Void>> held = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> dispatch(OutboxRecord record) {
            CompletableFuture<Void> ack = new CompletableFuture<>();
            held.add(ack);
            return ack;
        }

        void ack(int index) {
            held.get(index).complete(null);
        }
    }

    /**
     * Puts the two acks where the race is: the first on the claim of a cycle that finds nothing new, so
     * that cycle's flush writes it; the second while that write runs, after the queue was emptied.
     */
    private static final class AckDuringWrite implements OutboxStore {
        private final OutboxStore delegate;
        private final HeldDispatcher dispatcher;
        private final AtomicInteger claims = new AtomicInteger();
        private final AtomicBoolean secondAcked = new AtomicBoolean();

        AckDuringWrite(OutboxStore delegate, HeldDispatcher dispatcher) {
            this.delegate = delegate;
            this.dispatcher = dispatcher;
        }

        @Override
        public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
            List<OutboxRecord> claimed = delegate.claimBatch(buckets, workerId, lease, batchSize);
            if (claims.incrementAndGet() == 2) {
                dispatcher.ack(0);
            }
            return claimed;
        }

        @Override
        public void markDone(OutboxRecord claimed) {
            delegate.markDone(claimed);
            if (secondAcked.compareAndSet(false, true)) {
                dispatcher.ack(1);
            }
        }

        @Override
        public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
            delegate.markForRetry(claimed, error, retryDelay);
        }

        @Override
        public void markFailed(OutboxRecord claimed, String error) {
            delegate.markFailed(claimed, error);
        }

        @Override
        public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
            return delegate.markDiscarded(claimed, reason, error);
        }

        @Override
        public int release(Collection<OutboxRecord> claimed) {
            return delegate.release(claimed);
        }

        @Override
        public int reclaimExpiredLeases() {
            return delegate.reclaimExpiredLeases();
        }

        @Override
        public int cleanup(Instant doneBefore, int batchSize) {
            return delegate.cleanup(doneBefore, batchSize);
        }
    }

    /** A heartbeat blocked in I/O that ignores the interrupt, as pgjdbc's socket reads do. */
    private static final class UninterruptibleHeartbeat implements BucketSource {
        private final Set<Integer> all = new HashSet<>();
        private final CountDownLatch inHeartbeat = new CountDownLatch(1);
        private final CountDownLatch finishHeartbeat = new CountDownLatch(1);
        private final List<String> events = new CopyOnWriteArrayList<>();

        UninterruptibleHeartbeat(int bucketCount) {
            for (int b = 0; b < bucketCount; b++) {
                all.add(b);
            }
        }

        @Override
        public Set<Integer> ownedBuckets() {
            return all;
        }

        @Override
        public void heartbeat() {
            inHeartbeat.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    finishHeartbeat.await();
                    break;
                } catch (InterruptedException ignoredLikeSocketIo) {
                    interrupted = true;
                }
            }
            events.add("heartbeat finished");
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void release() {
            events.add("released");
        }
    }

    private static final class RecordingBucketSource implements BucketSource {
        private final Set<Integer> all;
        private final AtomicInteger releaseCalls = new AtomicInteger();
        private final AtomicInteger ownershipReads = new AtomicInteger();
        private final AtomicInteger failedReads = new AtomicInteger();
        private volatile boolean failReads;
        private volatile boolean failHeartbeat;

        RecordingBucketSource(int bucketCount) {
            all = new HashSet<>();
            for (int b = 0; b < bucketCount; b++) {
                all.add(b);
            }
        }

        @Override
        public Set<Integer> ownedBuckets() {
            ownershipReads.incrementAndGet();
            if (failReads) {
                failedReads.incrementAndGet();
                throw new IllegalStateException("reading owned buckets failed");
            }
            return all;
        }

        @Override
        public void heartbeat() {
            if (failHeartbeat) {
                throw new IllegalStateException("renewing the bucket leases failed");
            }
        }

        void failReads(boolean failing) {
            this.failReads = failing;
        }

        void failHeartbeat(boolean failing) {
            this.failHeartbeat = failing;
        }

        int ownershipReads() {
            return ownershipReads.get();
        }

        int failedReads() {
            return failedReads.get();
        }

        @Override
        public void release() {
            releaseCalls.incrementAndGet();
        }

        int releaseCalls() {
            return releaseCalls.get();
        }
    }

    /**
     * A {@link WakeupSource} a test signals through by hand, standing in for the write-side emission a
     * {@code pg_notify} adapter would carry (that end is covered against a real database in
     * {@code PgNotifyWakeupIT}).
     */
    private static final class RecordingWakeupSource implements WakeupSource {
        private final AtomicInteger startCalls = new AtomicInteger();
        private final AtomicInteger stopCalls = new AtomicInteger();
        private volatile Listener listener;

        @Override
        public void start(Listener listener) {
            this.listener = listener;
            startCalls.incrementAndGet();
        }

        @Override
        public void stop() {
            stopCalls.incrementAndGet();
        }

        void signal(int bucket) {
            listener.wake(bucket);
        }

        void signalAll() {
            listener.wakeAll();
        }

        int startCalls() {
            return startCalls.get();
        }

        int stopCalls() {
            return stopCalls.get();
        }
    }

    /** A real, mutable {@link RelayControlSource} for tests — no scheduled refresh, set directly. */
    private static class MutableControlSource implements RelayControlSource {
        private volatile boolean wholeRelayPaused;
        private final Set<Integer> pausedBuckets = ConcurrentHashMap.newKeySet();

        void setWholeRelayPaused(boolean paused) {
            this.wholeRelayPaused = paused;
        }

        void pauseBucket(int bucket) {
            pausedBuckets.add(bucket);
        }

        @Override
        public boolean wholeRelayPaused() {
            return wholeRelayPaused;
        }

        @Override
        public boolean bucketPaused(int bucket) {
            return pausedBuckets.contains(bucket);
        }
    }

    /**
     * Waits for {@code condition}, and on timeout fails naming what was awaited and what was actually
     * observed — {@code expected} is a supplier so it can render live state at the moment of failure.
     * A bare "condition not met" is what turns a timing flake into a mystery; worse, a caller that
     * asserts the same state afterwards reports the mismatch, not the timeout that caused it.
     */
    private static void awaitUpTo(Duration timeout, Supplier<String> expected, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            if (condition.getAsBoolean()) {
                return;
            }
            if (System.nanoTime() >= deadline) {   // checked after the condition: never time out unseen
                throw new AssertionError("Timed out after " + timeout + " awaiting " + expected.get());
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting " + expected.get(), e);
            }
        }
    }

    @Test
    void GIVEN_a_short_instance_id_WHEN_a_worker_is_named_THEN_the_full_relay_form_is_kept() {
        assertThat(WorkerPool.workerId("pod-a", 3)).isEqualTo("tandem-relay-pod-a-w3");
    }

    @Test
    void GIVEN_a_64_character_instance_id_WHEN_a_worker_is_named_THEN_it_fits_the_column_and_keeps_the_id_tail() {
        String instanceId = "x".repeat(50) + "abcdefghijklmn";

        String workerId = WorkerPool.workerId(instanceId, 12);

        assertThat(workerId).hasSizeLessThanOrEqualTo(WorkerPool.LOCKED_BY_MAX_LENGTH);
        assertThat(workerId).endsWith("-w12");
        assertThat(workerId).contains("abcdefghijklmn");
    }

    @Test
    void GIVEN_an_instance_id_just_too_long_for_the_full_form_WHEN_a_worker_is_named_THEN_it_keeps_the_whole_id() {
        String instanceId = "pod-" + "z".repeat(51);   // 55 characters: valid, yet the full form would be 71

        String workerId = WorkerPool.workerId(instanceId, 0);

        assertThat(workerId).hasSizeLessThanOrEqualTo(WorkerPool.LOCKED_BY_MAX_LENGTH);
        assertThat(workerId).isEqualTo(instanceId + "-w0");
    }

    @Test
    void GIVEN_a_long_instance_id_WHEN_two_workers_are_named_THEN_their_ids_stay_distinct() {
        String instanceId = "y".repeat(64);

        assertThat(WorkerPool.workerId(instanceId, 0)).isNotEqualTo(WorkerPool.workerId(instanceId, 1));
    }
}
