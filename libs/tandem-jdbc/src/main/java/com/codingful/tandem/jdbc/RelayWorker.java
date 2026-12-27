package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.core.port.StoppedDestination;
import com.codingful.tandem.core.port.TandemMetrics;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The cycle of one relay worker (LLD-jdbc §3.3/§3.4), extracted from the threading so it can be unit-tested
 * deterministically against {@code InMemoryOutbox} + {@code RecordingDispatcher}.
 *
 * <p>One {@link #cycle} marks DONE the rows acknowledged since the last one and then claims, both in one transaction
 * when the store is a {@link JdbcOutboxStore}, so the claim already sees the next row each of those acks freed: a busy
 * aggregate's next row goes out in the cycle that writes its predecessor's ack. A send that settles wakes the worker's
 * loop ({@link #onSettled}), so that cycle comes as soon as the ack does.
 *
 * <p>Per-aggregate ordering and the poison gate hold <b>structurally</b> (§3.4): the claim starts every aggregate's
 * rows at its chain's head and takes a run of consecutive rows from there (the head alone unless {@link #claimRun}
 * allows more; {@link WorkerPool} allows a run of 16 by default); a run's rows are sent one after another, each once
 * the previous one was acknowledged; and the aggregate's next row becomes claimable only once every row of the run has left IN_FLIGHT. So the worker overlaps up to
 * {@code batchSize} rows of <i>distinct</i> aggregates on one async dispatcher without any per-record await.
 *
 * <p><b>A destination that stops answering must not hold the others</b> (§3.4). A send unanswered for a second leaves
 * the {@code batchSize} window ({@link #giveBackSlowSlots}), within {@link #MAX_WINDOWS_IN_FLIGHT} of them in all, and
 * a row whose destination the dispatcher knows to have stopped is put off unsent ({@link #putOff}).
 *
 * <p><b>Completions never touch the database.</b> The dispatcher settles its futures on its own I/O thread (for Kafka,
 * the producer's single sender thread, which every worker's sends share), so the completion handler only enqueues
 * (acks into {@code acked}, failures into {@code failures}, rows a run never sent into {@code unsent}), and the queues
 * are drained by the worker's own loop ({@link #cycle} / {@link #flushFailures()}), where the JDBC writes happen. A
 * slow store can then never stall the dispatcher's I/O thread and, with it, every other in-flight send. The ordering
 * detector (§3.9) lives on the same side of that line, which is what lets it issue a database lookup and keeps its
 * watermarks unsynchronized.
 */
final class RelayWorker {

    private static final Logger LOG = System.getLogger(RelayWorker.class.getName());

    /** How long a send may go without an outcome before it gives its slot back: an ack normally takes milliseconds. */
    private static final long SLOW_NANOS = Duration.ofSeconds(1).toNanos();

    /** The most rows a worker holds IN_FLIGHT, slow sends included, as a multiple of {@code batchSize}. */
    static final int MAX_WINDOWS_IN_FLIGHT = 5;

    /** The shortest and the longest time a row waits when its destination has stopped (§3.6). */
    private static final Duration MIN_PUT_OFF = Duration.ofSeconds(1);
    private static final Duration MAX_PUT_OFF = Duration.ofMinutes(5);

    /** The rows woken in one statement: far more than a claim takes, and few enough to keep the statement short. */
    private static final int WAKE_CHUNK = 2_000;

    /** The rows put off that a worker remembers, to wake them: a few MB. */
    private static final int MOST_REMEMBERED = 50_000;

    /**
     * How long a destination is not asked about after asking failed: the loop would otherwise log it at every cycle.
     * Also how often the database is asked whether some row is put off.
     */
    private static final long ASK_AGAIN_NANOS = Duration.ofSeconds(1).toNanos();

    /** Tells the relay's discards from an operator's, whose reasons go in the same column. */
    private static final String DISCARD_REASON_PREFIX = "relay: ";

    private static final String HANDLER_FAILED = "Failure handler failed";
    private static final String ACTION_FAILED = "Discard action failed";

    private final OutboxStore store;
    private final OutboxDispatcher dispatcher;
    private final RelayConfig cfg;
    private final BackoffStrategy backoff;
    private final TandemMetrics metrics;
    private final Clock clock;
    private final String workerId;
    private final Supplier<Set<Integer>> ownedBuckets;

    // Rows claimed and not yet settled: a run's rows count from its claim until the run ends, or until it turns slow
    // and hands back all but the row being sent.
    private final AtomicInteger inFlight = new AtomicInteger();
    private final ConcurrentLinkedQueue<OutboxRecord> acked = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<FailedDispatch> failures = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<OutboxRecord> unsent = new ConcurrentLinkedQueue<>();

    // The runs behind inFlight, and the state of each, guarded by the lock. A lock and not a monitor: the dispatcher's
    // completion thread takes it too, and may be a virtual one, which a monitor would pin. For the same reason it is
    // held only for updates in memory.
    private final ReentrantLock runsLock = new ReentrantLock();
    private final Set<Run> runsInFlight = new LinkedHashSet<>();

    // Rows whose destination has stopped, waiting for their write. Worker-thread only.
    private final List<JdbcOutboxStore.PutOff> putOff = new ArrayList<>();

    // Those written, to wake them once their destination answers again (§3.6). Worker-thread only.
    private final RowsPutOff rowsPutOff;

    // Places claimed and not yet counted in a share of the rows put off, in fifths of a row. Worker-thread only.
    private int putOffPlacesOwed;

    // Whether some row is put off, as last seen, and when the database was last asked. Worker-thread only.
    private boolean someRowPutOff;
    private long askedForRowsPutOffAt;
    private boolean askedForRowsPutOff;

    // The destinations of those rows, for the metrics thread to read: replaced by the worker, never changed in place.
    private volatile Set<String> heldBackDestinations = Set.of();

    // Outcomes taken off the queues but not yet written. Worker-thread only, like the queues' consumer
    // side: a failed write keeps them for the next cycle instead of losing them (§3.4.1). The suspected
    // list belongs to the same batch: those rows were judged once and must not be judged again.
    private final List<OutboxRecord> unwrittenDone = new ArrayList<>();
    private final List<OutboxRecord> unreportedSuspects = new ArrayList<>();
    private final List<OutboxRecord> unreleased = new ArrayList<>();

    // Null when ordering detection is off (RelayConfig.orderViolationDetection): nothing is
    // allocated in that case. Otherwise touched only from this worker's own loop, never from a
    // completion thread, so it needs no synchronization (§3.9).
    private final PublishOrderWatermarks watermarks;

    // Coarse-grained throughput visibility independent of any metrics adapter, see recordProgress().
    private final AtomicLong outcomeCount = new AtomicLong();
    private final AtomicLong okCount = new AtomicLong();
    private final AtomicLong koCount = new AtomicLong();

    // Set once by the pool before the worker thread starts (and so before any dispatch), never changed afterwards.
    private Runnable settledSignal;
    private int maxRun = 1;
    private Executor runSender;

    // All three null when the pool has no failure handler: a failed row then blocks. Set with the ones above.
    private FailureHandler failureHandler;
    private DiscardGuard discardGuard;
    private BooleanSupplier stopBegun;

    // What to write for the failure at the head of the queue, kept until it is written so that a failed write repeats
    // only the write; null when it is not judged yet. Worker-thread only: a restarted thread sees it because the dying
    // one starts it.
    private Outcome judged;

    // How long after its claim a row may still be sent: the lease then leaves room for the whole send.
    private final long sendBudgetNanos;
    private final LongSupplier nanoTime;

    private volatile boolean stopping;

    /** A failed publish, captured on the completion thread and processed by {@link #flushFailures()}. */
    private record FailedDispatch(OutboxRecord record, Throwable error) {
    }

    /** The judgement of a failed row: a discard with its reason, or {@link #BLOCK}, which has none. */
    private record Outcome(String discardReason) {
        static final Outcome BLOCK = new Outcome(null);
    }

    // Backoff still stays *relative*, handed to the store to anchor on the DB clock (§3.2/§3.6). The
    // Clock below is used for exactly one thing, timestamping the ack instant for recordPublishLatency,
    // and must never be used to compute a locally-anchored retry deadline.
    RelayWorker(OutboxStore store, OutboxDispatcher dispatcher, RelayConfig cfg, BackoffStrategy backoff,
                TandemMetrics metrics, Clock clock, String workerId, Supplier<Set<Integer>> ownedBuckets) {
        this(store, dispatcher, cfg, backoff, metrics, clock, workerId, ownedBuckets, System::nanoTime);
    }

    /** For tests: also inject the elapsed time that sends and leases are measured by. */
    RelayWorker(OutboxStore store, OutboxDispatcher dispatcher, RelayConfig cfg, BackoffStrategy backoff,
                TandemMetrics metrics, Clock clock, String workerId, Supplier<Set<Integer>> ownedBuckets,
                LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.rowsPutOff = new RowsPutOff(MOST_REMEMBERED, nanoTime);
        this.store = store;
        this.dispatcher = dispatcher;
        this.cfg = cfg;
        this.backoff = backoff;
        this.metrics = metrics;
        this.clock = clock;
        this.workerId = workerId;
        this.ownedBuckets = ownedBuckets;
        this.watermarks = cfg.orderViolationDetection() ? new PublishOrderWatermarks() : null;
        this.sendBudgetNanos = sendBudget(cfg.rowLease(),
                Duration.ofMillis(dispatcher.deliveryTimeoutMillis().orElse(cfg.deliveryTimeoutMs())),
                Duration.ofMillis(dispatcher.maxBlockMillis().orElse(0))).toNanos();
    }

    /**
     * How long after its claim a row may still be sent: what the lease leaves once the longest send is set aside,
     * the time the call may block plus the delivery timeout that starts after it (§3.5). A lease with no room for
     * the blocking time ({@link WorkerPool} warns about it at start) leaves out that part alone, so rows still go out.
     */
    static Duration sendBudget(Duration rowLease, Duration deliveryTimeout, Duration maxBlock) {
        Duration afterDelivery = rowLease.minus(deliveryTimeout);
        return afterDelivery.compareTo(maxBlock) > 0 ? afterDelivery.minus(maxBlock) : afterDelivery;
    }

    /**
     * Run on the completion thread each time a run ends (with the default run of one row, each time a send settles),
     * after its outcomes are enqueued: the pool's wake of this worker's loop. It must not block.
     */
    void onSettled(Runnable signal) {
        this.settledSignal = signal;
    }

    /**
     * Claims up to {@code maxRun} consecutive rows of an aggregate at once and sends them one after another, each only
     * once the previous one was acknowledged. Takes effect with a {@link JdbcOutboxStore}; any other store claims one
     * row per aggregate. After a crash, the rows of a run that were acknowledged but not yet marked DONE are delivered
     * again: up to {@code maxRun} rows per aggregate, where a run of one leaves at most one.
     *
     * @param sender runs the send of a run's next row after an ack, off the dispatcher's completion thread
     */
    void claimRun(int maxRun, Executor sender) {
        this.maxRun = maxRun;
        this.runSender = sender;
    }

    /**
     * Asks {@code handler} what to do with a row whose retries are over, and lets {@code guard} limit its discards
     * (LLD-failure-handler §4). Not called: such a row becomes FAILED, and blocks its aggregate.
     *
     * @param stopBegun whether the pool has begun to stop this worker: true before the worker is interrupted, unlike
     *                  {@link #stopping}, so an interrupted handler is told from one that failed
     */
    void failureHandler(FailureHandler handler, DiscardGuard guard, BooleanSupplier stopBegun) {
        this.failureHandler = handler;
        this.discardGuard = guard;
        this.stopBegun = stopBegun;
    }

    /** What one cycle did: rows claimed, the capacity they were claimed with (0 if it did not claim), acks written. */
    record Cycle(int claimed, int capacity, int written) {
    }

    /**
     * One cycle: the acks received since the last one are marked DONE, then the worker claims up to its free capacity
     * and dispatches what it claimed. With a {@link JdbcOutboxStore} the two are one transaction
     * ({@link JdbcOutboxStore#markDoneAndClaim}); any other store gets the two calls in that order, one transaction
     * each. If the mark DONE throws, the acked rows stay for the next cycle and nothing is claimed (on a
     * {@link JdbcOutboxStore} the claim rolls back with it); the ordering detector runs strictly after the mark DONE
     * committed.
     *
     * <p>A cycle with acks to write claims even when the draining ramp says the claim is not due yet: the ramp exists
     * for claims that nothing has freed, and an ack is what frees its aggregate's next row (the same reason
     * {@link PollBackoff} makes the claim due after any settled outcome).
     *
     * @param claimDue whether this cycle claims, as {@link PollBackoff#claimDue()} told it
     */
    Cycle cycle(boolean claimDue) {
        long start = nanoTime.getAsLong();
        int busy = giveBackSlowSlots();
        drainAcked();
        int capacity = claimDue || !unwrittenDone.isEmpty() ? capacity(busy) : 0;
        Set<Integer> buckets = capacity > 0 ? ownedBuckets.get() : Set.of();
        if (buckets.isEmpty()) {
            return new Cycle(0, 0, writeDone());
        }
        if (!(store instanceof JdbcOutboxStore jdbcStore)) {
            int written = writeDone();
            long claimStart = nanoTime.getAsLong();
            List<OutboxRecord> batch = store.claimBatch(buckets, workerId, cfg.rowLease(), capacity);
            dispatch(batch, claimStart);
            return new Cycle(batch.size(), capacity, written);
        }
        List<OutboxRecord> batch = jdbcStore.markDoneAndClaim(unwrittenDone, buckets, workerId, cfg.rowLease(), capacity,
                maxRun, someRowPutOff(jdbcStore, start) ? putOffShare(capacity) : JdbcOutboxStore.ONE_GROUP);
        int written = unwrittenDone.size();
        List<OutboxRecord> suspected = written();
        dispatch(batch, start);
        reportRegressions(suspected);
        return new Cycle(batch.size(), capacity, written);
    }

    /**
     * How many rows may be claimed: the room left in the {@code batchSize} window by the rows that hold a slot, within
     * the ceiling on everything in flight.
     */
    private int capacity(int busy) {
        long ceiling = (long) MAX_WINDOWS_IN_FLIGHT * cfg.batchSize();
        return (int) Math.min(cfg.batchSize() - busy, ceiling - inFlight.get());
    }

    /**
     * Whether the claim must tell the rows put off from the others, which costs more than taking them in one group. The
     * database is asked once a second, because the rows may have been put off by another worker, or by this one before a
     * restart; a row this worker puts off counts at once. An answer out of date changes which rows a claim takes first,
     * never their order within an aggregate.
     */
    private boolean someRowPutOff(JdbcOutboxStore jdbcStore, long now) {
        if (!askedForRowsPutOff || now - askedForRowsPutOffAt >= ASK_AGAIN_NANOS) {
            someRowPutOff = jdbcStore.anyRowPutOff();
            askedForRowsPutOffAt = now;
            askedForRowsPutOff = true;
        }
        return someRowPutOff;
    }

    /**
     * How many of the places being claimed the rows put off have before the others: one in
     * {@link JdbcOutboxStore#PUT_OFF_PART}. The acks come back a few at a time, so most claims have fewer places than
     * that: what a claim is too small to give is carried to the next ones, or one of the two groups would get nothing.
     */
    private int putOffShare(int capacity) {
        putOffPlacesOwed += capacity;
        int share = putOffPlacesOwed / JdbcOutboxStore.PUT_OFF_PART;
        putOffPlacesOwed %= JdbcOutboxStore.PUT_OFF_PART;
        return share;
    }

    /**
     * Each run without an outcome for {@link #SLOW_NANOS} gives its slots back: the rows already acknowledged go to
     * the mark DONE, those not sent yet are released, and the row being sent stays in flight, outside the window, until
     * its outcome comes. A run waiting for {@link #runSender} rather than for an outcome has no such row, and ends.
     *
     * @return the rows still holding a slot
     */
    private int giveBackSlowSlots() {
        long now = nanoTime.getAsLong();
        int busy = 0;
        runsLock.lock();
        try {
            for (Run run : List.copyOf(runsInFlight)) {
                if (!run.slow && now - run.waitingSince > SLOW_NANOS) {
                    run.slow = true;
                    handBackAllButTheRowBeingSent(run);
                    if (!run.sending) {
                        runsInFlight.remove(run);
                    }
                }
                busy += run.slow ? 0 : run.held;
            }
        } finally {
            runsLock.unlock();
        }
        return busy;
    }

    /** Under {@link #runsLock}. */
    private void handBackAllButTheRowBeingSent(Run run) {
        List<OutboxRecord> neverSent = run.rows.subList(run.next, run.rows.size());
        acked.addAll(run.acked);
        unsent.addAll(neverSent);
        int handedBack = run.acked.size() + neverSent.size();
        run.acked.clear();
        run.next = run.rows.size();
        run.held -= handedBack;
        inFlight.addAndGet(-handedBack);
    }

    /**
     * Flush the acked rows accumulated across aggregates in one batched mark-DONE (§3.4.1), without claiming: the
     * stopping worker's last write. Judges the {@code seq} order they went out in on the way through (§3.9).
     *
     * <p>The queue is FIFO over the completion order, so draining it <i>is</i> the publish sequence,
     * which is the only place that sequence is ever observable, since the rows themselves are left
     * perfectly ordered in the table (HLD §8).
     *
     * <p>If the write throws, the batch is kept and written again, with any newer acks, on the next
     * call; the exception still propagates. Safe because each ack is fenced to its claim's lease
     * (§3.4.1): a write that arrives after the row was reclaimed updates nothing. Each row is judged by
     * the detector once, when it leaves the queue, never again on a retried write.
     */
    int flushDone() {
        drainAcked();
        return writeDone();
    }

    /** Takes the acks off the queue into the unwritten batch, judging their order once on the way (§3.9). */
    private void drainAcked() {
        OutboxRecord record;
        while ((record = acked.poll()) != null) {
            unwrittenDone.add(record);
            if (watermarks != null && watermarks.record(record) == PublishOrderWatermarks.Verdict.REGRESSED) {
                unreportedSuspects.add(record);
            }
        }
    }

    /** Marks the unwritten batch DONE on its own; returns how many rows it wrote. */
    private int writeDone() {
        int count = unwrittenDone.size();
        if (count == 0) {
            return 0;
        }
        store.markDoneBatch(unwrittenDone);
        reportRegressions(written());
        return count;
    }

    /** After a successful mark DONE: clears the batch and returns the rows the detector suspected. */
    private List<OutboxRecord> written() {
        List<OutboxRecord> suspected = List.copyOf(unreportedSuspects);
        unwrittenDone.clear();
        unreportedSuspects.clear();
        return suspected;
    }

    /**
     * The detector's lookups run strictly after the mark DONE: the detector is a diagnostic and must never be able to
     * leave a delivered row IN_FLIGHT waiting for a lease to expire. Normally an empty list, so they cost nothing on
     * the hot path.
     */
    private void reportRegressions(List<OutboxRecord> suspected) {
        for (OutboxRecord suspect : suspected) {
            reportIfRegression(suspect);
        }
    }

    /**
     * A run being sent: its rows in chain order, the next to send, and the rows acknowledged so far. Everything that
     * changes is guarded by {@link #runsLock}.
     */
    private static final class Run {
        final List<OutboxRecord> rows;
        final long sendDeadlineNanos;
        final List<OutboxRecord> acked = new ArrayList<>();
        int next;
        /** Rows this run still counts in {@link #inFlight}. */
        int held;
        /** Whether a row was handed to the dispatcher and has no outcome yet. */
        boolean sending;
        /** Since when the run has made no progress: its current send began, or its last one was acknowledged. */
        long waitingSince;
        /** It gave its slots back, and holds at most the row being sent. */
        boolean slow;

        Run(List<OutboxRecord> rows, long sendDeadlineNanos, long now) {
            this.rows = rows;
            this.held = rows.size();
            this.sendDeadlineNanos = sendDeadlineNanos;
            this.waitingSince = now;
        }
    }

    /**
     * A claimed batch split into runs: the rows of each aggregate in {@code id} order (the chain's order), the
     * aggregates in the order of their first row.
     */
    static List<List<OutboxRecord>> runsOf(List<OutboxRecord> batch) {
        List<OutboxRecord> sorted = new ArrayList<>(batch);
        sorted.sort(Comparator.comparingLong(OutboxRecord::id));
        Map<String, List<OutboxRecord>> byAggregate = new LinkedHashMap<>();
        for (OutboxRecord record : sorted) {
            byAggregate.computeIfAbsent(record.aggregateId().value(), a -> new ArrayList<>()).add(record);
        }
        return new ArrayList<>(byAggregate.values());
    }

    private void dispatch(List<OutboxRecord> batch, long claimStartNanos) {
        // The database stamped the lease at or after claimStartNanos, so the lease ends no earlier than this.
        long sendDeadline = claimStartNanos + sendBudgetNanos;
        List<List<OutboxRecord>> runs = runsOf(batch);
        boolean oneWentOut = false;
        for (int i = 0; i < runs.size(); i++) {
            List<OutboxRecord> rows = runs.get(i);
            int neverSentFrom = i;
            try {
                Optional<StoppedDestination> stopped = stopped(rows.get(0));
                if (stopped.isPresent()) {
                    putOff(rows, stopped.get());
                    continue;
                }
                Run run = begin(rows, sendDeadline);
                // A send may hold this thread (a producer waiting for metadata), and every later run of the batch waits
                // behind it. The first row not put off always goes out, so a budget shorter than the claim itself
                // cannot leave a worker claiming and releasing the same rows for ever.
                if (!oneWentOut || maySend(run)) {
                    oneWentOut = true;
                    neverSentFrom = i + 1;
                    send(run);
                } else {
                    endRun(run);
                }
            } catch (Error fatal) {
                releaseAfterFatal(runs.subList(neverSentFrom, runs.size()));
                throw fatal;
            }
        }
    }

    private Run begin(List<OutboxRecord> rows, long sendDeadline) {
        Run run = new Run(rows, sendDeadline, nanoTime.getAsLong());
        inFlight.addAndGet(rows.size());
        runsLock.lock();
        try {
            runsInFlight.add(run);
        } finally {
            runsLock.unlock();
        }
        return run;
    }

    /**
     * The row's destination if it has stopped, or empty if it goes out now. Only a {@link JdbcOutboxStore} can
     * put a row off, so with any other store the dispatcher is not even asked. The dispatcher may be the
     * application's own: one that breaks its contract here is treated as one that cannot tell.
     */
    private Optional<StoppedDestination> stopped(OutboxRecord record) {
        if (!(store instanceof JdbcOutboxStore)) {
            return Optional.empty();
        }
        try {
            Optional<StoppedDestination> stopped = dispatcher.stopped(record);
            return stopped == null ? Optional.empty() : stopped;
        } catch (RuntimeException cannotTell) {
            LOG.log(Level.WARNING, "Asking whether a row's destination has stopped failed; the row is sent workerId:"
                    + workerId + ", rowId:" + record.id() + ", aggregateType:" + record.aggregateType()
                    + ", aggregateId:" + record.aggregateId(), cannotTell);
            return Optional.empty();
        }
    }

    /**
     * Puts a claimed run off instead of sending it: its head waits, still ahead of its chain, and the rows behind it go
     * back as they were claimed. {@link #flushFailures()} writes both.
     */
    private void putOff(List<OutboxRecord> rows, StoppedDestination stopped) {
        putOff.add(new JdbcOutboxStore.PutOff(rows.get(0),
                putOffDelay(stopped.duration(), ThreadLocalRandom.current().nextDouble()), stopped.name()));
        unsent.addAll(rows.subList(1, rows.size()));
    }

    /**
     * How long a row waits when its destination has been stopped for {@code stopped} (§3.6): between half of that time
     * and the whole of it, by {@code spread} in [0, 1), never under a second nor over five minutes. It grows with the
     * stop, so a waiting row costs a claim and a write only a few times over a stop of any length.
     */
    static Duration putOffDelay(Duration stopped, double spread) {
        Duration whole = stopped.compareTo(MAX_PUT_OFF) > 0 ? MAX_PUT_OFF : stopped;
        long half = whole.toMillis() / 2;
        Duration delay = Duration.ofMillis(half + (long) (half * spread));
        return delay.compareTo(MIN_PUT_OFF) < 0 ? MIN_PUT_OFF : delay;
    }

    /**
     * Hands back the runs behind a send that died of an {@link Error}: they were claimed and never sent, and left to
     * their lease each of their rows would wait it out and have an attempt counted, for a fault of another row. The
     * worker's next loop, on its restarted thread, releases them. Any other store leaves them to their lease.
     */
    private void releaseAfterFatal(List<List<OutboxRecord>> runs) {
        if (store instanceof JdbcOutboxStore) {
            runs.forEach(unsent::addAll);
        }
    }

    /**
     * Whether the run's next row may go out: not once the worker is stopping, nor once the lease no longer covers a
     * whole send, since the row may be reclaimed and claimed again by another worker before this send settles (§3.5).
     * The rule applies with a {@link JdbcOutboxStore}; with any other store every claimed row is sent.
     */
    private boolean maySend(Run run) {
        return !(store instanceof JdbcOutboxStore)
                || !stopping && nanoTime.getAsLong() - run.sendDeadlineNanos < 0;
    }

    /** Sends the run's next row after an ack, on {@link #runSender}, or ends the run if it may not go out any more. */
    private void sendNext(Run run) {
        if (maySend(run)) {
            send(run);
        } else {
            endRun(run);
        }
    }

    /**
     * Sends the run's next row: on the worker's thread for the first, on {@link #runSender} after that. Nothing is sent
     * if the run gave its rows back while it waited for that thread.
     */
    private void send(Run run) {
        OutboxRecord record;
        runsLock.lock();
        try {
            if (run.next == run.rows.size()) {
                return;
            }
            record = run.rows.get(run.next++);
            run.sending = true;
            run.waitingSince = nanoTime.getAsLong();
        } finally {
            runsLock.unlock();
        }
        CompletableFuture<Void> ack;
        try {
            ack = dispatcher.dispatch(record);
            if (ack == null) {
                throw new NullPointerException("The dispatcher returned no future for rowId:" + record.id());
            }
        } catch (RuntimeException synchronousFailure) {
            onOutcome(run, record, synchronousFailure);
            return;
        } catch (Error fatal) {
            // Still fatal to the thread that sent (§3.1), but the run ends first: the worker's thread is restarted
            // on this same worker, and the run's slots would otherwise belong to a publish that can never complete.
            onOutcome(run, record, fatal);
            throw fatal;
        }
        ack.whenComplete((ignored, error) -> onOutcome(run, record, error));
    }

    /**
     * Runs on the dispatcher's completion thread, so it <b>must not block</b> (see the class doc): it only records
     * the outcome and hands the next send of a run to {@link #runSender}; no database write, no send of its own.
     */
    private void onOutcome(Run run, OutboxRecord record, Throwable error) {
        if (error == null && metrics.isEnabled()) {
            metrics.incrementPublished(1);
            metrics.recordPublishLatency(Duration.between(record.createdAt(), clock.instant()));
        }
        recordProgress(error == null);
        boolean goesOn;
        runsLock.lock();
        try {
            run.sending = false;
            run.waitingSince = nanoTime.getAsLong();
            if (error == null) {
                run.acked.add(record);
            }
            goesOn = error == null && run.next < run.rows.size() && !stopping;
            if (!goesOn) {
                end(run, error == null ? null : new FailedDispatch(record, error));
            }
        } finally {
            runsLock.unlock();
        }
        if (!goesOn) {
            signalSettled();
            return;
        }
        try {
            runSender.execute(() -> sendNext(run));
        } catch (RejectedExecutionException stopped) {
            endRun(run);   // the sender was shut down by stopSending
        }
    }

    /** Ends a run no send of which is waiting for its outcome. */
    private void endRun(Run run) {
        runsLock.lock();
        try {
            end(run, null);
        } finally {
            runsLock.unlock();
        }
        signalSettled();
    }

    /**
     * A run is over: its acked rows go to the mark DONE together, in chain order; a failed row goes to the failure
     * handling as any failed row does; the rows after it, or after the last one sent, are released unsent. Under
     * {@link #runsLock}. A run that ended already, by giving its rows back, has nothing left to hand over.
     */
    private void end(Run run, FailedDispatch failure) {
        if (!runsInFlight.remove(run)) {
            return;
        }
        acked.addAll(run.acked);
        if (failure != null) {
            failures.add(failure);
        }
        unsent.addAll(run.rows.subList(run.next, run.rows.size()));
        inFlight.addAndGet(-run.held);
    }

    private void signalSettled() {
        if (settledSignal != null) {
            settledSignal.run();
        }
    }

    /**
     * No further row of a run is sent: the worker is stopping. Each run ends at the outcome of its current send, and
     * this waits up to {@code settle} for every send in flight to settle, so the final flush that follows writes the
     * rows acknowledged meanwhile and releases the rows a run never sent. A send still without an outcome then keeps
     * its rows IN_FLIGHT until their lease, as a row in flight at stop always has.
     *
     * @return whether every send settled within {@code settle}
     */
    boolean stopSending(Duration settle) {
        stopping = true;
        if (runSender instanceof ExecutorService service) {
            service.shutdown();
        }
        long deadline = System.nanoTime() + settle.toNanos();
        // The pool interrupts a stopping worker, and parking returns at once while the flag is set.
        boolean interrupted = Thread.interrupted();
        try {
            while (inFlight.get() > 0 && deadline - System.nanoTime() > 0) {
                LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
            }
        } finally {
            restoreInterrupt(interrupted);
        }
        return inFlight.get() == 0;
    }

    /**
     * One {@code INFO} line every {@code cfg.logEveryRows()} dispatch outcomes on this worker, ok and ko
     * combined — a row-count cadence rather than a clock one, so an idle relay logs nothing and a busy
     * one gets a bounded number of lines regardless of throughput. Always on: unlike the metrics port
     * (§4), this needs no adapter wired.
     */
    private void recordProgress(boolean ok) {
        long total = outcomeCount.incrementAndGet();
        (ok ? okCount : koCount).incrementAndGet();
        if (crossesLogThreshold(total, cfg.logEveryRows())) {
            LOG.log(Level.INFO, "Relay worker progress workerId:" + workerId
                    + ", processed:" + total + ", ok:" + okCount.get() + ", ko:" + koCount.get());
        }
    }

    /** Whether {@code total} is exactly on a {@code every}-row boundary — pulled out so it is testable without a logger. */
    static boolean crossesLogThreshold(long total, long every) {
        return total % every == 0;
    }

    /**
     * Route a failed publish to retry-with-backoff or, once retries are over, to FAILED or to the failure handler's
     * decision (§3.4.2).
     */
    private void handleFailure(OutboxRecord record, Throwable error) {
        Throwable cause = unwrap(error);
        boolean retriable = !(cause instanceof OutboxDispatchException ode) || ode.isRetriable();
        String message = cause.getMessage();
        int attemptsAfter = record.attempts() + 1;
        if (retriable && attemptsAfter < cfg.maxAttempts()) {
            Duration delay = backoff.delayFor(record.attempts());
            LOG.log(Level.WARNING, "Outbox row dispatch failed, retrying rowId:" + record.id()
                    + ", aggregateType:" + record.aggregateType() + ", aggregateId:" + record.aggregateId()
                    + ", attempts:" + attemptsAfter + ", delayMs:" + delay.toMillis(), cause);
            store.markForRetry(record, message, delay);
            if (metrics.isEnabled()) {
                metrics.incrementRetry();
            }
        } else if (failureHandler == null) {
            block(record, cause);
        } else {
            judgeAndWrite(record, cause);
        }
    }

    private void block(OutboxRecord record, Throwable cause) {
        LOG.log(Level.ERROR, "Outbox row dispatch failed permanently " + describeAttempt(record), cause);
        store.markFailed(record, cause.getMessage());
        // No metrics call here: failed.count is a live count of FAILED rows (WorkerPool.metricsTick,
        // via OutboxStore.failedCount()), not a tally of failure events — a row can later leave
        // FAILED (moved to DISCARDED by an operator), and only a fresh read reflects that.
    }

    /**
     * Writes the judgement of a row whose retries are over, asking for it first unless an earlier call did and its write
     * failed (LLD-failure-handler §4.2). A row the stop left unjudged is handed back instead.
     */
    private void judgeAndWrite(OutboxRecord record, Throwable cause) {
        if (judged == null) {
            if (stopBegun.getAsBoolean()) {
                handBack(record, null);
                return;
            }
            judged = judge(record, cause);
            if (judged == null) {
                return;
            }
        }
        // The stop interrupts this thread, and a connection pool may refuse an interrupted one: the judgement must be
        // written all the same, since its action may have run already.
        boolean interrupted = Thread.interrupted();
        try {
            if (judged == Outcome.BLOCK) {
                block(record, cause);
            } else {
                discard(record, cause, judged.discardReason());
            }
        } finally {
            restoreInterrupt(interrupted);
        }
    }

    private void discard(OutboxRecord record, Throwable cause, String reason) {
        if (!store.markDiscarded(record, DISCARD_REASON_PREFIX + reason, cause.getMessage())) {
            LOG.log(Level.DEBUG, "Discard not written, this attempt no longer holds the row " + describe(record));
            return;
        }
        LOG.log(Level.WARNING, "Outbox row discarded, its aggregate goes on without it " + describeAttempt(record), cause);
        if (metrics.isEnabled()) {
            metrics.incrementDiscarded();
        }
    }

    /**
     * The outcome of a row the handler has not judged yet, or {@code null} if the stop came first and the row was handed
     * back. An {@link Error} still ends the thread, but is kept as a block before: the restarted thread writes it, and
     * does not call again a handler that cannot run.
     */
    private Outcome judge(OutboxRecord record, Throwable cause) {
        FailureDecision decision;
        try {
            decision = failureHandler.onFailure(FailedDelivery.builder().record(record).error(cause).build());
        } catch (Exception failure) {
            return failedToJudge(record, HANDLER_FAILED, failure);
        } catch (Error fatal) {
            blockAfterFatal(record, HANDLER_FAILED, fatal);
            throw fatal;
        }
        if (decision == null) {
            return failedToJudge(record, "Failure handler answered null", null);
        }
        if (!decision.isDiscard()) {
            return Outcome.BLOCK;
        }
        Outcome discard = new Outcome(decision.reason().orElseThrow());
        DiscardAction action = decision.action().orElse(null);
        if (action != null && stopBegun.getAsBoolean()) {
            handBack(record, null);   // before the guard, so it takes no place
            return null;
        }
        if (!discardGuard.admit(record)) {
            return Outcome.BLOCK;
        }
        if (action != null) {
            try {
                action.run();
            } catch (Exception failure) {
                return failedToJudge(record, ACTION_FAILED, failure);
            } catch (Error fatal) {
                blockAfterFatal(record, ACTION_FAILED, fatal);
                throw fatal;
            }
        }
        return discard;
    }

    /**
     * A handler or an action that failed blocks the row. Once the stop has begun it is taken as interrupted by it, and
     * the next relay judges the row.
     */
    private Outcome failedToJudge(OutboxRecord record, String what, Exception failure) {
        if (stopBegun.getAsBoolean()) {
            handBack(record, failure);
            return null;
        }
        logBlocked(record, what, failure);
        return Outcome.BLOCK;
    }

    private void blockAfterFatal(OutboxRecord record, String what, Error fatal) {
        judged = Outcome.BLOCK;
        logBlocked(record, what, fatal);
    }

    private static void logBlocked(OutboxRecord record, String what, Throwable failure) {
        LOG.log(Level.ERROR, what + "; the row is blocked " + describeAttempt(record), failure);
    }

    /** Joins the rows never sent, so that one statement returns it together with the rest of its run. */
    private void handBack(OutboxRecord record, Exception failure) {
        LOG.log(Level.DEBUG, "Failed row handed back unjudged, the relay is stopping " + describe(record), failure);
        unsent.add(record);
    }

    private static String describe(OutboxRecord record) {
        return "rowId:" + record.id() + ", aggregateType:" + record.aggregateType()
                + ", aggregateId:" + record.aggregateId();
    }

    private static String describeAttempt(OutboxRecord record) {
        return describe(record) + ", attempts:" + (record.attempts() + 1);
    }

    private static void restoreInterrupt(boolean interrupted) {
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Disambiguate an ordering that went backwards: a row an operator replayed and one reordered by
     * unserialised writers are otherwise byte-identical, and only {@code replays} tells them apart
     * (HLD §8). Unknown counts as replayed — an unreportable case is better than a false incident.
     *
     * <p><b>The two reports differ in what they are entitled to conclude</b> (HLD-seq §6.1).
     * On the {@code id} key the head-of-chain gate leaves the commit-order race of §3.1 as the only
     * way the order can invert, so unserialised writers follow by construction. On the {@code seq} key
     * the same observation also admits an application numbering its events inconsistently with its own
     * insert order, which is a defect but not a concurrency one — so that message states the
     * disagreement and stops there. One counter serves both: the metric is the alert, the message is
     * the diagnosis.
     */
    private void reportIfRegression(OutboxRecord record) {
        int replays;
        try {
            replays = store.replaysOf(record.id()).orElse(1);
        } catch (RuntimeException lookupFailure) {
            // Unknown, so counted as replayed like an absent count; the delivery is recorded already and
            // the suspects behind this one are still judged.
            LOG.log(Level.WARNING, "Checking a suspected ordering violation failed; not reported workerId:"
                    + workerId + ", rowId:" + record.id() + ", aggregateType:" + record.aggregateType()
                    + ", aggregateId:" + record.aggregateId(), lookupFailure);
            return;
        }
        if (replays > 0) {
            return;
        }
        PublishOrderWatermarks.Watermark against = watermarks.lastPublished(record.aggregateId());
        LOG.log(Level.ERROR, violationReport(record, against, workerId));
        if (metrics.isEnabled()) {
            metrics.incrementOrderViolation();
        }
    }

    /**
     * The `ERROR` text for a violation, extracted so the claim each key licenses is pinned by a test
     * rather than only by reading. Fixed message, then the flat {@code name:value} tail — including
     * the value the row was judged against, which the watermark still holds because a {@code
     * REGRESSED} verdict does not lower it.
     */
    static String violationReport(OutboxRecord record, PublishOrderWatermarks.Watermark against, String workerId) {
        PublishOrderWatermarks.Key key = PublishOrderWatermarks.keyFor(record);
        String message = key == PublishOrderWatermarks.Key.ID
                ? "Published an aggregate's events out of insert order, so writers to it are not serialised (HLD 4.2)"
                : "Published an aggregate's events in an order that disagrees with the order the application declared (HLD 4.2)";
        return message + " workerId:" + workerId + ", rowId:" + record.id()
                + ", aggregateType:" + record.aggregateType() + ", aggregateId:" + record.aggregateId()
                + ", key:" + key
                + ", observed:" + PublishOrderWatermarks.valueFor(record)
                + ", lastPublished:" + (against == null ? "?" : against.value());
    }

    /**
     * Process the failures captured by the completion handler: mark each row for retry, FAILED or DISCARDED
     * on <b>this</b> (worker) thread, keeping the JDBC writes off the dispatcher's I/O thread, and the
     * failure handler with them. Returns the number of failures processed.
     *
     * <p>A failure leaves the queue only once its write succeeded. If handling one throws, it and the
     * ones behind it stay queued and are handled again on the next call, and the exception still
     * propagates; the retry is safe because the write is fenced to the claim's lease (§3.4.2). The
     * failure's log line is written before the write, so one that fails is logged again on the retry. What the
     * failure handler decided is kept with the failure, so neither it nor its action is called again.
     */
    int flushFailures() {
        int processed = 0;
        FailedDispatch failure;
        while ((failure = failures.peek()) != null) {
            handleFailure(failure.record(), failure.error());
            failures.poll();
            judged = null;
            processed++;
        }
        processed += releaseUnsentAfterFailures() + writeAndWakePutOff();
        if (metrics.isEnabled() && !heldBackDestinations.equals(rowsPutOff.names())) {
            heldBackDestinations = Set.copyOf(rowsPutOff.names());
        }
        return processed;
    }

    /**
     * The destinations that do not answer and have rows of this worker waiting for them, as its last cycle left them.
     * Safe from any thread. Kept only while a metrics adapter is wired.
     */
    Set<String> heldBackDestinations() {
        return heldBackDestinations;
    }

    /**
     * Writes the rows put off, and wakes those whose destination answers again, so they do not wait out their delay
     * (§3.6): one chunk per call, asking before each. Counted as settled work, so the next claim is due.
     */
    private int writeAndWakePutOff() {
        int written = writePutOff();
        if (stopping) {
            return written;
        }
        rowsPutOff.forgetDue();
        for (RowsPutOff.Destination destination : rowsPutOff.destinations()) {
            if (answersAgain(destination)) {
                return written + wakeOneChunk(destination);
            }
        }
        return written;
    }

    /** The dispatcher may be the application's own: one that breaks its contract here counts as one that cannot tell. */
    private boolean answersAgain(RowsPutOff.Destination destination) {
        if (!rowsPutOff.mayAsk(destination)) {
            return false;
        }
        try {
            return !dispatcher.isStopped(destination.name);
        } catch (RuntimeException cannotTell) {
            rowsPutOff.askLater(destination, ASK_AGAIN_NANOS);
            LOG.log(Level.WARNING, "Asking whether a destination is still stopped failed; its rows keep waiting workerId:"
                    + workerId + ", destination:" + destination.name, cannotTell);
            return false;
        }
    }

    /** The rows are forgotten only after the write: if it fails they are woken at the next call. */
    private int wakeOneChunk(RowsPutOff.Destination destination) {
        List<JdbcOutboxStore.Waiting> chunk = destination.dueSoonest(WAKE_CHUNK);
        int woken = ((JdbcOutboxStore) store).wake(chunk);   // only with one is a row put off (stopped)
        rowsPutOff.woken(destination, chunk);
        if (LOG.isLoggable(Level.DEBUG)) {
            LOG.log(Level.DEBUG, "Woke rows put off, their destination answers again workerId:" + workerId
                    + ", destination:" + destination.name + ", rows:" + chunk.size() + ", woken:" + woken);
        }
        return chunk.size();
    }

    /** Writes the rows put off, kept for the next call if the write fails, and remembers those it wrote. */
    private int writePutOff() {
        int count = putOff.size();
        if (count == 0) {
            return 0;
        }
        JdbcOutboxStore.PutOffRows written = ((JdbcOutboxStore) store).putOff(putOff);   // as in wakeOneChunk
        if (!written.rows().isEmpty()) {
            someRowPutOff = true;
            Map<Long, String> destinations = new HashMap<>();
            putOff.forEach(row -> destinations.put(row.claimed().id(), row.destination()));
            rowsPutOff.databaseTimeIs(written.nowMicros());
            written.rows().forEach(row -> rowsPutOff.remember(destinations.get(row.id()), row));
        }
        if (LOG.isLoggable(Level.DEBUG)) {
            LOG.log(Level.DEBUG, "Put off rows whose destination has stopped workerId:" + workerId + ", rows:" + count
                    + ", written:" + written.rows().size());
        }
        putOff.clear();
        return count;
    }

    /**
     * With a failure handler the rows may include one the stop left unjudged, whose release is worth as much as a
     * judgement's write: the interrupt is cleared for it too.
     */
    private int releaseUnsentAfterFailures() {
        if (failureHandler == null) {
            return releaseUnsent();
        }
        boolean interrupted = Thread.interrupted();
        try {
            return releaseUnsent();
        } finally {
            restoreInterrupt(interrupted);
        }
    }

    /** Releases the rows of ended runs that were never sent, kept for the next call if the write fails. */
    private int releaseUnsent() {
        OutboxRecord record;
        while ((record = unsent.poll()) != null) {
            unreleased.add(record);
        }
        if (unreleased.isEmpty()) {
            return 0;
        }
        int released = store.release(unreleased);
        if (LOG.isLoggable(Level.DEBUG)) {
            LOG.log(Level.DEBUG, "Released the unsent rows of a run workerId:" + workerId + ", rows:" + unreleased.size()
                    + ", released:" + released);
        }
        int count = unreleased.size();
        unreleased.clear();
        return count;
    }

    int inFlight() {
        return inFlight.get();
    }


    long okCount() {
        return okCount.get();
    }

    long koCount() {
        return koCount.get();
    }

    private static Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        return error;
    }
}
