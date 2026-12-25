package com.codingful.tandem.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Which partitions have stopped answering, judged from the sends of one producer (LLD-kafka §2.1).
 *
 * <p>A partition has stopped when sends wait on it and it has acknowledged nothing for more than a second, or when
 * its last outcome was a retriable failure and a send waits on it. In the second case that send is the probe: with
 * none waiting the partition does not count as stopped, so the next row goes out and finds out.
 *
 * <p>Used by the relay's worker threads and by the producer's I/O thread. One lock guards everything, held only for
 * a few reads and writes in memory: never for a send, a metadata lookup or a log line.
 */
final class StoppedPartitions {

    private static final Logger LOG = LoggerFactory.getLogger(StoppedPartitions.class);

    /** How long a partition may leave sends unanswered, and how long a probe is given, before the stop counts whole. */
    static final Duration PATIENCE = Duration.ofSeconds(1);

    private static final long PATIENCE_NANOS = PATIENCE.toNanos();

    /** How often the partitions are searched for one that has just gone silent: rows are claimed far more often. */
    private static final long SEARCH_EVERY_NANOS = Duration.ofMillis(100).toNanos();

    private final LongSupplier nanoTime;
    private final Consumer<Change> report;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<TopicPartition, Lane> lanes = new HashMap<>();
    private int probedLanes;   // failing, with a send waiting
    private long lastSearchAt;
    private boolean searchFoundOne;

    StoppedPartitions(LongSupplier nanoTime) {
        this(nanoTime, Change::log);
    }

    /** For tests: also receive each stop as it begins and ends, in place of the log. */
    StoppedPartitions(LongSupplier nanoTime, Consumer<Change> report) {
        this.nanoTime = nanoTime;
        this.report = report;
        this.lastSearchAt = nanoTime.getAsLong();
    }

    /** How a send ended, as far as its partition is concerned. */
    enum Outcome {
        ACKNOWLEDGED,
        /** The partition did not take the event, and may take it later. */
        FAILED_RETRIABLY,
        /** Says something about the event, or about nothing, but not about the partition. */
        INCONCLUSIVE
    }

    private static final class Lane {
        /** Sends accepted by the producer and still without an outcome. */
        int waiting;
        /** When {@code waiting} last left zero: the start of the current probe, once the partition is failing. */
        long waitingSince;
        /** The last acknowledgement, or the first send after a quiet time, whichever came later. */
        long silentSince;
        boolean failing;
        boolean reported;

        boolean probed() {
            return failing && waiting > 0;
        }

        boolean stopped(long now) {
            return waiting > 0 && (failing || now - silentSince > PATIENCE_NANOS);
        }
    }

    /** A stop that begins or ends: one line for the log, written once the lock is released. */
    record Change(TopicPartition partition, boolean stopped, long silentMillis) {
        void log() {
            if (stopped) {
                LOG.warn("Kafka partition stopped answering topic:{}, partition:{}, silentForMs:{}",
                        partition.topic(), partition.partition(), silentMillis);
            } else {
                LOG.info("Kafka partition no longer stopped topic:{}, partition:{}, silentForMs:{}",
                        partition.topic(), partition.partition(), silentMillis);
            }
        }
    }

    /**
     * Follows one send from before the producer is asked. The outcome can come before the partition is known, on the
     * producer's I/O thread, so it is kept until {@link #accepted}.
     */
    Send sending() {
        return new Send();
    }

    final class Send {
        private final Thread sender = Thread.currentThread();
        private TopicPartition partition;
        private boolean accepted;
        private boolean refused;
        private Outcome early;

        private Send() {
        }

        /** From the producer's callback. */
        void settled(Outcome outcome) {
            Change change = null;
            lock.lock();
            try {
                if (accepted) {
                    change = partition == null ? null : settle(partition, outcome);
                } else if (outcome != Outcome.ACKNOWLEDGED && Thread.currentThread() == sender) {
                    // The producer reports what it refuses (a full buffer, no metadata) on the caller's thread, before
                    // send() returns. It says nothing about the partition.
                    refused = true;
                } else {
                    early = outcome;
                }
            } finally {
                lock.unlock();
            }
            if (change != null) {
                report.accept(change);
            }
        }

        /** Whether the producer refused the send; asked by the sending thread once {@code send()} has returned. */
        boolean refused() {
            return refused;   // written by this same thread
        }

        /**
         * The producer took the send: it counts from now on.
         *
         * @param destination where it goes, or {@code null} when that is not known, and then it is not followed
         */
        void accepted(TopicPartition destination) {
            Change change = null;
            lock.lock();
            try {
                accepted = true;
                partition = destination;
                if (destination != null) {
                    start(destination);
                    if (early != null) {
                        change = settle(destination, early);
                    }
                }
            } finally {
                lock.unlock();
            }
            if (change != null) {
                report.accept(change);
            }
        }
    }

    private void start(TopicPartition partition) {
        Lane lane = lanes.computeIfAbsent(partition, p -> new Lane());
        if (lane.waiting++ == 0) {
            lane.waitingSince = nanoTime.getAsLong();
            if (lane.failing) {
                probedLanes++;
            } else {
                lane.silentSince = lane.waitingSince;
            }
        }
    }

    private Change settle(TopicPartition partition, Outcome outcome) {
        Lane lane = lanes.get(partition);
        long now = nanoTime.getAsLong();
        boolean wasProbed = lane.probed();
        lane.waiting--;
        Change change = null;
        switch (outcome) {
            case ACKNOWLEDGED -> {
                change = endOf(partition, lane, now);
                lane.failing = false;
                lane.silentSince = now;
            }
            case FAILED_RETRIABLY -> {
                lane.failing = true;
                change = beginningOf(partition, lane, now);
            }
            case INCONCLUSIVE -> {
                if (lane.waiting == 0 && !lane.failing) {
                    change = endOf(partition, lane, now);   // nothing left to judge it by
                }
            }
        }
        probedLanes += (lane.probed() ? 1 : 0) - (wasProbed ? 1 : 0);
        return change;
    }

    private static Change beginningOf(TopicPartition partition, Lane lane, long now) {
        if (lane.reported || !lane.stopped(now)) {
            return null;
        }
        lane.reported = true;
        return new Change(partition, true, silentMillis(lane, now));
    }

    private static Change endOf(TopicPartition partition, Lane lane, long now) {
        if (!lane.reported) {
            return null;
        }
        lane.reported = false;
        return new Change(partition, false, silentMillis(lane, now));
    }

    private static long silentMillis(Lane lane, long now) {
        return TimeUnit.NANOSECONDS.toMillis(now - lane.silentSince);
    }

    /**
     * Whether {@code partition} has yet to answer again after it stopped; also {@code true} for one never followed.
     *
     * <p>Unlike {@link #stoppedFor}, it stays so for a partition whose last outcome was a failure and on which nothing
     * waits: the next row is its probe, and only an acknowledgement ends the stop. It judges the sends as they are now,
     * whether or not the stop has been reported.
     */
    boolean isStopped(TopicPartition partition) {
        lock.lock();
        try {
            Lane lane = lanes.get(partition);
            return lane == null || lane.failing || lane.stopped(nanoTime.getAsLong());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Whether some partition may have stopped, so that asking about one is worth finding out which. A partition that
     * goes silent is noticed up to 100 ms late; one that fails, at once.
     */
    boolean any() {
        List<Change> changes = List.of();
        boolean any;
        lock.lock();
        try {
            long now = nanoTime.getAsLong();
            if (now - lastSearchAt >= SEARCH_EVERY_NANOS) {
                lastSearchAt = now;
                searchFoundOne = false;
                changes = new ArrayList<>();
                for (Map.Entry<TopicPartition, Lane> entry : lanes.entrySet()) {
                    if (entry.getValue().stopped(now)) {
                        searchFoundOne = true;
                        Change change = beginningOf(entry.getKey(), entry.getValue(), now);
                        if (change != null) {
                            changes.add(change);
                        }
                    }
                }
            }
            any = probedLanes > 0 || searchFoundOne;
        } finally {
            lock.unlock();
        }
        changes.forEach(report);
        return any;
    }

    /**
     * How long {@code partition} has been stopped, or empty if it has not. While the probe of a failing partition is
     * less than {@link #PATIENCE} old it is that short time, not the whole stop: a partition that has recovered is
     * about to acknowledge the probe, and the rows that come in between must not wait as if it had not.
     */
    Optional<Duration> stoppedFor(TopicPartition partition) {
        Change change;
        Duration stopped;
        lock.lock();
        try {
            Lane lane = lanes.get(partition);
            long now = nanoTime.getAsLong();
            if (lane == null || !lane.stopped(now)) {
                return Optional.empty();
            }
            change = beginningOf(partition, lane, now);
            boolean probing = lane.failing && now - lane.waitingSince < PATIENCE_NANOS;
            stopped = Duration.ofNanos(probing ? PATIENCE_NANOS : Math.max(PATIENCE_NANOS, now - lane.silentSince));
        } finally {
            lock.unlock();
        }
        if (change != null) {
            report.accept(change);
        }
        return Optional.of(stopped);
    }
}
