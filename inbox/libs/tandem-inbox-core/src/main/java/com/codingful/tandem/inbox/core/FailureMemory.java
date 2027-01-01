package com.codingful.tandem.inbox.core;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Per partition, the record whose last attempt failed or that the {@code FAIL} policy holds
 * (HLD-observability §1.1, LLD-core §5.4). In memory, lost on restart.
 */
final class FailureMemory {

    enum Kind { FAILED, HELD }

    /** A remembered record; {@code released} when this instance lost its partition after the last failure. */
    record Entry(MarkKey key, long id, long offset, Kind kind, Instant firstFailedAt, int attempts, boolean released) {

        private Entry release() {
            return new Entry(key, id, offset, kind, firstFailedAt, attempts, true);
        }

        private Entry owned() {
            return new Entry(key, id, offset, kind, firstFailedAt, attempts, false);
        }

        private boolean sameRecord(Entry other) {
            return offset == other.offset && id == other.id && Objects.equals(key, other.key);
        }
    }

    /** What the check of a new record found. */
    enum Verdict {
        /** Nothing remembered, or nothing to read. */
        NONE,
        /** The same record again: a retry. */
        RETRY,
        /** A record past the remembered one: its mark must be read. */
        PASSED
    }

    /**
     * Told when a partition stops on a record and when it moves on (LLD-observability §2.3). Called while the
     * partition's entry is locked, so that two threads cannot report in the opposite order of their changes.
     */
    interface Listener {
        Listener NONE = new Listener() {
            @Override
            public void stuck(String stream, int partition, Instant since) {
            }

            @Override
            public void unstuck(String stream, int partition) {
            }
        };

        void stuck(String stream, int partition, Instant since);

        void unstuck(String stream, int partition);
    }

    private record PartitionKey(String stream, int partition) {
    }

    private final ConcurrentMap<PartitionKey, Entry> entries = new ConcurrentHashMap<>();
    private final Listener listener;

    FailureMemory() {
        this(Listener.NONE);
    }

    FailureMemory(Listener listener) {
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Remembers a failed or held record. A record with no position is not remembered; an entry at the
     * same offset is updated; an entry at a lower offset is kept. A released entry is reported stuck again:
     * since its first failure when the record is the same, since now when it is a later one, because the
     * remembered record may have been applied elsewhere.
     */
    void remember(InboxEvent event, Kind kind) {
        Position position = event.position();
        if (position == null) {
            return;
        }
        entries.compute(new PartitionKey(event.stream(), position.partition()), (k, current) -> {
            if (current == null || current.offset() > position.offset()) {
                Entry first = new Entry(event.key(), event.id(), position.offset(), kind, Instant.now(), 1, false);
                listener.stuck(k.stream(), k.partition(), first.firstFailedAt());
                return first;
            }
            boolean retry = current.offset() == position.offset();
            if (current.released()) {
                listener.stuck(k.stream(), k.partition(), retry ? current.firstFailedAt() : Instant.now());
            }
            return retry
                    ? new Entry(current.key(), current.id(), current.offset(), kind, current.firstFailedAt(),
                            current.attempts() + 1, false)
                    : current.owned();
        });
    }

    /**
     * This instance lost the partition: it is no longer stuck here. The entry stays, so that the same record
     * failing after the partition came back keeps the time of its first failure.
     */
    void release(String stream, int partition) {
        entries.computeIfPresent(new PartitionKey(stream, partition), (k, current) -> {
            if (!current.released()) {
                listener.unstuck(stream, partition);
            }
            return current.release();
        });
    }

    /** The entry of the event's partition, or {@code null}. */
    Entry entryFor(InboxEvent event) {
        Position position = event.position();
        return position == null ? null : entries.get(new PartitionKey(event.stream(), position.partition()));
    }

    /**
     * The verdict for a new record on the entry of its partition; a rewind drops the entry, a record
     * past it leaves the entry for {@link #forget} once its mark is read.
     */
    Verdict check(InboxEvent event, Entry entry) {
        if (entry == null) {
            return Verdict.NONE;
        }
        long offset = event.position().offset();
        if (offset == entry.offset()) {
            return Verdict.RETRY;
        }
        if (offset < entry.offset()) {
            forget(event, entry);
            return Verdict.NONE;
        }
        return Verdict.PASSED;
    }

    /** Drops the entry of the event's partition if it still remembers the record of {@code entry}, released or not. */
    void forget(InboxEvent event, Entry entry) {
        Position position = event.position();
        if (position == null) {
            return;
        }
        entries.computeIfPresent(new PartitionKey(event.stream(), position.partition()), (k, current) -> {
            if (!current.sameRecord(entry)) {
                return current;
            }
            if (!current.released()) {
                listener.unstuck(k.stream(), k.partition());
            }
            return null;
        });
    }

    /** Drops the entry of the event's partition if it remembers this very record. */
    void cleared(InboxEvent event) {
        Entry entry = entryFor(event);
        if (entry != null && entry.offset() == event.position().offset() && Objects.equals(entry.key(), event.key())) {
            forget(event, entry);
        }
    }
}
