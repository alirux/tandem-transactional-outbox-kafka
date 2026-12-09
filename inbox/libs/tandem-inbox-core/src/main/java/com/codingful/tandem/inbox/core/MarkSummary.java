package com.codingful.tandem.inbox.core;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * The state of the marks of one consumer name (LLD-admin §1.5): how many there are, how many were written in
 * the last {@link #RECENT minute}, when the latest was written, the same per source and stream, and the
 * highest offset the marks keep on each partition. Read with
 * {@link com.codingful.tandem.inbox.core.port.InboxAdmin#summary}.
 *
 * @param consumer          the consumer name
 * @param readAt            when it was read, by the store's clock; the recent window ends here
 * @param marks             how many marks the consumer name has
 * @param writtenRecently   how many of them were written in the {@link #RECENT} window before {@code readAt}
 * @param lastWrite         the latest write among them, {@code null} when there is none
 * @param streams           the marks per source and stream, ordered by source then stream
 */
public record MarkSummary(String consumer, Instant readAt, long marks, long writtenRecently, Instant lastWrite,
        List<StreamMarks> streams) {

    /** The window of {@code writtenRecently}: the minute before {@code readAt}. */
    public static final Duration RECENT = Duration.ofMinutes(1);

    /**
     * @param consumer          the consumer name
     * @param readAt            when it was read, by the store's clock; the recent window ends here
     * @param marks             how many marks the consumer name has
     * @param writtenRecently   how many of them were written in the {@link #RECENT} window before {@code readAt}
     * @param lastWrite         the latest write among them, {@code null} when there is none
     * @param streams           the marks per source and stream, ordered by source then stream
     * @throws NullPointerException     when {@code consumer}, {@code readAt} or {@code streams} is {@code null}
     * @throws IllegalArgumentException when a count is negative
     */
    public MarkSummary {
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(readAt, "readAt");
        streams = List.copyOf(Objects.requireNonNull(streams, "streams"));
        notNegative(marks, "marks");
        notNegative(writtenRecently, "writtenRecently");
    }

    /**
     * Builds a summary from the groups a store reads in one pass, one per source, stream and partition.
     *
     * @param consumer the consumer name
     * @param readAt   when they were read, by the store's clock
     * @param groups   the groups, in any order; at most one per source, stream and partition
     * @return the summary, with zero counts and no stream when there is no group
     * @throws NullPointerException when an argument is {@code null}
     */
    public static MarkSummary of(String consumer, Instant readAt, List<Group> groups) {
        Objects.requireNonNull(groups, "groups");
        Map<List<String>, List<Group>> byStream = new TreeMap<>(
                Comparator.<List<String>, String>comparing(k -> k.get(0)).thenComparing(k -> k.get(1)));
        for (Group group : groups) {
            byStream.computeIfAbsent(List.of(group.source(), group.stream()), k -> new ArrayList<>()).add(group);
        }
        List<StreamMarks> streams = new ArrayList<>(byStream.size());
        long marks = 0;
        long recent = 0;
        Instant last = null;
        for (Map.Entry<List<String>, List<Group>> entry : byStream.entrySet()) {
            long streamMarks = 0;
            long streamRecent = 0;
            Instant streamLast = null;
            List<PartitionOffset> partitions = new ArrayList<>();
            for (Group group : entry.getValue()) {
                streamMarks += group.marks();
                streamRecent += group.writtenRecently();
                streamLast = later(streamLast, group.lastWrite());
                if (group.partition() != null && group.highestOffset() != null) {
                    partitions.add(new PartitionOffset(group.partition(), group.highestOffset(),
                            group.lastApplied() != null ? group.lastApplied() : group.lastWrite()));
                }
            }
            partitions.sort(Comparator.comparingInt(PartitionOffset::partition));
            streams.add(new StreamMarks(entry.getKey().get(0), entry.getKey().get(1), streamMarks, streamRecent,
                    streamLast, partitions));
            marks += streamMarks;
            recent += streamRecent;
            last = later(last, streamLast);
        }
        return new MarkSummary(consumer, readAt, marks, recent, last, streams);
    }

    private static Instant later(Instant a, Instant b) {
        return a == null || b.isAfter(a) ? b : a;
    }

    private static void notNegative(long value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must not be negative: " + value);
        }
    }

    /**
     * The marks of one source and stream.
     *
     * @param source          the producer ({@code ce_source})
     * @param stream          the stream
     * @param marks           how many marks, at least 1
     * @param writtenRecently how many were written in the {@link #RECENT} window
     * @param lastWrite       the latest write among them
     * @param partitions      the highest offset kept on each partition, ordered by partition; empty when no
     *                        mark keeps a position
     */
    public record StreamMarks(String source, String stream, long marks, long writtenRecently, Instant lastWrite,
            List<PartitionOffset> partitions) {

        /**
         * @param source          the producer ({@code ce_source})
         * @param stream          the stream
         * @param marks           how many marks, at least 1
         * @param writtenRecently how many were written in the {@link #RECENT} window
         * @param lastWrite       the latest write among them
         * @param partitions      the highest offset kept on each partition, ordered by partition; empty when no
         *                        mark keeps a position
         * @throws NullPointerException     when an argument is {@code null}
         * @throws IllegalArgumentException when a count is negative
         */
        public StreamMarks {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(stream, "stream");
            Objects.requireNonNull(lastWrite, "lastWrite");
            partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
            notNegative(marks, "marks");
            notNegative(writtenRecently, "writtenRecently");
        }
    }

    /**
     * The highest offset among the positions the marks keep on one partition: while the consumer runs, about
     * the offset of the latest record it applied there.
     *
     * @param partition     the partition
     * @param highestOffset the highest offset
     * @param lastWrite     the latest write by the consumer among the marks that keep a position on this
     *                      partition, about when it last applied a record there: a mark whose latest write is a
     *                      skip counts only when every mark of the partition is in that case, so that a skip does
     *                      not make a held partition look recent
     */
    public record PartitionOffset(int partition, long highestOffset, Instant lastWrite) {

        /**
         * @param partition     the partition
         * @param highestOffset the highest offset
         * @param lastWrite     the latest write by the consumer among the marks that keep a position on this
         *                      partition, about when it last applied a record there: a mark whose latest write is a
         *                      skip counts only when every mark of the partition is in that case, so that a skip does
         *                      not make a held partition look recent
         * @throws NullPointerException when {@code lastWrite} is {@code null}
         */
        public PartitionOffset {
            Objects.requireNonNull(lastWrite, "lastWrite");
        }
    }

    /**
     * What a store reads per source, stream and partition, for {@link #of}.
     *
     * @param source          the producer
     * @param stream          the stream
     * @param partition       the partition of the kept positions; {@code null} for the marks that keep none
     * @param marks           how many marks, at least 1
     * @param writtenRecently how many were written in the {@link #RECENT} window before the read
     * @param lastWrite       the latest write among them
     * @param highestOffset   the highest kept offset; {@code null} with no partition
     * @param lastApplied     the latest write among the marks whose latest write is not a skip; {@code null}
     *                        when every mark of the group was last written by a skip
     */
    public record Group(String source, String stream, Integer partition, long marks, long writtenRecently,
            Instant lastWrite, Long highestOffset, Instant lastApplied) {

        /**
         * @param source          the producer
         * @param stream          the stream
         * @param partition       the partition of the kept positions; {@code null} for the marks that keep none
         * @param marks           how many marks, at least 1
         * @param writtenRecently how many were written in the {@link #RECENT} window before the read
         * @param lastWrite       the latest write among them
         * @param highestOffset   the highest kept offset; {@code null} with no partition
         * @param lastApplied     the latest write among the marks whose latest write is not a skip; {@code null}
         *                        when every mark of the group was last written by a skip
         * @throws NullPointerException     when {@code source}, {@code stream} or {@code lastWrite} is {@code null}
         * @throws IllegalArgumentException when a count is negative
         */
        public Group {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(stream, "stream");
            Objects.requireNonNull(lastWrite, "lastWrite");
            notNegative(marks, "marks");
            notNegative(writtenRecently, "writtenRecently");
        }
    }
}
