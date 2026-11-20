package com.codingful.tandem.inbox.core;

/**
 * The place of a record in its transport: a Kafka partition and offset (LLD-core §2). Absent, so
 * {@code null} where it is used, on transports without offsets and for a record read from a retry or
 * dead letter topic, whose position belongs to another topic (HLD §3).
 *
 * @param partition the partition, at least 0
 * @param offset    the offset within the partition, at least 0
 */
public record Position(int partition, long offset) {

    /**
     * @param partition the partition, at least 0
     * @param offset    the offset within the partition, at least 0
     * @throws IllegalArgumentException when either is negative
     */
    public Position {
        if (partition < 0) {
            throw new IllegalArgumentException("partition must not be negative: " + partition);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must not be negative: " + offset);
        }
    }
}
