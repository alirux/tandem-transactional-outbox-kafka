package com.codingful.tandem.inbox.core;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * One row of the mark, as a store reports it (HLD-data-model §2, LLD-core §2).
 *
 * @param mark      the highest event id applied, or skipped by an operator
 * @param recentIds the last ids applied or skipped, newest first, never empty
 * @param position  the position of the last record applied, {@code null} when unknown
 * @param updatedAt when the row last changed
 */
public record Mark(long mark, List<Long> recentIds, Position position, Instant updatedAt) {

    /**
     * @param mark      the highest event id applied or skipped
     * @param recentIds the last ids, newest first; copied, not empty
     * @param position  the position of the last record applied, or {@code null}
     * @param updatedAt when the row last changed
     * @throws NullPointerException     when {@code recentIds} or {@code updatedAt} is {@code null}
     * @throws IllegalArgumentException when {@code recentIds} is empty
     */
    public Mark {
        recentIds = List.copyOf(Objects.requireNonNull(recentIds, "recentIds"));
        if (recentIds.isEmpty()) {
            throw new IllegalArgumentException("recentIds must not be empty");
        }
        Objects.requireNonNull(updatedAt, "updatedAt");
    }
}
