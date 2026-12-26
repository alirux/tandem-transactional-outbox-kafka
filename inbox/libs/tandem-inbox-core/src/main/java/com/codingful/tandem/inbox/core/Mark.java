package com.codingful.tandem.inbox.core;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * One row of the mark, as a store reports it (HLD-data-model §2, LLD-core §2).
 *
 * @param mark       the highest event id applied, never a skipped one; when the aggregate has only skipped
 *                   events, a value below them (LLD-core §12.2)
 * @param recentIds  the last ids applied or skipped, newest first; empty only after a reset that removed
 *                   every id (LLD-core §12.1)
 * @param skippedIds the ids skipped above the mark, ascending; empty when there is none
 * @param position   the position of the last record applied, {@code null} when unknown
 * @param updatedAt  when the row last changed
 */
public record Mark(long mark, List<Long> recentIds, List<Long> skippedIds, Position position, Instant updatedAt) {

    /**
     * @param mark       the highest event id applied
     * @param recentIds  the last ids, newest first; copied
     * @param skippedIds the skipped ids, ascending; copied without those at or below {@code mark}, which a
     *                   store may still hold and the mark itself refuses
     * @param position   the position of the last record applied, or {@code null}
     * @param updatedAt  when the row last changed
     * @throws NullPointerException when {@code recentIds}, {@code skippedIds} or {@code updatedAt} is
     *                              {@code null}
     */
    public Mark {
        recentIds = List.copyOf(Objects.requireNonNull(recentIds, "recentIds"));
        skippedIds = Objects.requireNonNull(skippedIds, "skippedIds").stream().filter(id -> id > mark).toList();
        Objects.requireNonNull(updatedAt, "updatedAt");
    }
}
