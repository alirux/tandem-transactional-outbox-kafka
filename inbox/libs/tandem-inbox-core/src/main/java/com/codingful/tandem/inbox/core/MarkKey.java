package com.codingful.tandem.inbox.core;

/**
 * The key of a mark within one consumer name: {@code (source, stream, aggregate_id)} (HLD §3,
 * HLD-data-model §2). The consumer name is passed on its own by every port call.
 *
 * @param source      the producer, {@code ce_source}
 * @param stream      the logical stream
 * @param aggregateId the aggregate, {@code ce_subject}
 */
public record MarkKey(String source, String stream, String aggregateId) {

    /**
     * @param source      the producer, not blank, at most 255 characters
     * @param stream      the logical stream, same bounds
     * @param aggregateId the aggregate, same bounds
     * @throws NullPointerException     when any is {@code null}
     * @throws IllegalArgumentException when any is blank or too long
     */
    public MarkKey {
        Bounded.require(source, "source");
        Bounded.require(stream, "stream");
        Bounded.require(aggregateId, "aggregateId");
    }
}
