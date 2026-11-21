package com.codingful.tandem.inbox.core;

import java.util.Objects;

/**
 * The marks an operation acts on (HLD-recovery §2, LLD-core §12.1): one aggregate
 * {@code (consumer, source, stream, aggregate)}, or a bulk selector {@code (consumer, source)} optionally
 * narrowed to one stream. Built with {@link #aggregate}, {@link #stream} or {@link #source}.
 *
 * @param consumer    the consumer name
 * @param source      the producer, {@code ce_source}
 * @param stream      the logical stream, {@code null} for every stream of the source
 * @param aggregateId the aggregate, {@code null} for a bulk selector
 */
public record MarkSelector(String consumer, String source, String stream, String aggregateId) {

    /**
     * @param consumer    the consumer name, not blank, at most 255 characters
     * @param source      the producer, same bounds
     * @param stream      the logical stream, same bounds, or {@code null}
     * @param aggregateId the aggregate, same bounds, or {@code null}; requires a stream
     * @throws NullPointerException     when {@code consumer} or {@code source} is {@code null}
     * @throws IllegalArgumentException when a value is blank or too long, or an aggregate has no stream
     */
    public MarkSelector {
        Bounded.require(consumer, "consumer");
        Bounded.require(source, "source");
        if (stream != null) {
            Bounded.require(stream, "stream");
        }
        if (aggregateId != null) {
            Bounded.require(aggregateId, "aggregateId");
            if (stream == null) {
                throw new IllegalArgumentException("an aggregate selector needs its stream");
            }
        }
    }

    /**
     * @param consumer the consumer name
     * @param key      the mark's key
     * @return the selector of that one mark
     * @throws NullPointerException     when an argument is {@code null}
     * @throws IllegalArgumentException when {@code consumer} is blank or too long
     */
    public static MarkSelector aggregate(String consumer, MarkKey key) {
        Objects.requireNonNull(key, "key");
        return new MarkSelector(consumer, key.source(), key.stream(), key.aggregateId());
    }

    /**
     * @param consumer the consumer name
     * @param source   the producer
     * @param stream   the logical stream
     * @return the selector of every mark of that source on that stream
     * @throws NullPointerException     when an argument is {@code null}
     * @throws IllegalArgumentException when a value is blank or too long
     */
    public static MarkSelector stream(String consumer, String source, String stream) {
        return new MarkSelector(consumer, source, Objects.requireNonNull(stream, "stream"), null);
    }

    /**
     * @param consumer the consumer name
     * @param source   the producer
     * @return the selector of every mark of that source, on every stream
     * @throws NullPointerException     when an argument is {@code null}
     * @throws IllegalArgumentException when a value is blank or too long
     */
    public static MarkSelector source(String consumer, String source) {
        return new MarkSelector(consumer, source, null, null);
    }

    /** @return {@code true} when the selector names one aggregate */
    public boolean isAggregate() {
        return aggregateId != null;
    }

    /** @return the key of the one mark selected, or {@code null} for a bulk selector */
    public MarkKey key() {
        return isAggregate() ? new MarkKey(source, stream, aggregateId) : null;
    }
}
