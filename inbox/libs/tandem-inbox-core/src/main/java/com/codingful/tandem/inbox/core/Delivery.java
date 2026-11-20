package com.codingful.tandem.inbox.core;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The neutral view of a broker record, built by the transport and read by an
 * {@link com.codingful.tandem.inbox.core.port.EnvelopeReader} (HLD §5.1, LLD-core §2). It never carries
 * the payload.
 *
 * @param stream   the logical stream: the topic by default, or the configured name (HLD §3)
 * @param key      the record key as text, {@code null} when absent
 * @param headers  the headers decoded to text, at most one value per name
 * @param position the record's position, {@code null} when the transport has none for it
 */
public record Delivery(String stream, String key, Map<String, String> headers, Position position) {

    /**
     * @param stream   the logical stream, not blank, at most 255 characters
     * @param key      the record key as text, or {@code null}
     * @param headers  the headers; copied, so neither names nor values may be {@code null}
     * @param position the position, or {@code null}
     * @throws NullPointerException     when {@code stream} or {@code headers} is {@code null}
     * @throws IllegalArgumentException when {@code stream} is blank or too long
     */
    public Delivery {
        Bounded.require(stream, "stream");
        headers = Map.copyOf(Objects.requireNonNull(headers, "headers"));
    }

    /**
     * @param name the header name
     * @return the header's value, empty when the record does not carry it
     */
    public Optional<String> header(String name) {
        return Optional.ofNullable(headers.get(name));
    }
}
