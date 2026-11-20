package com.codingful.tandem.inbox.core.envelope;

import com.codingful.tandem.inbox.core.Delivery;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** The headers a reader copies into the event for traces and logs (LLD-core §2). */
final class TraceHeaders {

    static final List<String> NAMES = List.of("traceparent", "tracestate", "correlation-id");

    private TraceHeaders() {
    }

    static Map<String, String> of(Delivery delivery) {
        Map<String, String> found = new HashMap<>();
        for (String name : NAMES) {
            delivery.header(name).ifPresent(value -> found.put(name, value));
        }
        return found;
    }

    static long parseId(String value, String header) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new com.codingful.tandem.inbox.core.EnvelopeException(header + " is not a long", e);
        }
    }
}
