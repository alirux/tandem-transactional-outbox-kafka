package com.codingful.tandem.spring.modulith;

import com.codingful.tandem.core.port.PayloadSerializer;
import java.nio.charset.StandardCharsets;

/**
 * A real serializer that needs no JSON library: the payload is the object's string form as a JSON string,
 * valid in the outbox's {@code JSONB} column.
 */
final class JsonStringPayloadSerializer implements PayloadSerializer {

    static final String CONTENT_TYPE = "application/json";

    static byte[] bytesOf(Object payload) {
        String text = String.valueOf(payload).replace("\\", "\\\\").replace("\"", "\\\"");
        return ("\"" + text + "\"").getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] serialize(Object payload) {
        return bytesOf(payload);
    }

    @Override
    public String contentType() {
        return CONTENT_TYPE;
    }
}
