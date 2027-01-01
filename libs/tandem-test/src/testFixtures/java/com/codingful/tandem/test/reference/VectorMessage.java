package com.codingful.tandem.test.reference;

import static com.codingful.tandem.test.reference.VectorFile.object;

import com.codingful.tandem.core.OutboxMessage;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The input message of a write-side vector (LLD-write-side-vectors §3.2), held as plain values so that a
 * case can state a message the Java builder refuses. One object gives both sides of a case: the JSON an SDK
 * reads and the message the Java writer takes. A test fixture of this repository, never published.
 */
public final class VectorMessage {

    private String aggregateId = "order-7";
    private String aggregateType = "Order";
    private String type;
    private Long seq;
    private boolean unsequenced = true;
    private boolean lockedWrite;
    private String contentType;
    private final Map<String, String> headers = new LinkedHashMap<>();
    private String payload = "{\"total\": 10}";

    private VectorMessage() {
    }

    /** A valid message with nothing optional: unsequenced, no event type, no header. */
    public static VectorMessage order() {
        return new VectorMessage();
    }

    public VectorMessage aggregateId(String aggregateId) {
        this.aggregateId = aggregateId;
        return this;
    }

    public VectorMessage aggregateType(String aggregateType) {
        this.aggregateType = aggregateType;
        return this;
    }

    public VectorMessage type(String type) {
        this.type = type;
        return this;
    }

    public VectorMessage seq(long seq) {
        this.seq = seq;
        this.unsequenced = false;
        return this;
    }

    public VectorMessage noSeqMode() {
        this.seq = null;
        this.unsequenced = false;
        return this;
    }

    public VectorMessage bothSeqModes(long seq) {
        this.seq = seq;
        this.unsequenced = true;
        return this;
    }

    public VectorMessage lockedWrite() {
        this.lockedWrite = true;
        return this;
    }

    public VectorMessage contentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    public VectorMessage header(String name, String value) {
        this.headers.put(name, value);
        return this;
    }

    /** The serialized event; {@code null} states a message without one. */
    public VectorMessage payload(String payload) {
        this.payload = payload;
        return this;
    }

    /** The message as a vector file writes it. An optional field that is not set has no key. */
    public Map<String, Object> json() {
        Map<String, Object> json = object("aggregate_id", aggregateId, "aggregate_type", aggregateType);
        if (type != null) {
            json.put("type", type);
        }
        json.put("seq", seqMode());
        json.put("locked_write", lockedWrite);
        if (contentType != null) {
            json.put("content_type", contentType);
        }
        json.put("headers", headers);
        json.put("payload", payload);
        return json;
    }

    private Object seqMode() {
        Map<String, Object> application = object("mode", "application", "value", seq);
        Map<String, Object> none = object("mode", "none");
        if (seq != null && unsequenced) {
            return List.of(application, none);
        }
        if (seq != null) {
            return application;
        }
        return unsequenced ? none : null;
    }

    /**
     * The message the Java writer takes.
     *
     * @throws RuntimeException whatever the builder throws for a message it refuses
     */
    public OutboxMessage build() {
        OutboxMessage.Builder message = OutboxMessage.builder()
                .aggregateId(aggregateId)
                .aggregateType(aggregateType)
                .type(type)
                .contentType(contentType)
                .headers(headers)
                .payload(payload == null ? null : payload.getBytes(StandardCharsets.UTF_8));
        if (seq != null) {
            message.seq(seq);
        }
        if (unsequenced) {
            message.unsequenced();
        }
        if (lockedWrite) {
            message.lockedWrite();
        }
        return message.build();
    }
}
