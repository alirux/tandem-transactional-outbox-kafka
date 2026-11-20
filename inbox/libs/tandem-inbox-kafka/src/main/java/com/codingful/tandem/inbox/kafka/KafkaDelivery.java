package com.codingful.tandem.inbox.kafka;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.Position;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

/**
 * Maps a Kafka record to the {@link Delivery} an envelope reader works on (HLD §5, LLD-kafka §1). The
 * record's value is never read.
 *
 * <pre>{@code
 * InboxEvent event = new CloudEventsReader().read(KafkaDelivery.of(record));
 * }</pre>
 */
public final class KafkaDelivery {

    private KafkaDelivery() {
    }

    /**
     * @param record the record
     * @return its delivery, on the stream named after its topic
     */
    public static Delivery of(ConsumerRecord<?, ?> record) {
        return of(record, Objects.requireNonNull(record, "record").topic());
    }

    /**
     * @param record the record
     * @param stream the configured logical stream (HLD §3), for a renamed or mirrored topic
     * @return its delivery, on that stream
     */
    public static Delivery of(ConsumerRecord<?, ?> record, String stream) {
        Objects.requireNonNull(record, "record");
        return new Delivery(stream, key(record.key()), headers(record),
                new Position(record.partition(), record.offset()));
    }

    /**
     * A record read from a retry or dead letter topic: it carries the stream of its origin topic and no
     * position, since its offset belongs to another topic (HLD §3).
     *
     * @param record       the record
     * @param originStream the stream of the topic the record was first published to
     * @return its delivery, without a position
     */
    public static Delivery fromRetryTopic(ConsumerRecord<?, ?> record, String originStream) {
        Objects.requireNonNull(record, "record");
        return new Delivery(originStream, key(record.key()), headers(record), null);
    }

    private static String key(Object key) {
        if (key instanceof String text) {
            return text;
        }
        if (key instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return null;
    }

    private static Map<String, String> headers(ConsumerRecord<?, ?> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            if (header.value() == null) {
                headers.remove(header.key());
            } else {
                headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        return headers;
    }
}
