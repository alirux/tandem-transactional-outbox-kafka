package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.support.KafkaHeaders;

/**
 * A {@code ConsumerRecord} to a {@link Delivery}, aware of Spring's dead letter headers (LLD-spring §3.1).
 * A record that carries {@code kafka_dlt-original-topic}, set by Spring's
 * {@code DeadLetterPublishingRecoverer} and by its retry topics, is read with
 * {@link KafkaDelivery#fromRetryTopic}: the stream is the one given, else the origin topic, and there is no
 * position (HLD §3). Any other record is read with {@link KafkaDelivery#of(ConsumerRecord, String)}.
 *
 * <pre>{@code
 * InboxEvent event = reader.read(SpringKafkaDelivery.of(record));
 * }</pre>
 */
public final class SpringKafkaDelivery {

    private SpringKafkaDelivery() {
    }

    /**
     * @param record the record
     * @return its delivery, on the stream of its origin topic when it carries Spring's dead letter header,
     *         else of its topic
     */
    public static Delivery of(ConsumerRecord<?, ?> record) {
        return of(record, null);
    }

    /**
     * @param record the record
     * @param stream the configured logical stream (HLD §3), or {@code null} for the default of
     *               {@link #of(ConsumerRecord)}
     * @return its delivery, on that stream
     */
    public static Delivery of(ConsumerRecord<?, ?> record, String stream) {
        Objects.requireNonNull(record, "record");
        Header origin = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
        if (origin != null && origin.value() != null) {
            return KafkaDelivery.fromRetryTopic(record,
                    stream != null ? stream : new String(origin.value(), StandardCharsets.UTF_8));
        }
        return stream != null ? KafkaDelivery.of(record, stream) : KafkaDelivery.of(record);
    }
}
