package com.codingful.tandem.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import java.nio.charset.StandardCharsets;
import com.codingful.tandem.core.EncodedMessage;
import com.codingful.tandem.test.MessageEncoderContract;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.v1.CloudEventV1;
import io.cloudevents.kafka.KafkaMessageFactory;
import java.time.Instant;
import java.util.Locale;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

/**
 * Covers the Kafka binding only. Which attributes the envelope carries, and where each one comes
 * from, belongs to {@code CloudEventFactory} in {@code tandem-cloudevents} and is asserted there.
 */
class CloudEventEncoderTest {

    private static final String SOURCE = "/tandem/orders";
    private final KafkaMessageEncoder encoder =
            KafkaMessageEncoder.cloudEvents(TopicRouter.kebabWithSuffix("-topic"), KafkaRelayConfig.of(SOURCE));

    private static OutboxRecord.Builder recordOf(OutboxMessage message) {
        return OutboxRecord.builder().id(42).message(message).createdAt(Instant.parse("2024-01-01T00:00:00Z"));
    }

    private static String header(ProducerRecord<String, byte[]> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void GIVEN_a_record_WHEN_encoded_THEN_the_binary_cloudevent_carries_the_mapped_attributes_and_body() {
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-7").aggregateType("Order").type("com.acme.order.placed").seq(5)
                .payload("{\"amount\":1}".getBytes(StandardCharsets.UTF_8))
                .contentType("application/json").header("correlation-id", "corr-9").build()).build();

        ProducerRecord<String, byte[]> encoded = encoder.encode(record);

        assertThat(encoded.topic()).isEqualTo("order-topic");
        assertThat(encoded.key()).isEqualTo("order-7");
        assertThat(new String(encoded.value(), StandardCharsets.UTF_8)).isEqualTo("{\"amount\":1}");
        assertThat(header(encoded, "ce_id")).isEqualTo("42");
        assertThat(header(encoded, "ce_source")).isEqualTo(SOURCE);
        assertThat(header(encoded, "ce_type")).isEqualTo("com.acme.order.placed");
        assertThat(header(encoded, "ce_subject")).isEqualTo("order-7");
        assertThat(header(encoded, CloudEventsHeaders.CE_SEQ)).isEqualTo("5");
        assertThat(header(encoded, CloudEventsHeaders.CE_PARTITION_KEY)).isEqualTo("order-7");
        assertThat(header(encoded, TandemHeaders.CONTENT_TYPE)).isEqualTo("application/json");
        assertThat(header(encoded, "correlation-id")).isEqualTo("corr-9");
    }

    @Test
    void GIVEN_a_stored_data_schema_header_WHEN_encoded_THEN_it_becomes_the_cloudevent_data_schema_not_a_passthrough() {
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.DATA_SCHEMA, "https://schemas.example/order").build()).build();

        ProducerRecord<String, byte[]> encoded = encoder.encode(record);
        assertThat(header(encoded, "ce_dataschema")).isEqualTo("https://schemas.example/order");
        assertThat(header(encoded, "dataschema")).isNull();   // not duplicated as a raw header
    }

    @Test
    void GIVEN_a_forwarded_event_id_in_the_headers_WHEN_a_new_event_is_encoded_THEN_its_identity_comes_from_its_own_row() {
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-forwarded").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8))
                .header(CloudEventsHeaders.CE_ID, "upstream-event-id").build()).build();

        ProducerRecord<String, byte[]> encoded = encoder.encode(record);

        assertThat(header(encoded, CloudEventsHeaders.CE_ID)).isEqualTo(Long.toString(record.id()));
        assertThat(encoded.headers().headers(CloudEventsHeaders.CE_ID)).hasSize(1);
    }

    @Test
    void GIVEN_an_unsequenced_event_with_a_forwarded_sequence_header_WHEN_encoded_THEN_no_sequence_is_published() {
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-unsequenced").aggregateType("Order").unsequenced()
                .payload("{}".getBytes(StandardCharsets.UTF_8))
                .header(CloudEventsHeaders.CE_SEQ, "upstream-sequence").build()).build();

        assertThat(encoder.encode(record).headers().headers(CloudEventsHeaders.CE_SEQ)).isEmpty();
    }

    @Test
    void GIVEN_forwarded_attribute_headers_spelled_in_another_case_WHEN_a_consumer_reads_the_event_THEN_its_identity_and_sequence_come_from_its_own_row() {
        // A consumer's CloudEvents reader takes any header after the ce_ prefix as an attribute, lower-casing
        // its name, and the passthrough headers come after the envelope's: ce_ID would replace the event's
        // id, and ce_Seq would number an event its writer declared unsequenced.
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-forwarded").aggregateType("Order").unsequenced()
                .payload("{}".getBytes(StandardCharsets.UTF_8))
                .header(CloudEventsHeaders.BINARY_PREFIX + CloudEventV1.ID.toUpperCase(Locale.ROOT), "upstream-event-id")
                .header(CloudEventsHeaders.BINARY_PREFIX + "Seq", "upstream-sequence").build()).build();

        ProducerRecord<String, byte[]> encoded = encoder.encode(record);
        CloudEvent read = KafkaMessageFactory.createReader(encoded.headers(), encoded.value()).toEvent();

        assertThat(read.getId()).isEqualTo(Long.toString(record.id()));
        assertThat(read.getExtensionNames()).doesNotContain(CloudEventsHeaders.EXT_SEQ);
    }

    @Test
    void GIVEN_an_extension_the_envelope_does_not_set_WHEN_encoded_THEN_the_row_header_reaches_the_consumer() {
        String tenantHeader = CloudEventsHeaders.BINARY_PREFIX + "tenant";
        String tenant = "acme";
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("order-tenant").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8))
                .header(tenantHeader, tenant).build()).build();

        assertThat(header(encoder.encode(record), tenantHeader)).isEqualTo(tenant);
    }

    @Test
    void GIVEN_a_camel_case_aggregate_type_WHEN_encoded_THEN_the_topic_is_kebab_cased() {
        OutboxRecord record = recordOf(OutboxMessage.builder()
                .aggregateId("ol-1").aggregateType("OrderLine").seq(1).payload("{}".getBytes()).build()).build();

        assertThat(encoder.encode(record).topic()).isEqualTo("order-line-topic");
    }

    @Test
    void GIVEN_the_default_kafka_envelope_WHEN_it_is_held_to_the_encoder_contract_THEN_it_keeps_every_invariant() {
        MessageEncoderContract contract = MessageEncoderContract
                .of(record -> asEncodedMessage(encoder.encode(record)), MessageEncoderContract.header(CloudEventsHeaders.CE_ID))
                .consumesHeaders(TandemHeaders.CONTENT_TYPE, TandemHeaders.DATA_SCHEMA);

        assertThatCode(contract::verify).doesNotThrowAnyException();
    }

    /** The test's view of a Kafka record as the neutral message the contract reads: topic, key, value, headers. */
    private static EncodedMessage asEncodedMessage(ProducerRecord<String, byte[]> record) {
        Map<String, byte[]> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), header.value());
        }
        return new EncodedMessage(record.topic(), record.key(), record.value(), headers);
    }
}
