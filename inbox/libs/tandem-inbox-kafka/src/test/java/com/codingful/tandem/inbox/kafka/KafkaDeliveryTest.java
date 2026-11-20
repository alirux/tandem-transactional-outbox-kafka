package com.codingful.tandem.inbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.Position;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

class KafkaDeliveryTest {

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static <K> ConsumerRecord<K, byte[]> record(K key, RecordHeaders headers) {
        return new ConsumerRecord<>("orders", 3, 42L, 0L, TimestampType.NO_TIMESTAMP_TYPE, 0, 0, key,
                utf8("payload"), headers, java.util.Optional.empty());
    }

    private static RecordHeaders headers() {
        return new RecordHeaders();
    }

    @Test
    void GIVEN_a_record_WHEN_of_THEN_the_stream_is_the_topic_and_the_position_the_partition_and_offset() {
        Delivery delivery = KafkaDelivery.of(record("k", headers()));

        assertThat(delivery.stream()).isEqualTo("orders");
        assertThat(delivery.position()).isEqualTo(new Position(3, 42L));
    }

    @Test
    void GIVEN_a_configured_stream_WHEN_of_THEN_the_stream_is_the_given_name_and_the_position_is_kept() {
        Delivery delivery = KafkaDelivery.of(record("k", headers()), "orders-main");

        assertThat(delivery.stream()).isEqualTo("orders-main");
        assertThat(delivery.position()).isEqualTo(new Position(3, 42L));
    }

    @Test
    void GIVEN_a_retry_topic_record_WHEN_fromRetryTopic_THEN_the_stream_is_the_origin_and_there_is_no_position() {
        RecordHeaders headers = headers();
        headers.add("ce_id", utf8("7"));

        Delivery delivery = KafkaDelivery.fromRetryTopic(record("k", headers), "orders");

        assertThat(delivery.stream()).isEqualTo("orders");
        assertThat(delivery.position()).isNull();
        assertThat(delivery.key()).isEqualTo("k");
        assertThat(delivery.headers()).containsEntry("ce_id", "7");
    }

    @Test
    void GIVEN_a_string_key_WHEN_mapped_THEN_it_is_kept_as_is() {
        assertThat(KafkaDelivery.of(record("order-1", headers())).key()).isEqualTo("order-1");
    }

    @Test
    void GIVEN_a_byte_array_key_WHEN_mapped_THEN_it_is_decoded_as_utf8() {
        assertThat(KafkaDelivery.of(record(utf8("order-é"), headers())).key()).isEqualTo("order-é");
    }

    @Test
    void GIVEN_a_missing_key_WHEN_mapped_THEN_the_key_is_null() {
        assertThat(KafkaDelivery.of(record((String) null, headers())).key()).isNull();
    }

    @Test
    void GIVEN_a_key_of_another_type_WHEN_mapped_THEN_the_key_is_null() {
        assertThat(KafkaDelivery.of(record(12L, headers())).key()).isNull();
        assertThat(KafkaDelivery.of(record(new Object(), headers())).key()).isNull();
    }

    @Test
    void GIVEN_headers_WHEN_mapped_THEN_each_is_decoded_as_utf8() {
        RecordHeaders headers = headers();
        headers.add("ce_source", utf8("/tandem/orders"));
        headers.add("ce_subject", utf8("café"));

        Delivery delivery = KafkaDelivery.of(record("k", headers));

        assertThat(delivery.headers()).isEqualTo(Map.of("ce_source", "/tandem/orders", "ce_subject", "café"));
    }

    @Test
    void GIVEN_a_repeated_header_name_WHEN_mapped_THEN_the_last_one_wins() {
        RecordHeaders headers = headers();
        headers.add("ce_id", utf8("1"));
        headers.add("ce_id", utf8("2"));
        headers.add("ce_id", utf8("3"));

        assertThat(KafkaDelivery.of(record("k", headers)).headers()).isEqualTo(Map.of("ce_id", "3"));
    }

    @Test
    void GIVEN_a_header_with_a_null_value_WHEN_mapped_THEN_it_is_left_out() {
        RecordHeaders headers = headers();
        headers.add("ce_id", utf8("1"));
        headers.add("ce_time", null);

        assertThat(KafkaDelivery.of(record("k", headers)).headers()).isEqualTo(Map.of("ce_id", "1"));
    }

    @Test
    void GIVEN_a_null_valued_last_header_WHEN_mapped_THEN_it_hides_the_earlier_one() {
        RecordHeaders headers = headers();
        headers.add("ce_id", utf8("1"));
        headers.add("ce_id", null);

        assertThat(KafkaDelivery.of(record("k", headers)).headers()).doesNotContainKey("ce_id");
    }

    @Test
    void GIVEN_a_null_valued_header_before_a_valued_one_WHEN_mapped_THEN_the_valued_last_one_wins() {
        RecordHeaders headers = headers();
        headers.add("ce_id", null);
        headers.add("ce_id", utf8("5"));

        assertThat(KafkaDelivery.of(record("k", headers)).headers()).isEqualTo(Map.of("ce_id", "5"));
    }

    @Test
    void GIVEN_a_null_record_WHEN_mapped_THEN_a_NullPointerException_names_it() {
        assertThatNullPointerException().isThrownBy(() -> KafkaDelivery.of(null)).withMessageContaining("record");
        assertThatNullPointerException().isThrownBy(() -> KafkaDelivery.of(null, "s")).withMessageContaining("record");
        assertThatNullPointerException().isThrownBy(() -> KafkaDelivery.fromRetryTopic(null, "s"))
                .withMessageContaining("record");
    }
}
