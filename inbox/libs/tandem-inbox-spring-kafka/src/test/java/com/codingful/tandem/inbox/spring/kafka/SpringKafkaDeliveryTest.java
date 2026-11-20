package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.Position;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

/** Each case of LLD-spring §3.1. */
class SpringKafkaDeliveryTest {

    private static ConsumerRecord<String, byte[]> record(String topic, String originTopic) {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(topic, 2, 15L, "aggregate", new byte[0]);
        record.headers().add("ce_id", "7".getBytes(StandardCharsets.UTF_8));
        if (originTopic != null) {
            record.headers().add("kafka_dlt-original-topic", originTopic.getBytes(StandardCharsets.UTF_8));
        }
        return record;
    }

    @Test
    void anOrdinaryRecordIsOnTheStreamOfItsTopicWithItsPosition() {
        Delivery delivery = SpringKafkaDelivery.of(record("orders", null));

        assertThat(delivery.stream()).isEqualTo("orders");
        assertThat(delivery.position()).isEqualTo(new Position(2, 15));
        assertThat(delivery.key()).isEqualTo("aggregate");
        assertThat(delivery.header("ce_id")).contains("7");
    }

    @Test
    void anOrdinaryRecordIsOnTheStreamGiven() {
        Delivery delivery = SpringKafkaDelivery.of(record("orders", null), "billing-orders");

        assertThat(delivery.stream()).isEqualTo("billing-orders");
        assertThat(delivery.position()).isEqualTo(new Position(2, 15));
    }

    @Test
    void aDeadLetterRecordIsOnTheStreamOfItsOriginTopicWithoutAPosition() {
        Delivery delivery = SpringKafkaDelivery.of(record("orders-retry-0", "orders"));

        assertThat(delivery.stream()).isEqualTo("orders");
        assertThat(delivery.position()).isNull();
        assertThat(delivery.header("ce_id")).contains("7");
    }

    @Test
    void aDeadLetterRecordIsOnTheStreamGivenWithoutAPosition() {
        Delivery delivery = SpringKafkaDelivery.of(record("orders-dlt", "orders"), "billing-orders");

        assertThat(delivery.stream()).isEqualTo("billing-orders");
        assertThat(delivery.position()).isNull();
    }
}
