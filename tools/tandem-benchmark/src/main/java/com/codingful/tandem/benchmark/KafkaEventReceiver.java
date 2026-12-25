package com.codingful.tandem.benchmark;

import com.codingful.tandem.core.CloudEventsHeaders;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;

/** Drains {@code poll} into the harness's neutral shape; the whole batch shares one receive stamp. */
final class KafkaEventReceiver implements EventReceiver {

    private final KafkaConsumer<String, byte[]> consumer;

    KafkaEventReceiver(KafkaConsumer<String, byte[]> consumer) {
        this.consumer = consumer;
    }

    @Override
    public List<ReceivedEvent> poll(Duration timeout) {
        ConsumerRecords<String, byte[]> records;
        try {
            records = consumer.poll(timeout);
        } catch (WakeupException stopping) {
            return List.of();
        }
        long receivedNanos = System.nanoTime();
        List<ReceivedEvent> events = new ArrayList<>(records.count());
        for (ConsumerRecord<String, byte[]> record : records) {
            events.add(new ReceivedEvent(record.key(), headerLong(record, CloudEventsHeaders.CE_SEQ),
                    headerLong(record, BenchmarkHeaders.T0_NANOS), receivedNanos));
        }
        return events;
    }

    @Override
    public void wakeup() {
        consumer.wakeup();
    }

    @Override
    public void close() {
        consumer.close();
    }

    private static long headerLong(ConsumerRecord<String, byte[]> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null) {
            return -1;
        }
        try {
            return Long.parseLong(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException notANumber) {
            return -1;
        }
    }
}
