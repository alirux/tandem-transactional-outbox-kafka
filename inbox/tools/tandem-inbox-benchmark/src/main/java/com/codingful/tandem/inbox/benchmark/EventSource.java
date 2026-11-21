package com.codingful.tandem.inbox.benchmark;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Writes CloudEvents records straight to Kafka, as Tandem would (docs/LLD-benchmark.md §4.1): the headers
 * {@code ce_id}, {@code ce_source}, {@code ce_subject}, {@code ce_type}, {@code ce_specversion} and
 * {@code ce_time}, the aggregate id as the key, a 128 byte JSON payload. Used by the inbox only scenarios;
 * the end to end ones have Tandem write the records.
 */
public final class EventSource implements AutoCloseable {

    /** The {@code ce_source} of the events written here. */
    public static final String SOURCE = "/bench";

    /** What was sent: the distinct events, the duplicates sent again, and the sum of the amounts of the distinct. */
    public record Sent(long distinct, long duplicates, long amountSum) {
        /** @return every record on the topic */
        public long records() {
            return distinct + duplicates;
        }
    }

    private final KafkaProducer<String, byte[]> producer;
    private final AtomicLong failures = new AtomicLong();

    /** @param bootstrapServers the Kafka cluster */
    public EventSource(String bootstrapServers) {
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.ACKS_CONFIG, "all",
                ProducerConfig.LINGER_MS_CONFIG, "5",
                // One request in flight keeps the order of a partition across a retry. Not idempotent on purpose:
                // a producer on a topic created a moment ago can meet NOT_LEADER_OR_FOLLOWER and then a stuck sequence.
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false",
                ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1"),
                new StringSerializer(), new ByteArraySerializer());
    }

    /**
     * The record of the {@code index}th distinct event: aggregate {@code index % aggregates}, id
     * {@code index / aggregates + 1}, so the ids of an aggregate grow by one and follow the order sent.
     *
     * @param topic      the topic
     * @param namespace  the prefix of the aggregate ids, so that scenarios do not share aggregates
     * @param aggregates how many aggregates there are
     * @param index      the index of the event, from 0
     * @param t0         the intended time of the event, or 0
     * @return the record
     */
    public static ProducerRecord<String, byte[]> record(String topic, String namespace, int aggregates, long index,
                                                        long t0) {
        String aggregate = namespace + "-" + (index % aggregates);
        long id = index / aggregates + 1;
        return record(topic, aggregate, id, amountOf(index), t0);
    }

    /**
     * @param index the index of an event
     * @return its amount, from 1 to 9
     */
    public static long amountOf(long index) {
        return 1 + index % 9;
    }

    /**
     * @param topic     the topic
     * @param aggregate the aggregate, also the record key
     * @param id        the {@code ce_id}
     * @param amount    the amount of the event
     * @param t0        the intended time, or 0
     * @return the record
     */
    public static ProducerRecord<String, byte[]> record(String topic, String aggregate, long id, long amount, long t0) {
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, aggregate,
                Payloads.json(Payloads.customerOf(aggregate), amount, t0));
        header(record, "ce_id", Long.toString(id));
        header(record, "ce_source", SOURCE);
        header(record, "ce_subject", aggregate);
        header(record, "ce_type", "bench.event");
        header(record, "ce_specversion", "1.0");
        header(record, "ce_time", DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(OffsetDateTime.now(ZoneOffset.UTC)));
        // As a producer with tracing on writes it, so the tracing variants have a parent to follow.
        long seed = aggregate.hashCode() * 31L + id;
        header(record, "traceparent", "00-" + hex(seed, 32) + "-" + hex(id, 16) + "-01");
        return record;
    }

    /** A non zero hexadecimal number of a fixed width, as a trace id or a span id needs. */
    private static String hex(long value, int width) {
        String digits = Long.toHexString(value | 1L);
        return "0".repeat(width - digits.length()) + digits;
    }

    private static void header(ProducerRecord<String, byte[]> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Fills a topic: {@code distinct} events, and a second copy straight after every event chosen by the
     * duplicate ratio (a republish, as a relay failover would produce).
     *
     * @param topic            the topic
     * @param namespace        the aggregate namespace
     * @param distinct         how many distinct events
     * @param aggregates       how many aggregates they spread over
     * @param duplicatePercent 0, or a divisor of 100 (10 and 100 are the ones used)
     * @return what was sent
     * @throws Exception when a send fails
     */
    public Sent fill(String topic, String namespace, long distinct, int aggregates, int duplicatePercent)
            throws Exception {
        long duplicates = 0;
        long sum = 0;
        int every = duplicatePercent == 0 ? 0 : 100 / duplicatePercent;
        for (long i = 0; i < distinct; i++) {
            ProducerRecord<String, byte[]> record = record(topic, namespace, aggregates, i, 0);
            send(record);
            sum += amountOf(i);
            if (every != 0 && i % every == 0) {
                send(record);
                duplicates++;
            }
        }
        producer.flush();
        if (failures.get() > 0) {
            throw new IllegalStateException(failures.get() + " sends failed while filling " + topic);
        }
        return new Sent(distinct, duplicates, sum);
    }

    /**
     * Sends one record without waiting.
     *
     * @param record the record
     */
    public void send(ProducerRecord<String, byte[]> record) {
        producer.send(record, (metadata, error) -> {
            if (error != null) {
                failures.incrementAndGet();
            }
        });
    }

    /** @return the sends that failed so far */
    public long failures() {
        return failures.get();
    }

    /** Sends what is buffered. */
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }
}
