package com.codingful.tandem.inbox.benchmark;

import com.codingful.tandem.inbox.core.Outcome;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * The drain of the overhead rows (docs/LLD-benchmark.md §4.1): the topic is filled first, then the
 * consumer under test reads it as fast as it can. {@value RunConfig#DRAIN_CONSUMERS} threads, each with
 * its own partitions assigned by hand (no rebalance, so a record is handled once and only the inbox can
 * make a duplicate), the offsets committed after the transactions of each batch.
 */
public final class Drain {

    /** The bound of a drain, independent of {@code --duration} (docs/LLD-benchmark.md §7). */
    public static final Duration TIMEOUT = Duration.ofMinutes(5);

    /**
     * What a drain did.
     *
     * @param meter      throughput and failures
     * @param latency    the service times
     * @param applied    the records the inbox applied
     * @param duplicates the records it discarded as duplicates
     * @param violations the records it discarded as order violations
     * @param timedOut   whether the drain hit its bound before handling every record
     * @param retries    the transactions the database rolled back for a conflict, tried again
     * @param rows       the rows of the results
     */
    public record Result(DrainMeter.Result meter, Latency latency, long applied, long duplicates, long violations,
                         boolean timedOut, long retries, List<Row> rows) {
    }

    private Drain() {
    }

    /**
     * Drains a topic with a consumer under test.
     *
     * @param environment the environment
     * @param variant     the variant, for the rows
     * @param topic       the topic
     * @param group       the Kafka group the offsets are committed to
     * @param expected    the records on the topic
     * @param warmup      the seconds of warm up
     * @param processor   the consumer under test
     * @return the result
     * @throws Exception when the drain cannot run
     */
    public static Result run(BenchmarkEnvironment environment, String variant, String topic, String group,
                             long expected, int warmup, Processors.Processor processor) throws Exception {
        DrainMeter meter = new DrainMeter(expected, warmup);
        LongAdder applied = new LongAdder();
        LongAdder duplicates = new LongAdder();
        LongAdder violations = new LongAdder();
        LongAdder retries = new LongAdder();
        AtomicBoolean stop = new AtomicBoolean();
        List<Thread> threads = new ArrayList<>();
        int consumers = RunConfig.DRAIN_CONSUMERS;
        for (int i = 0; i < consumers; i++) {
            int index = i;
            Thread thread = new Thread(() -> consume(environment, topic, group, index, consumers, meter, processor,
                    applied, duplicates, violations, retries, stop), "bench-drain-" + variant + "-" + i);
            thread.setDaemon(true);
            threads.add(thread);
            thread.start();
        }
        environment.timeline().variant(variant, meter::processed);
        List<Row> cpuRows = List.of();
        boolean done;
        try {
            // The CPU of the measured window: from the end of the warm up to the last record.
            CpuUsage.Mark from = null;
            if (meter.awaitMeasuring(TIMEOUT)) {
                from = environment.mark(meter.processed());
            }
            done = meter.await(TIMEOUT);
            if (from != null && done) {
                CpuUsage.Mark to = environment.mark(meter.processed());
                cpuRows = new ArrayList<>(environment.window(from, to).rows(variant, environment.database()));
                cpuRows.add(Row.of(variant, "memory." + environment.database().label() + ".peak",
                        environment.databasePeakMemory(from, to) / 1024.0 / 1024.0, "MiB"));
            }
        } finally {
            environment.timeline().idle();
        }
        stop.set(true);
        for (Thread thread : threads) {
            thread.join(10_000);
        }
        List<Row> rows = new ArrayList<>(meter.rows(variant));
        rows.add(Row.of(variant, "records.handled", meter.processed(), "records"));
        rows.add(Row.of(variant, "transactions.retried", retries.sum(), "transactions"));
        rows.addAll(cpuRows);
        return new Result(meter.result(), meter.latency(), applied.sum(), duplicates.sum(), violations.sum(), !done,
                retries.sum(), rows);
    }

    private static void consume(BenchmarkEnvironment environment, String topic, String group, int index, int consumers,
                                DrainMeter meter, Processors.Processor processor, LongAdder applied,
                                LongAdder duplicates, LongAdder violations, LongAdder retries,
                                AtomicBoolean stop) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, environment.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config, new StringDeserializer(),
                new ByteArrayDeserializer())) {
            List<TopicPartition> mine = new ArrayList<>();
            for (int partition = index; partition < RunConfig.PARTITIONS; partition += consumers) {
                mine.add(new TopicPartition(topic, partition));
            }
            consumer.assign(mine);
            consumer.seekToBeginning(mine);
            while (!stop.get()) {
                ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, byte[]> record : batch) {
                    long start = meter.begin();
                    try {
                        Outcome outcome = process(processor, record, retries);
                        meter.end(start);
                        switch (outcome) {
                            case APPLIED -> applied.increment();
                            case DUPLICATE -> duplicates.increment();
                            case ORDER_VIOLATION -> violations.increment();
                        }
                    } catch (Exception | AssertionError e) {
                        meter.fail();
                        System.err.println("record failed: " + record.topic() + "-" + record.partition() + "@"
                                + record.offset() + " " + e);
                    }
                }
                if (!batch.isEmpty()) {
                    consumer.commitSync();
                }
            }
        }
    }

    /** A deadlock is a failed attempt, tried again as any Kafka error handler does; its time is in the service time. */
    private static Outcome process(Processors.Processor processor, ConsumerRecord<String, byte[]> record,
                                   LongAdder retries) throws Exception {
        while (true) {
            try {
                return processor.process(record);
            } catch (Exception e) {
                if (!SqlFailures.conflict(e)) {
                    throw e;
                }
                retries.increment();
            }
        }
    }
}
