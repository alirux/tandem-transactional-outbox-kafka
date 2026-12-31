package com.codingful.tandem.inbox.benchmark;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import com.codingful.tandem.inbox.kafka.KafkaDelivery;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * The consumers of the paced scenarios: workers in one Kafka consumer group (real subscription, real
 * rebalance), each applying a record through the inbox in its own transaction and committing the offsets
 * after the batch. A worker can be crashed on purpose and replaced ({@code I7}, {@code E2}).
 */
public final class ConsumerGroup implements AutoCloseable {

    /** How a worker dies. */
    public enum Crash {
        /** After the transaction of a record committed, before its offset: the record comes back. */
        AFTER_COMMIT,
        /** In the middle of a transaction, which is rolled back: the work is abandoned. */
        IN_TRANSACTION
    }

    /** What the group did, across every worker it ever had. */
    public static final class Counts {
        /** Events applied. */
        public final LongAdder applied = new LongAdder();
        /** Events discarded as duplicates. */
        public final LongAdder duplicates = new LongAdder();
        /** Events discarded as order violations. */
        public final LongAdder violations = new LongAdder();
        /** Records whose transaction failed for a reason other than a crash on purpose. */
        public final LongAdder failures = new LongAdder();
        /** Crashes on purpose. */
        public final LongAdder crashes = new LongAdder();
        /** Attempts that failed and were made again, by kind of failure ({@link SqlFailures#kind}). */
        public final Map<String, LongAdder> retried = new ConcurrentHashMap<>();
        /** Effects the ledger refused because the event was already there: the inbox let a duplicate through. */
        public final LongAdder appliedTwice = new LongAdder();

        /** @return the failed attempts made again, of every kind */
        public long retries() {
            return retried.values().stream().mapToLong(LongAdder::sum).sum();
        }
    }

    /** What a scenario does for an event, in the transaction of the inbox. */
    @FunctionalInterface
    public interface Handler {
        /**
         * @param connection the connection of the transaction
         * @param event      the event
         * @param payload    its payload
         * @throws SQLException when a statement fails
         */
        void handle(Connection connection, InboxEvent event, byte[] payload) throws SQLException;
    }

    private static final class Stopped extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Stopped() {
            super("stopped while retrying", null, false, false);
        }
    }

    private static final class SimulatedCrash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SimulatedCrash() {
            super("simulated crash", null, false, false);
        }
    }

    private final BenchmarkEnvironment environment;
    private final String topic;
    private final String group;
    private final Inbox inbox;
    private final JdbcTransactions transactions;
    private final Latency latency;
    private volatile Latency fromPublish;
    private volatile Tap tap;
    private boolean untilApplied;
    private Handler handler = (connection, event, payload) -> Effect.apply(connection, event.source(),
            event.stream(), event.aggregateId(), event.id(), payload);
    private final Counts counts = new Counts();
    private final List<Worker> workers = new ArrayList<>();
    private final EnvelopeReader reader = new CloudEventsReader();
    private int next;

    /**
     * @param environment  the environment
     * @param topic        the topic
     * @param group        the Kafka consumer group
     * @param inbox        the inbox, built on {@code transactions}
     * @param transactions the transactions the inbox writes in
     * @param latency      where the latency from the intended time to the commit is recorded, or {@code null}
     */
    public ConsumerGroup(BenchmarkEnvironment environment, String topic, String group, Inbox inbox,
                         JdbcTransactions transactions, Latency latency) {
        this.environment = environment;
        this.topic = topic;
        this.group = group;
        this.inbox = inbox;
        this.transactions = transactions;
        this.latency = latency;
    }

    /**
     * Also records the latency from the relay's publish (the record's timestamp, set by the producer when it
     * sends) to the consumer's commit: the share of the chain that is the consumer's, Kafka included.
     *
     * @param fromPublish where to record it
     */
    public void recordFromPublish(Latency fromPublish) {
        this.fromPublish = fromPublish;
    }

    /**
     * What a diagnosis reads of every applied event ({@link E1Probe}).
     */
    public interface Tap {
        /**
         * @param endToEndNanos    from the intended time of the write to the commit, or -1 when unknown
         * @param fromPublishNanos from the relay's publish to the commit
         * @param inBatchNanos     from the return of the poll to the start of this record's transaction
         * @param serviceNanos     the transaction of this record, from its start to its commit
         */
        void applied(long endToEndNanos, long fromPublishNanos, long inBatchNanos, long serviceNanos);

        /** @param nanos the offset commit after a batch */
        void committed(long nanos);
    }

    /** @param tap also told of every applied event, or {@code null} */
    public void tap(Tap tap) {
        this.tap = tap;
    }

    /**
     * Tries a record again until it is handled, whatever the failure, as an error handler with no limit does. By
     * default only a conflict (a deadlock) is tried again. Set before {@link #start}.
     */
    public void retryUntilApplied() {
        this.untilApplied = true;
    }

    /** @param handler what an applied event does, instead of {@link Effect}; set before {@link #start} */
    public void handler(Handler handler) {
        this.handler = handler;
    }

    /** @return the counts of the group */
    public Counts counts() {
        return counts;
    }

    /**
     * Starts {@code size} workers and waits until each has its partitions.
     *
     * @param size the workers
     * @throws InterruptedException when interrupted
     */
    public void start(int size) throws InterruptedException {
        for (int i = 0; i < size; i++) {
            workers.add(spawn(i));
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        for (Worker worker : workers) {
            while (!worker.assigned && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
        }
    }

    /**
     * Crashes one worker, in turn, and starts another in its place.
     *
     * @param how how it dies
     * @throws InterruptedException when interrupted
     */
    public void crashOne(Crash how) throws InterruptedException {
        int slot = next++ % workers.size();
        Worker victim = workers.get(slot);
        victim.crash = how;
        victim.thread.join(Duration.ofSeconds(20).toMillis());
        if (victim.thread.isAlive()) {
            // Idle: nothing came to trip the crash. Stop it the polite way, the replacement is the same.
            victim.running = false;
            victim.thread.join(Duration.ofSeconds(10).toMillis());
        }
        workers.set(slot, spawn(slot));
    }

    private Worker spawn(int slot) {
        Worker worker = new Worker();
        worker.thread = new Thread(worker, "bench-consumer-" + group + "-" + slot);
        worker.thread.setDaemon(true);
        worker.thread.start();
        return worker;
    }

    @Override
    public void close() {
        for (Worker worker : workers) {
            worker.running = false;
        }
        for (Worker worker : workers) {
            try {
                worker.thread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private final class Worker implements Runnable {
        volatile boolean running = true;
        volatile boolean assigned;
        volatile Crash crash;
        Thread thread;
        long polledAt;

        @Override
        public void run() {
            Map<String, Object> config = Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, environment.bootstrapServers(),
                    ConsumerConfig.GROUP_ID_CONFIG, group,
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                    ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
            // Closed with no commit when it crashes: close() never commits with auto commit off.
            try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config, new StringDeserializer(),
                    new ByteArrayDeserializer())) {
                consumer.subscribe(List.of(topic));
                loop(consumer);
            } catch (SimulatedCrash e) {
                counts.crashes.increment();
            } catch (Stopped e) {
                // The record is not handled, and its offset is not committed.
            } catch (RuntimeException e) {
                System.err.println("consumer " + thread.getName() + " stopped: " + e);
            }
        }

        private void loop(KafkaConsumer<String, byte[]> consumer) {
            while (running) {
                try {
                    ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(100));
                    polledAt = System.nanoTime();
                    if (!consumer.assignment().isEmpty()) {
                        assigned = true;
                    }
                    for (ConsumerRecord<String, byte[]> record : batch) {
                        apply(record);
                        if (crash == Crash.AFTER_COMMIT) {
                            throw new SimulatedCrash();
                        }
                    }
                    if (!batch.isEmpty()) {
                        long commitStart = System.nanoTime();
                        consumer.commitSync();
                        Tap told = tap;
                        if (told != null) {
                            told.committed(System.nanoTime() - commitStart);
                        }
                    }
                } catch (org.apache.kafka.common.errors.InterruptException e) {
                    throw e;
                } catch (KafkaException e) {
                    // A rebalance in the middle of a commit, a broker that does not answer: the records
                    // come back after the next poll, and the inbox discards what was applied.
                    System.err.println("consumer " + thread.getName() + " retries: " + e);
                    sleep(200);
                }
            }
        }

        private void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running = false;
            }
        }

        private void apply(ConsumerRecord<String, byte[]> record) {
            Outcome outcome = null;
            long started = System.nanoTime();
            while (outcome == null) {
                try {
                    InboxEvent event = reader.read(KafkaDelivery.of(record));
                    outcome = transactions.call(connection -> inbox.apply(event, () -> {
                        if (crash == Crash.IN_TRANSACTION) {
                            throw new SimulatedCrash();
                        }
                        handler.handle(connection, event, record.value());
                    }));
                } catch (SimulatedCrash e) {
                    throw e;
                } catch (Exception e) {
                    boolean twice = SqlFailures.duplicateKey(e);
                    boolean conflict = SqlFailures.conflict(e);
                    if (twice || !(conflict || untilApplied)) {
                        (twice ? counts.appliedTwice : counts.failures).increment();
                        System.err.println("record failed: " + record.topic() + "-" + record.partition() + "@"
                                + record.offset() + " " + e);
                        return;
                    }
                    counts.retried.computeIfAbsent(SqlFailures.kind(e), kind -> new LongAdder()).increment();
                    if (!running) {
                        throw new Stopped();
                    }
                    if (!conflict) {
                        sleep(100);
                    }
                }
            }
            switch (outcome) {
                case APPLIED -> {
                    counts.applied.increment();
                    long publishedNanos = (System.currentTimeMillis() - record.timestamp()) * 1_000_000L;
                    Latency published = fromPublish;
                    if (published != null) {
                        published.record(publishedNanos);
                    }
                    long endToEnd = -1;
                    if (latency != null) {
                        long t0 = Payloads.parse(record.value()).t0();
                        if (t0 != 0) {
                            endToEnd = System.nanoTime() - t0;
                            latency.record(endToEnd);
                        }
                    }
                    Tap told = tap;
                    if (told != null) {
                        told.applied(endToEnd, publishedNanos, started - polledAt, System.nanoTime() - started);
                    }
                }
                case DUPLICATE -> counts.duplicates.increment();
                case ORDER_VIOLATION -> counts.violations.increment();
            }
        }
    }
}
