package com.codingful.tandem.inbox.spring.kafka;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultBackOffHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.BackOff;

/**
 * Spring Kafka's {@code DefaultErrorHandler}, waiting for a retry with the partition of the failed record
 * paused instead of the consumer's thread asleep (LLD-spring §3.4). The thread serves every partition
 * assigned to it, so asleep it would hold all of them back, and leave the group when the pause outlasts
 * {@code max.poll.interval.ms}.
 */
final class PartitionRetryErrorHandler extends DefaultErrorHandler {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring.kafka");

    private final PartitionPause pause;

    /**
     * @param recoverer what to do with a record whose attempts are over; {@code null} for Spring Kafka's
     *                  default, never reached by a back off without a limit
     * @param backOff   the pauses between the attempts of a record
     */
    PartitionRetryErrorHandler(ConsumerRecordRecoverer recoverer, BackOff backOff) {
        this(recoverer, backOff, new PartitionPause());
    }

    private PartitionRetryErrorHandler(ConsumerRecordRecoverer recoverer, BackOff backOff, PartitionPause pause) {
        super(recoverer, backOff, pause);
        this.pause = pause;
    }

    @Override
    public void handleRemaining(Exception thrownException, List<ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer,
            MessageListenerContainer container) {
        pause.failed.set(records.isEmpty() ? null : partitionOf(records.get(0)));
        try {
            super.handleRemaining(thrownException, records, consumer, container);
        } finally {
            pause.failed.remove();
        }
    }

    private static TopicPartition partitionOf(ConsumerRecord<?, ?> record) {
        return new TopicPartition(record.topic(), record.partition());
    }

    /** Spring Kafka asks for the pause without naming the record, so the handler leaves its partition here. */
    private static final class PartitionPause implements BackOffHandler {

        /**
         * How long after a failure no waiting partition of the same thread is resumed. A failure makes the thread
         * read the other partitions again, and that read may first wait for one already at the broker
         * ({@code fetch.max.wait.ms}, 500 ms by default). A retry due sooner would be read first, fail, and
         * discard their records again, for as long as the retries keep that pace.
         */
        private static final long QUIET_NANOS = TimeUnit.SECONDS.toNanos(1);

        /** A thread per pause, at most one a second for each consumer: a shared pool may be busy. */
        private static final Executor PAUSES = task -> {
            Thread thread = new Thread(task, "tandem-inbox-partition-pause");
            thread.setDaemon(true);
            thread.start();
        };

        private final ThreadLocal<TopicPartition> failed = new ThreadLocal<>();
        /** Per consumer thread, the {@link System#nanoTime()} before which no partition is resumed. */
        private final ThreadLocal<AtomicLong> quietUntil = ThreadLocal.withInitial(AtomicLong::new);
        private final BackOffHandler sleep = new DefaultBackOffHandler();

        @Override
        public void onNextBackOff(MessageListenerContainer container, Exception exception, long nextBackOff) {
            TopicPartition partition = failed.get();
            // A batch listener's failure names no single partition. A container being stopped holds the lock
            // the pause needs until this thread ends; the sleep returns at once for it.
            if (partition == null || container == null || !container.isRunning() || !paused(container, partition)) {
                sleep.onNextBackOff(container, exception, nextBackOff);
                return;
            }
            AtomicLong quiet = quietUntil.get();
            quiet.set(System.nanoTime() + QUIET_NANOS);
            resumeAfter(TimeUnit.MILLISECONDS.toNanos(nextBackOff), container, partition, quiet);
        }

        /**
         * Pauses the partition, unless the container is being stopped. The pause needs the lock that a stop holds
         * while it waits for this thread, so another thread asks for it: a stop that comes after the check of the
         * caller would otherwise wait for its whole timeout. Never throws: the handler has still to seek back to
         * the failed record.
         *
         * @return whether the partition is paused
         */
        private static boolean paused(MessageListenerContainer container, TopicPartition partition) {
            CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> container.pausePartition(partition), PAUSES);
            boolean interrupted = false;
            try {
                while (container.isRunning()) {
                    try {
                        pause.get(10, TimeUnit.MILLISECONDS);
                        return true;
                    } catch (TimeoutException waiting) {
                        // the lock is taken: by a stop, or for a moment by another request
                    } catch (InterruptedException e) {
                        interrupted = true;   // for the container to see, once the partition waits
                    } catch (ExecutionException e) {
                        LOG.warn("partition not paused, the thread waits instead: topic={} partition={}",
                                partition.topic(), partition.partition(), e.getCause());
                        return false;
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            // Granted once the stop is over: taken back, or the container started again would not read the partition.
            // By another thread, since it needs the same lock.
            pause.thenRunAsync(() -> container.resumePartition(partition), PAUSES);
            return false;
        }

        private static void resumeAfter(long nanos, MessageListenerContainer container, TopicPartition partition, AtomicLong quiet) {
            CompletableFuture.delayedExecutor(nanos, TimeUnit.NANOSECONDS).execute(() -> {
                long left = quiet.get() - System.nanoTime();
                if (left > 0) {
                    resumeAfter(left, container, partition, quiet);
                } else {
                    container.resumePartition(partition);
                }
            });
        }
    }
}
