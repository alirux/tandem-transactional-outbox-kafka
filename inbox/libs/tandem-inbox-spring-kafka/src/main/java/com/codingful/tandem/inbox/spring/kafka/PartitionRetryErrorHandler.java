package com.codingful.tandem.inbox.spring.kafka;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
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

        private final ThreadLocal<TopicPartition> failed = new ThreadLocal<>();
        private final BackOffHandler sleep = new DefaultBackOffHandler();

        @Override
        public void onNextBackOff(MessageListenerContainer container, Exception exception, long nextBackOff) {
            TopicPartition partition = failed.get();
            // A batch listener's failure names no single partition. A container being stopped holds the lock
            // the pause needs until this thread ends; the sleep returns at once for it.
            if (partition == null || container == null || !container.isRunning()) {
                sleep.onNextBackOff(container, exception, nextBackOff);
                return;
            }
            container.pausePartition(partition);
            CompletableFuture.delayedExecutor(nextBackOff, TimeUnit.MILLISECONDS)
                    .execute(() -> container.resumePartition(partition));
        }
    }
}
