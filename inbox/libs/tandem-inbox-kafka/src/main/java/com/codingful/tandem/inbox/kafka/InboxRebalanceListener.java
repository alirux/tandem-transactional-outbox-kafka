package com.codingful.tandem.inbox.kafka;

import com.codingful.tandem.inbox.core.port.Inbox;
import java.util.Collection;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;

/**
 * Tells an inbox which partitions this consumer lost, so that a partition stopped on a failed event is no
 * longer reported as stuck by the instance it left (LLD-observability §7.1). For a consumer that owns its poll
 * loop: {@code consumer.subscribe(topics, new InboxRebalanceListener(inbox))}. On Spring Kafka the
 * autoconfiguration does the same by itself.
 *
 * <p>Kafka calls it on the thread that polls. A loop that applies its records on other threads waits for them
 * before the partitions are given back, in a listener of its own that then calls {@link Inbox#released}.
 *
 * @since 0.2
 */
public final class InboxRebalanceListener implements ConsumerRebalanceListener {

    private final Inbox inbox;
    private final String stream;

    /**
     * For events whose stream is their topic, as {@link KafkaDelivery#of(org.apache.kafka.clients.consumer.ConsumerRecord)}
     * reads them.
     *
     * @param inbox the inbox that applies the events of the consumer
     * @throws NullPointerException when {@code inbox} is {@code null}
     */
    public InboxRebalanceListener(Inbox inbox) {
        this.inbox = Objects.requireNonNull(inbox, "inbox");
        this.stream = null;
    }

    /**
     * For a consumer that gives its events a stream name of its own.
     *
     * @param inbox  the inbox that applies the events of the consumer
     * @param stream the name given to {@link KafkaDelivery#of(org.apache.kafka.clients.consumer.ConsumerRecord, String)},
     *               used for every topic of the consumer
     * @throws NullPointerException when an argument is {@code null}
     */
    public InboxRebalanceListener(Inbox inbox, String stream) {
        this.inbox = Objects.requireNonNull(inbox, "inbox");
        this.stream = Objects.requireNonNull(stream, "stream");
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            inbox.released(stream == null ? partition.topic() : stream, partition.partition());
        }
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        onPartitionsRevoked(partitions);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Nothing: a partition that comes back is stuck again only when its event fails again.
    }
}
