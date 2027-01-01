package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.spring.Inboxes;
import java.util.Collection;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.support.KafkaUtils;

/**
 * Hands each call to the application's own listener, with the method the container would have called on it,
 * then tells the inboxes which partitions the container lost (LLD-observability §7.2). With no listener, it logs
 * the change of partitions, as the default listener of Spring Kafka it takes the place of.
 */
final class InboxContainerRebalanceListener implements ConsumerAwareRebalanceListener {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.spring.kafka");

    private final Supplier<Inboxes> inboxes;
    private final Function<String, Set<String>> streamsOf;
    private final ConsumerAwareRebalanceListener application;

    /**
     * @param inboxes     the inboxes of the application, asked for at a rebalance and not before; may give
     *                    {@code null}
     * @param streamsOf   the streams the events of a topic are read under, beside the topic itself
     * @param application the application's own listener, or {@code null}
     */
    InboxContainerRebalanceListener(Supplier<Inboxes> inboxes, Function<String, Set<String>> streamsOf,
            ConsumerRebalanceListener application) {
        this.inboxes = Objects.requireNonNull(inboxes, "inboxes");
        this.streamsOf = Objects.requireNonNull(streamsOf, "streamsOf");
        this.application = application == null ? new Logging()
                : application instanceof ConsumerAwareRebalanceListener aware ? aware : new Plain(application);
    }

    /** A failure here is logged: it must not stop a rebalance. */
    private void release(Collection<TopicPartition> partitions) {
        try {
            Inboxes all = inboxes.get();
            if (all == null) {
                return;
            }
            for (TopicPartition partition : partitions) {
                all.released(partition.topic(), partition.partition());
                for (String stream : streamsOf.apply(partition.topic())) {
                    all.released(stream, partition.partition());
                }
            }
        } catch (RuntimeException e) {
            LOG.warn("partitions not released: group={} partitions={}", KafkaUtils.getConsumerGroupId(), partitions, e);
        }
    }

    // Released after the application's listener, which may wait there for records applied on other threads: one
    // that fails meanwhile reports its partition stuck. In a finally, since that listener may throw.

    @Override
    public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        try {
            application.onPartitionsRevokedBeforeCommit(consumer, partitions);
        } finally {
            release(partitions);
        }
    }

    @Override
    public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        try {
            application.onPartitionsRevokedAfterCommit(consumer, partitions);
        } finally {
            release(partitions);
        }
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        try {
            application.onPartitionsLost(consumer, partitions);
        } finally {
            release(partitions);
        }
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        application.onPartitionsAssigned(consumer, partitions);
    }

    // The container never calls these three; a listener the application puts around this one may.

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        try {
            application.onPartitionsRevoked(partitions);
        } finally {
            release(partitions);
        }
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        try {
            application.onPartitionsLost(partitions);
        } finally {
            release(partitions);
        }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        application.onPartitionsAssigned(partitions);
    }

    /** A listener that does not know Spring's consumer aware methods, whose defaults call these three. */
    private record Plain(ConsumerRebalanceListener listener) implements ConsumerAwareRebalanceListener {

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            listener.onPartitionsRevoked(partitions);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            listener.onPartitionsLost(partitions);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            listener.onPartitionsAssigned(partitions);
        }
    }

    private static final class Logging implements ConsumerAwareRebalanceListener {

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            LOG.info("partitions revoked: group={} partitions={}", KafkaUtils.getConsumerGroupId(), partitions);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            LOG.info("partitions lost: group={} partitions={}", KafkaUtils.getConsumerGroupId(), partitions);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            LOG.info("partitions assigned: group={} partitions={}", KafkaUtils.getConsumerGroupId(), partitions);
        }
    }
}
