package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.spring.Inboxes;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

/** The listener of LLD-observability §7.2, called as a listener container calls it. */
class InboxContainerRebalanceListenerTest {

    private static final List<TopicPartition> PARTITIONS = List.of(new TopicPartition("orders", 2));

    /** What happened, in order: the releases and the calls to the application's listener. */
    private final List<String> calls = new ArrayList<>();

    private final Inboxes inboxes = new Inboxes() {
        @Override
        public Inbox named(String consumer) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Inbox named(String consumer, OrderViolationPolicy policy) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void released(String stream, int partition) {
            calls.add("released " + stream + "/" + partition);
        }
    };

    private InboxContainerRebalanceListener around(ConsumerRebalanceListener application) {
        return new InboxContainerRebalanceListener(() -> inboxes, topic -> Set.of(), application);
    }

    /** As the container: a consumer aware listener gets the methods that carry the consumer. */
    private static void rebalance(ConsumerAwareRebalanceListener listener) {
        listener.onPartitionsRevokedBeforeCommit(null, PARTITIONS);
        listener.onPartitionsRevokedAfterCommit(null, PARTITIONS);
        listener.onPartitionsAssigned(null, PARTITIONS);
        listener.onPartitionsLost(null, PARTITIONS);
    }

    @Test
    void GIVEN_a_plain_listener_of_the_application_WHEN_partitions_move_THEN_it_is_called_once_for_each_change() {
        rebalance(around(new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                calls.add("revoked");
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                calls.add("assigned");
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                calls.add("lost");
            }
        }));

        assertThat(calls).containsExactly("revoked", "released orders/2", "released orders/2", "assigned", "lost",
                "released orders/2");
    }

    @Test
    void GIVEN_a_consumer_aware_listener_of_the_application_WHEN_partitions_move_THEN_it_keeps_its_own_methods() {
        rebalance(around(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                calls.add("before commit");
            }

            @Override
            public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                calls.add("after commit");
            }

            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                calls.add("assigned");
            }

            @Override
            public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                calls.add("lost");
            }
        }));

        assertThat(calls).containsExactly("before commit", "released orders/2", "after commit", "released orders/2",
                "assigned", "lost", "released orders/2");
    }

    @Test
    void GIVEN_a_listener_of_the_application_that_fails_WHEN_a_partition_is_revoked_THEN_it_is_released_all_the_same() {
        InboxContainerRebalanceListener listener = around(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                throw new IllegalStateException("boom");
            }
        });

        assertThatThrownBy(() -> listener.onPartitionsRevokedBeforeCommit(null, PARTITIONS))
                .isInstanceOf(IllegalStateException.class);
        assertThat(calls).containsExactly("released orders/2");
    }

    @Test
    void GIVEN_events_read_under_streams_of_their_own_WHEN_the_topic_is_revoked_THEN_those_streams_are_released_too() {
        new InboxContainerRebalanceListener(() -> inboxes,
                topic -> topic.equals("orders") ? Set.of("legacy-orders") : Set.of(), null)
                .onPartitionsRevokedBeforeCommit(null, PARTITIONS);

        assertThat(calls).containsExactly("released orders/2", "released legacy-orders/2");
    }

    /** An application that applies its records on other threads waits for them in its own listener. */
    @Test
    void GIVEN_a_listener_that_waits_for_records_in_progress_WHEN_one_fails_meanwhile_THEN_it_is_released_after() {
        around(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                calls.add("failed orders/2");
            }
        }).onPartitionsRevokedAfterCommit(null, PARTITIONS);

        assertThat(calls).containsExactly("failed orders/2", "released orders/2");
    }

    @Test
    void GIVEN_a_listener_wrapped_by_a_plain_one_WHEN_partitions_move_THEN_the_release_still_happens() {
        ConsumerRebalanceListener wrapped = around(new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                calls.add("revoked");
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                calls.add("assigned");
            }
        });

        wrapped.onPartitionsRevoked(PARTITIONS);
        wrapped.onPartitionsAssigned(PARTITIONS);
        wrapped.onPartitionsLost(PARTITIONS);

        assertThat(calls).containsExactly("revoked", "released orders/2", "assigned", "revoked", "released orders/2");
    }

    @Test
    void GIVEN_inboxes_that_fail_WHEN_partitions_move_THEN_the_rebalance_goes_on() {
        new InboxContainerRebalanceListener(() -> {
            throw new IllegalStateException("closing");
        }, topic -> Set.of(), new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                calls.add("revoked");
            }
        }).onPartitionsRevokedBeforeCommit(null, PARTITIONS);

        assertThat(calls).containsExactly("revoked");
    }

    @Test
    void GIVEN_an_application_without_inboxes_WHEN_partitions_move_THEN_nothing_fails() {
        rebalance(new InboxContainerRebalanceListener(() -> null, topic -> Set.of(), null));

        assertThat(calls).isEmpty();
    }
}
