package com.codingful.tandem.inbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import java.util.List;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** The listener of LLD-observability §7.1, on an inbox with the in memory store. */
class InboxRebalanceListenerTest {

    private static final String TOPIC = "invoices";

    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final RecordingMetrics metrics = new RecordingMetrics();
    private final MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
            .metrics(metrics)
            .build();

    private void stick(String stream, int partition) {
        InboxEvent event = InboxEvent.of("orders", 5, "order-" + partition, stream, new Position(partition, 10));
        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event, () -> {
            throw new IllegalStateException("boom");
        }))).isInstanceOf(IllegalStateException.class);
    }

    private static String stuck(String stream, int partition) {
        return "billing/" + stream + "/" + partition;
    }

    @Test
    void GIVEN_stuck_partitions_WHEN_the_consumer_gives_some_back_THEN_only_those_are_no_longer_stuck() {
        stick(TOPIC, 0);
        stick(TOPIC, 1);
        stick(TOPIC, 2);

        new InboxRebalanceListener(inbox).onPartitionsRevoked(
                List.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 2)));

        assertThat(metrics.stuck()).containsOnlyKeys(stuck(TOPIC, 1));
    }

    @Test
    void GIVEN_a_stuck_partition_WHEN_the_consumer_is_thrown_out_of_its_group_THEN_it_is_no_longer_stuck() {
        stick(TOPIC, 0);

        new InboxRebalanceListener(inbox).onPartitionsLost(List.of(new TopicPartition(TOPIC, 0)));

        assertThat(metrics.stuck()).isEmpty();
    }

    @Test
    void GIVEN_a_stuck_partition_WHEN_partitions_are_assigned_THEN_it_stays_stuck() {
        stick(TOPIC, 0);

        new InboxRebalanceListener(inbox).onPartitionsAssigned(List.of(new TopicPartition(TOPIC, 0)));

        assertThat(metrics.stuck()).containsOnlyKeys(stuck(TOPIC, 0));
    }

    @Test
    void GIVEN_events_under_a_stream_of_their_own_WHEN_the_partition_is_given_back_THEN_it_is_no_longer_stuck() {
        stick("billing-invoices", 0);
        TopicPartition partition = new TopicPartition(TOPIC, 0);

        new InboxRebalanceListener(inbox).onPartitionsRevoked(List.of(partition));
        assertThat(metrics.stuck()).as("by topic").isNotEmpty();
        new InboxRebalanceListener(inbox, "billing-invoices").onPartitionsRevoked(List.of(partition));
        assertThat(metrics.stuck()).as("by stream").isEmpty();

        stick("billing-invoices", 0);
        new InboxRebalanceListener(inbox, "billing-invoices").onPartitionsLost(List.of(partition));
        assertThat(metrics.stuck()).as("lost, by stream").isEmpty();
    }
}
