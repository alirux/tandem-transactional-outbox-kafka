package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkAdmin;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.OrderViolationException;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.transaction.support.TransactionOperations;

/** Each step of LLD-spring §8.2, on the in memory store. */
class InboxSkipRecovererTest {

    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final InMemoryMarkStore store = new InMemoryMarkStore(transactions);
    private final MarkAdmin admin = MarkAdmin.builder(store, transactions).build();
    private final TransactionOperations newTransaction = new TransactionOperations() {
        @Override
        public <T> T execute(org.springframework.transaction.support.TransactionCallback<T> action) {
            return transactions.call(() -> action.doInTransaction(null));
        }
    };

    @AfterEach
    void clearTheGroup() {
        KafkaUtils.clearConsumerGroupId();
    }

    private static ConsumerRecord<String, byte[]> record(String topic, String originTopic, String id) {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(topic, 2, 15L, "order-1", new byte[0]);
        if (id != null) {
            record.headers().add("ce_id", id.getBytes(StandardCharsets.UTF_8));
        }
        record.headers().add("ce_source", "orders-service".getBytes(StandardCharsets.UTF_8));
        record.headers().add("ce_subject", "order-1".getBytes(StandardCharsets.UTF_8));
        if (originTopic != null) {
            record.headers().add("kafka_dlt-original-topic", originTopic.getBytes(StandardCharsets.UTF_8));
        }
        return record;
    }

    private static Exception failure() {
        return new ListenerExecutionFailedException("listener failed", new IllegalArgumentException("poison"));
    }

    @Test
    void skipsUnderTheGroupOfTheListenerThreadAndRecordsTheCauseClass() {
        KafkaUtils.setConsumerGroupId("billing");
        InboxSkipRecoverer.builder(admin, newTransaction).build().accept(record("orders", null, "7"), failure());

        MarkKey key = new MarkKey("orders-service", "orders", "order-1");
        assertThat(store.marks()).containsKey(new InMemoryMarkStore.Key("billing", key));
        assertThat(store.marks().get(new InMemoryMarkStore.Key("billing", key)).skippedIds()).containsExactly(7L);
        assertThat(store.operations()).singleElement().satisfies(op -> {
            assertThat(op.kind()).isEqualTo("SKIP");
            assertThat(op.audit().operator()).isEqualTo(InboxSkipRecoverer.DEFAULT_OPERATOR);
            assertThat(op.audit().reason())
                    .isEqualTo("skipped after failed attempts: java.lang.IllegalArgumentException");
        });
    }

    @Test
    void theConfiguredConsumerStreamAndOperatorWin() {
        KafkaUtils.setConsumerGroupId("ignored");
        InboxSkipRecoverer.builder(admin, newTransaction).consumer("billing").stream("logical").operator("ops")
                .build().accept(record("orders", null, "7"), failure());

        assertThat(store.marks()).containsOnlyKeys(
                new InMemoryMarkStore.Key("billing", new MarkKey("orders-service", "logical", "order-1")));
        assertThat(store.operations().get(0).audit().operator()).isEqualTo("ops");
    }

    @Test
    void aDeadLetterRecordIsSkippedOnTheStreamOfItsOriginTopic() {
        InboxSkipRecoverer.builder(admin, newTransaction).consumer("billing").build()
                .accept(record("orders-dlt", "orders", "7"), failure());

        assertThat(store.marks()).containsOnlyKeys(
                new InMemoryMarkStore.Key("billing", new MarkKey("orders-service", "orders", "order-1")));
    }

    @Test
    void GIVEN_a_poison_event_WHEN_skipped_THEN_it_is_skipped_under_the_consumer_and_the_stream_its_inbox_used() {
        KafkaUtils.setConsumerGroupId("the-group");
        ConsumerRecord<String, byte[]> poison = record("orders", null, "7");
        failedAttempt("billing", "logical", poison);

        InboxSkipRecoverer.builder(admin, newTransaction).build().accept(poison, failure());

        assertThat(store.marks()).containsOnlyKeys(
                new InMemoryMarkStore.Key("billing", new MarkKey("orders-service", "logical", "order-1")));
    }

    @Test
    void GIVEN_a_configured_consumer_and_stream_WHEN_the_inbox_used_others_THEN_the_configured_ones_win() {
        ConsumerRecord<String, byte[]> poison = record("orders", null, "7");
        failedAttempt("billing", "logical", poison);

        InboxSkipRecoverer.builder(admin, newTransaction).consumer("chosen").stream("chosen-stream").build()
                .accept(poison, failure());

        assertThat(store.marks()).containsOnlyKeys(
                new InMemoryMarkStore.Key("chosen", new MarkKey("orders-service", "chosen-stream", "order-1")));
    }

    @Test
    void GIVEN_another_event_seen_last_by_the_inbox_WHEN_an_event_is_skipped_THEN_the_defaults_are_used() {
        KafkaUtils.setConsumerGroupId("the-group");
        failedAttempt("billing", "logical", record("orders", null, "6"));

        InboxSkipRecoverer.builder(admin, newTransaction).build().accept(record("orders", null, "7"), failure());

        assertThat(store.marks()).containsOnlyKeys(
                new InMemoryMarkStore.Key("the-group", new MarkKey("orders-service", "orders", "order-1")));
    }

    @Test
    void GIVEN_an_event_held_for_an_ordering_violation_WHEN_the_attempts_are_over_THEN_it_is_neither_published_nor_skipped() {
        InboxEvent held = new CloudEventsReader().read(SpringKafkaDelivery.of(record("orders", null, "7")));
        OrderViolationException violation = new OrderViolationException(held,
                new Mark(9, List.of(9L), List.of(), null, Instant.EPOCH));
        List<String> published = new ArrayList<>();
        InboxSkipRecoverer recoverer = InboxSkipRecoverer.builder(admin, newTransaction).consumer("billing")
                .delegate((record, exception) -> published.add("published")).build();

        assertThatThrownBy(() -> recoverer.accept(record("orders", null, "7"),
                new ListenerExecutionFailedException("listener failed", violation)))
                .isInstanceOf(IllegalStateException.class).hasCause(violation);

        assertThat(published).isEmpty();
        assertThat(store.marks()).isEmpty();
        assertThat(store.operations()).isEmpty();
    }

    /** An attempt of the record through an inbox of that name and stream, with the recorder of the autoconfiguration. */
    private void failedAttempt(String consumer, String stream, ConsumerRecord<String, byte[]> record) {
        Inbox inbox = MarkInbox.builder(consumer, store, transactions).spans(new LastAttempt()).build();
        InboxEvent event = new CloudEventsReader().read(SpringKafkaDelivery.of(record, stream));
        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event, () -> {
            throw new IllegalArgumentException("poison");
        }))).hasMessage("poison");
    }

    @Test
    void theDelegateRunsFirstAndAFailingDelegateLeavesNoSkip() {
        List<String> calls = new ArrayList<>();
        ConsumerRecordRecoverer publishing = (record, exception) -> calls.add("published at marks=" + store.marks().size());
        InboxSkipRecoverer.builder(admin, newTransaction).consumer("billing").delegate(publishing).build()
                .accept(record("orders", null, "7"), failure());
        assertThat(calls).containsExactly("published at marks=0");
        assertThat(store.marks()).hasSize(1);

        ConsumerRecordRecoverer failing = (record, exception) -> {
            throw new IllegalStateException("broker down");
        };
        InboxSkipRecoverer recoverer = InboxSkipRecoverer.builder(admin, newTransaction).consumer("other")
                .delegate(failing).build();
        assertThatThrownBy(() -> recoverer.accept(record("orders", null, "8"), failure()))
                .hasMessage("broker down");
        assertThat(store.marks()).hasSize(1);
    }

    @Test
    void anUnreadableRecordIsPassedOverWithoutAMark() {
        InboxSkipRecoverer.builder(admin, newTransaction).consumer("billing").build()
                .accept(record("orders", null, null), failure());

        assertThat(store.marks()).isEmpty();
        assertThat(store.operations()).isEmpty();
    }

    @Test
    void noConsumerNameIsRefused() {
        assertThatThrownBy(() -> InboxSkipRecoverer.builder(admin, newTransaction).build()
                .accept(record("orders", null, "7"), failure()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no consumer name");
        assertThat(store.marks()).isEmpty();
    }
}
