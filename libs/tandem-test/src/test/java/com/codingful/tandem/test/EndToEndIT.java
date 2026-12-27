package com.codingful.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import com.codingful.tandem.jdbc.Coordination;
import com.codingful.tandem.jdbc.FailureHandler;
import com.codingful.tandem.jdbc.RelayConfig;
import com.codingful.tandem.jdbc.WorkerPool;
import com.codingful.tandem.kafka.KafkaMessageEncoder;
import com.codingful.tandem.kafka.KafkaRelay;
import com.codingful.tandem.kafka.KafkaRelayConfig;
import com.codingful.tandem.test.encoder.DebeziumStyleEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("integration")
class EndToEndIT {

    private static final String TOPIC = "order-topic";
    private static final int AGGREGATES = 10;
    private static final int PER_AGGREGATE = 20;
    private static final int TOTAL = AGGREGATES * PER_AGGREGATE;
    private static final int BUCKETS = 256;
    /** An aggregate whose events carry no sequence number (HLD-seq §4.1). */
    private static final String UNNUMBERED_AGGREGATE = "order-unsequenced";
    /** The topic the worked example routes {@code Order} to: Debezium's default route. */
    private static final String EXAMPLE_TOPIC = "outbox.event.Order";
    private static final String CORRELATION_ID = "corr-e2e";
    /**
     * Read the fixture payload {@code {"agg":"…","seq":n}}, which the test writes itself; whitespace is
     * allowed because the store may hand the JSON back normalised.
     */
    private static final Pattern PAYLOAD_SEQ = Pattern.compile("\"seq\"\\s*:\\s*(\\d+)");
    private static final Pattern PAYLOAD_AGGREGATE = Pattern.compile("\"agg\"\\s*:\\s*\"([^\"]+)\"");
    /** Reads the unnumbered fixture payload {@code {"event":n}}, n being the event's write position. */
    private static final Pattern PAYLOAD_EVENT = Pattern.compile("\"event\"\\s*:\\s*(\\d+)");

    @Test
    void GIVEN_events_inserted_across_aggregates_WHEN_the_relay_runs_THEN_each_aggregate_lands_on_the_topic_in_order_with_no_loss() {
        try (TandemTestContainer tandem = new TandemTestContainer()) {
            tandem.start();
            // Insert in one transaction (a single batched insert), seq-ascending per aggregate.
            tandem.newRepository(BUCKETS).insertAll(buildMessages());
            tandem.createTopic(TOPIC, 4);   // multiple partitions so aggregate keys distribute

            try (KafkaConsumer<String, byte[]> consumer = tandem.newConsumer("e2e", TOPIC)) {
                consumer.poll(Duration.ofMillis(200));   // join the group before the relay publishes

                WorkerPool relay = tandem.newRelay(
                        RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(4)
                                .pollInterval(Duration.ofMillis(50)).build(),
                        TopicRouter.kebabWithSuffix("-topic"),
                        KafkaRelayConfig.of("/tandem/orders"));
                relay.start();
                try {
                    Map<String, List<Long>> deliveredSeqsByAggregate =
                            ordersByAggregate(pollAll(consumer, TOTAL), EndToEndIT::payloadSeq);

                    // Zero lost events: every (aggregate, seq) arrived exactly once.
                    long delivered = deliveredSeqsByAggregate.values().stream().mapToLong(List::size).sum();
                    assertThat(delivered).isEqualTo(TOTAL);
                    assertThat(deliveredSeqsByAggregate).hasSize(AGGREGATES);

                    // Zero ordering violations: each aggregate's events arrived in 1..N seq order.
                    List<Long> expected = expectedSeqs();
                    deliveredSeqsByAggregate.forEach((aggregate, seqs) ->
                            assertThat(seqs).as("delivery order for %s", aggregate).isEqualTo(expected));
                } finally {
                    relay.stop();
                }
            }
        }
    }

    /** A relay configured for LEASE takes its buckets through the lease table, as an application's would. */
    @Test
    void GIVEN_a_relay_configured_for_lease_coordination_WHEN_it_starts_THEN_it_owns_its_buckets_through_the_lease_table()
            throws Exception {
        String instanceId = "e2e-lease-relay";
        try (TandemTestContainer tandem = new TandemTestContainer()) {
            tandem.start();
            WorkerPool relay = tandem.newRelay(
                    RelayConfig.builder().bucketCount(BUCKETS).coordination(Coordination.LEASE)
                            .instanceId(instanceId).build(),
                    TopicRouter.kebabWithSuffix("-topic"),
                    KafkaRelayConfig.of("/tandem/orders"));
            relay.start();
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                int owned = 0;
                while (owned < BUCKETS && System.nanoTime() < deadline) {
                    owned = bucketsOwnedBy(tandem, instanceId);
                    Thread.sleep(50);
                }
                assertThat(owned).isEqualTo(BUCKETS);
            } finally {
                relay.stop();
            }
        }
    }

    private static int bucketsOwnedBy(TandemTestContainer tandem, String owner) throws Exception {
        try (Connection conn = tandem.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM tandem_bucket_lease WHERE owner = ?")) {
            ps.setString(1, owner);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    @Test
    void GIVEN_an_aggregate_whose_events_carry_no_number_WHEN_they_are_relayed_THEN_they_arrive_in_write_order_with_no_seq_published() {
        try (TandemTestContainer tandem = new TandemTestContainer()) {
            tandem.start();
            tandem.newRepository(BUCKETS).insertAll(buildUnnumberedMessages());
            tandem.createTopic(TOPIC, 4);

            try (KafkaConsumer<String, byte[]> consumer = tandem.newConsumer("e2e-unsequenced", TOPIC)) {
                consumer.poll(Duration.ofMillis(200));

                WorkerPool relay = tandem.newRelay(
                        RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(4)
                                .pollInterval(Duration.ofMillis(50)).build(),
                        TopicRouter.kebabWithSuffix("-topic"),
                        KafkaRelayConfig.of("/tandem/orders"));
                relay.start();
                try {
                    List<ConsumerRecord<String, byte[]>> records = pollAll(consumer, PER_AGGREGATE);
                    Map<String, List<Long>> delivered = ordersByAggregate(records, EndToEndIT::payloadEvent);

                    assertThat(delivered).containsOnlyKeys(UNNUMBERED_AGGREGATE);
                    assertThat(delivered.get(UNNUMBERED_AGGREGATE)).isEqualTo(eventIndexes());
                    assertThat(records).allSatisfy(record ->
                            assertThat(headerText(record, CloudEventsHeaders.CE_SEQ)).isNull());
                } finally {
                    relay.stop();
                }
            }
        }
    }

    @Test
    void GIVEN_an_application_encoder_WHEN_the_relay_publishes_through_it_THEN_each_aggregate_arrives_in_order_with_its_row_headers_and_its_own_id() {
        try (TandemTestContainer tandem = new TandemTestContainer()) {
            tandem.start();
            tandem.newRepository(BUCKETS).insertAll(buildMessages(CORRELATION_ID));
            tandem.createTopic(EXAMPLE_TOPIC, 4);

            try (KafkaConsumer<String, byte[]> consumer = tandem.newConsumer("e2e-custom", EXAMPLE_TOPIC)) {
                consumer.poll(Duration.ofMillis(200));

                WorkerPool relay = tandem.newRelay(
                        RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(4)
                                .pollInterval(Duration.ofMillis(50)).build(),
                        KafkaMessageEncoder.from(new DebeziumStyleEncoder()));
                relay.start();
                try {
                    List<ConsumerRecord<String, byte[]>> records = pollAll(consumer, TOTAL);

                    assertThat(records).hasSize(TOTAL);
                    Map<String, List<Long>> ordersByAggregate = ordersByAggregate(records, EndToEndIT::payloadSeq);
                    assertThat(ordersByAggregate).hasSize(AGGREGATES);
                    List<Long> expected = expectedSeqs();
                    ordersByAggregate.forEach((aggregate, seqs) ->
                            assertThat(seqs).as("delivery order for %s", aggregate).isEqualTo(expected));
                    assertThat(records).allSatisfy(record -> {
                        assertThat(record.key()).isEqualTo(payloadAggregate(record));
                        assertThat(headerText(record, TandemHeaders.CORRELATION_ID)).isEqualTo(CORRELATION_ID);
                    });
                    assertThat(records).extracting(record -> headerText(record, DebeziumStyleEncoder.ID_HEADER))
                            .doesNotContainNull()
                            .doesNotHaveDuplicates();
                } finally {
                    relay.stop();
                }
            }
        }
    }

    @Test
    void GIVEN_an_event_too_large_for_the_topic_WHEN_its_type_may_be_discarded_THEN_the_next_event_of_the_aggregate_is_delivered()
            throws Exception {
        String aggregate = "order-with-a-large-event";
        String tooLarge = "x".repeat(50_000);
        try (TandemTestContainer tandem = new TandemTestContainer()) {
            tandem.start();
            // The broker's own limit, not the producer's: the producer accepts the event and the topic refuses it.
            try (Admin admin = Admin.create(
                    Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, tandem.bootstrapServers()))) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)
                        .configs(Map.of(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "10000")))).all().get();
            }
            tandem.newRepository(BUCKETS).insertAll(List.of(
                    orderEvent(aggregate, 1, "{\"agg\":\"" + aggregate + "\",\"seq\":1,\"note\":\"" + tooLarge + "\"}"),
                    orderEvent(aggregate, 2, "{\"agg\":\"" + aggregate + "\",\"seq\":2}")));

            RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).pollInterval(Duration.ofMillis(50)).build();
            try (KafkaRelay dispatcher = KafkaRelay.builder(tandem.producerConfig(), KafkaMessageEncoder.cloudEvents(
                         TopicRouter.kebabWithSuffix("-topic"), KafkaRelayConfig.of("/tandem/orders"))).build();
                 KafkaConsumer<String, byte[]> consumer = tandem.newConsumer("e2e-discard", TOPIC)) {
                WorkerPool relay = WorkerPool.builder(tandem.newStore(cfg.maxAttempts()), dispatcher, cfg)
                        .failureHandler(FailureHandler.discardMessageFaults(List.of("Order"))).build();
                relay.start();
                try {
                    List<ConsumerRecord<String, byte[]>> records = pollAll(consumer, 1);

                    assertThat(records).extracting(EndToEndIT::payloadSeq).containsExactly(2L);
                    assertThat(discardReasonOf(tandem, aggregate, 1)).startsWith("relay: ")
                            .endsWith(RecordTooLargeException.class.getName());
                } finally {
                    relay.stop();
                }
            }
        }
    }

    private static OutboxMessage orderEvent(String aggregateId, long seq, String payload) {
        return OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").type("com.acme.order.changed")
                .seq(seq).payload(payload.getBytes(StandardCharsets.UTF_8)).contentType("application/json").build();
    }

    private static String discardReasonOf(TandemTestContainer tandem, String aggregateId, long seq) throws Exception {
        try (Connection conn = tandem.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT discard_reason FROM tandem_outbox WHERE aggregate_id = ? AND seq = ? AND status = 4")) {
            ps.setString(1, aggregateId);
            ps.setLong(2, seq);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("The event is discarded").isTrue();
                return rs.getString(1);
            }
        }
    }

    private static List<OutboxMessage> buildUnnumberedMessages() {
        List<OutboxMessage> messages = new ArrayList<>(PER_AGGREGATE);
        for (int event = 0; event < PER_AGGREGATE; event++) {
            messages.add(OutboxMessage.builder()
                    .aggregateId(UNNUMBERED_AGGREGATE).aggregateType("Order").type("com.acme.order.changed")
                    .unsequenced()
                    .payload(("{\"event\":" + event + '}').getBytes(StandardCharsets.UTF_8))
                    .contentType("application/json").build());
        }
        return messages;
    }

    private static List<OutboxMessage> buildMessages() {
        return buildMessages(null);
    }

    /** The numbered fixture, each row carrying {@code correlationId} as a row header when it is not {@code null}. */
    private static List<OutboxMessage> buildMessages(String correlationId) {
        List<OutboxMessage> messages = new ArrayList<>(TOTAL);
        for (int a = 0; a < AGGREGATES; a++) {
            String aggregateId = "order-" + a;
            for (long seq = 1; seq <= PER_AGGREGATE; seq++) {
                OutboxMessage.Builder message = OutboxMessage.builder()
                        .aggregateId(aggregateId).aggregateType("Order").type("com.acme.order.changed").seq(seq)
                        .payload(("{\"agg\":\"" + aggregateId + "\",\"seq\":" + seq + "}").getBytes(StandardCharsets.UTF_8))
                        .contentType("application/json");
                if (correlationId != null) {
                    message.header(TandemHeaders.CORRELATION_ID, correlationId);
                }
                messages.add(message.build());
            }
        }
        return messages;
    }

    private static List<Long> expectedSeqs() {
        List<Long> expected = new ArrayList<>(PER_AGGREGATE);
        for (long seq = 1; seq <= PER_AGGREGATE; seq++) {
            expected.add(seq);
        }
        return expected;
    }

    /** Poll until {@code expected} events arrive (or time out), in arrival order. */
    private static List<ConsumerRecord<String, byte[]>> pollAll(KafkaConsumer<String, byte[]> consumer, int expected) {
        List<ConsumerRecord<String, byte[]>> arrived = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (arrived.size() < expected && System.nanoTime() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
            records.forEach(arrived::add);
        }
        return arrived;
    }

    /** Each aggregate's order numbers in arrival order, the aggregate being the record key. */
    private static Map<String, List<Long>> ordersByAggregate(
            List<ConsumerRecord<String, byte[]>> records, Function<ConsumerRecord<String, byte[]>, Long> order) {
        Map<String, List<Long>> ordersByAggregate = new LinkedHashMap<>();
        for (ConsumerRecord<String, byte[]> record : records) {
            ordersByAggregate.computeIfAbsent(record.key(), k -> new ArrayList<>()).add(order.apply(record));
        }
        return ordersByAggregate;
    }

    /** The write position the test put in an unnumbered event's payload. */
    private static long payloadEvent(ConsumerRecord<String, byte[]> record) {
        return Long.parseLong(payloadField(record, PAYLOAD_EVENT));
    }

    /** The write positions of the unnumbered fixture, in the order it writes them. */
    private static List<Long> eventIndexes() {
        List<Long> indexes = new ArrayList<>(PER_AGGREGATE);
        for (long event = 0; event < PER_AGGREGATE; event++) {
            indexes.add(event);
        }
        return indexes;
    }

    /** The number the test wrote into the payload, readable whatever envelope carried it. */
    private static long payloadSeq(ConsumerRecord<String, byte[]> record) {
        return Long.parseLong(payloadField(record, PAYLOAD_SEQ));
    }

    private static String payloadAggregate(ConsumerRecord<String, byte[]> record) {
        return payloadField(record, PAYLOAD_AGGREGATE);
    }

    private static String payloadField(ConsumerRecord<String, byte[]> record, Pattern field) {
        Matcher matcher = field.matcher(new String(record.value(), StandardCharsets.UTF_8));
        assertThat(matcher.find()).as("payload field %s", field).isTrue();
        return matcher.group(1);
    }

    private static String headerText(ConsumerRecord<String, byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
