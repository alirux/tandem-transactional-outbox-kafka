package com.codingful.tandem.rabbitmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.core.port.TandemSpanRecorder;
import com.codingful.tandem.test.encoder.DebeziumStyleEncoder;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

@Tag("integration")
@SuppressWarnings("resource")   // JUnit @BeforeAll/@AfterAll lifecycle, not try-with-resources
class RabbitRelayIT {

    private static final RabbitMQContainer RABBIT =
            new RabbitMQContainer(DockerImageName.parse("rabbitmq:4.1-alpine"));

    private static final String EXCHANGE = "tandem-events";
    private static final String ORDER_QUEUE = "order-events";
    private static final String ORDER_ROUTING_KEY = "order-topic";
    private static final String SOURCE = "/tandem/orders";
    private static final String PREFIX = CloudEventsHeaders.AMQP_BINARY_PREFIX;
    private static final String EXAMPLE_QUEUE = "outbox-event-order";
    /** Where the worked-example encoder routes {@code Order}: Debezium's default route, here the routing key. */
    private static final String EXAMPLE_ROUTING_KEY = "outbox.event.Order";

    @BeforeAll
    static void startBroker() throws Exception {
        RABBIT.start();
        // Tandem declares no topology (LLD-rabbitmq §1), so the test plays the operator: one topic
        // exchange, and a queue bound to it for each routing key the tests publish to.
        try (Connection connection = connectionFactory().newConnection();
             Channel channel = connection.createChannel()) {
            channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.TOPIC, true);
            channel.queueDeclare(ORDER_QUEUE, true, false, false, null);
            channel.queueBind(ORDER_QUEUE, EXCHANGE, ORDER_ROUTING_KEY);
            channel.queueDeclare(EXAMPLE_QUEUE, true, false, false, null);
            channel.queueBind(EXAMPLE_QUEUE, EXCHANGE, EXAMPLE_ROUTING_KEY);
        }
    }

    @AfterAll
    static void stopBroker() {
        RABBIT.stop();
    }

    private static ConnectionFactory connectionFactory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBIT.getHost());
        factory.setPort(RABBIT.getAmqpPort());
        factory.setUsername(RABBIT.getAdminUsername());
        factory.setPassword(RABBIT.getAdminPassword());
        return factory;
    }

    private static OutboxRecord order(long id, String aggregateId, long seq) {
        return OutboxRecord.builder()
                .id(id)
                .message(OutboxMessage.builder()
                        .aggregateId(aggregateId).aggregateType("Order").type("com.acme.order.placed").seq(seq)
                        .payload(("{\"amount\":" + seq + "}").getBytes(StandardCharsets.UTF_8))
                        .contentType("application/json").header(TandemHeaders.CORRELATION_ID, "corr-1").build())
                .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
                .build();
    }

    /** Polls the order queue until a message shows up or the deadline passes. */
    private static GetResponse consumeOne(Channel channel) throws Exception {
        return consumeOne(channel, ORDER_QUEUE);
    }

    /** Polls {@code queue} until a message shows up or the deadline passes. */
    private static GetResponse consumeOne(Channel channel, String queue) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            GetResponse response = channel.basicGet(queue, true);
            if (response != null) {
                return response;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("No message arrived on " + queue + " within the deadline");
    }

    @Test
    void GIVEN_a_stored_row_WHEN_it_is_published_to_a_real_broker_THEN_the_cloudevent_arrives_in_binary_form()
            throws Exception {
        OutboxRecord record = order(99, "order-7", 3);

        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))) {

            relay.dispatch(record).get(10, TimeUnit.SECONDS);

            GetResponse delivered = consumeOne(consumer);
            assertThat(delivered.getEnvelope().getRoutingKey()).isEqualTo(ORDER_ROUTING_KEY);
            assertThat(delivered.getBody()).isEqualTo(record.payload());
            assertThat(delivered.getProps().getContentType()).isEqualTo(record.contentType());
            assertThat(delivered.getProps().getDeliveryMode()).isEqualTo(2);
            assertThat(headerText(delivered, PREFIX + "id")).isEqualTo(String.valueOf(record.id()));
            assertThat(headerText(delivered, PREFIX + "type")).isEqualTo(record.type());
            assertThat(headerText(delivered, PREFIX + "source")).isEqualTo(SOURCE);
            assertThat(headerText(delivered, PREFIX + "subject")).isEqualTo(record.aggregateId().value());
            assertThat(headerText(delivered, CloudEventsHeaders.AMQP_SEQ)).isEqualTo(String.valueOf(record.seq()));
            assertThat(headerText(delivered, CloudEventsHeaders.AMQP_PARTITION_KEY))
                    .isEqualTo(record.aggregateId().value());
            assertThat(headerText(delivered, TandemHeaders.CORRELATION_ID)).isEqualTo("corr-1");
        }
    }

    @Test
    void GIVEN_an_aggregates_events_WHEN_the_relay_publishes_them_one_after_its_ack_THEN_they_arrive_in_that_order()
            throws Exception {
        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))) {

            // The relay never has two rows of one aggregate in flight: it dispatches the head and waits
            // for its ack before the next (LLD-jdbc §3.3). Published order is what this asserts.
            for (long seq = 1; seq <= 5; seq++) {
                relay.dispatch(order(200 + seq, "order-ordered", seq)).get(10, TimeUnit.SECONDS);
            }

            List<String> arrived = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                arrived.add(headerText(consumeOne(consumer), CloudEventsHeaders.AMQP_SEQ));
            }
            assertThat(arrived).containsExactly("1", "2", "3", "4", "5");
        }
    }

    @Test
    void GIVEN_an_application_encoder_WHEN_the_relay_publishes_through_it_THEN_the_message_arrives_on_its_routing_key_with_its_headers_as_text()
            throws Exception {
        List<OutboxRecord> rows = List.of(order(301, "order-custom", 1), order(302, "order-custom", 2));
        RabbitRelayConfig cfg = RabbitRelayConfig.of(SOURCE, EXCHANGE);

        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = RabbitRelay.builder(connectionFactory(), cfg)
                     .encoder(RabbitMessageEncoder.from(new DebeziumStyleEncoder(), EXCHANGE))
                     .build()) {

            for (OutboxRecord row : rows) {
                relay.dispatch(row).get(10, TimeUnit.SECONDS);
            }

            for (OutboxRecord row : rows) {
                GetResponse delivered = consumeOne(consumer, EXAMPLE_QUEUE);
                assertThat(delivered.getEnvelope().getRoutingKey()).isEqualTo(EXAMPLE_ROUTING_KEY);
                assertThat(delivered.getBody()).isEqualTo(row.payload());
                // The AMQP client hands header values back as LongString: the lift narrowed them to
                // UTF-8 text, which is what this compares.
                assertThat(headerText(delivered, DebeziumStyleEncoder.ID_HEADER)).isEqualTo(String.valueOf(row.id()));
                assertThat(headerText(delivered, TandemHeaders.CORRELATION_ID))
                        .isEqualTo(row.headers().get(TandemHeaders.CORRELATION_ID));
            }
        }
    }

    @Test
    void GIVEN_a_row_whose_events_nobody_subscribed_to_WHEN_it_is_published_THEN_it_fails_permanently_instead_of_vanishing()
            throws Exception {
        // The exchange exists, but no binding matches this aggregate type: without `mandatory` the
        // broker would drop the message and confirm it anyway (LLD-rabbitmq §1).
        OutboxRecord unbound = OutboxRecord.builder()
                .id(500)
                .message(OutboxMessage.builder()
                        .aggregateId("ghost-1").aggregateType("Ghost").seq(1).payload("{}".getBytes()).build())
                .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
                .build();

        try (RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))) {
            assertThatThrownBy(() -> relay.dispatch(unbound).get(10, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOf(OutboxDispatchException.class)
                    .satisfies(failure -> assertThat(((OutboxDispatchException) failure).isRetriable()).isFalse());
        }
    }

    @Test
    void GIVEN_a_row_whose_routing_key_is_longer_than_AMQP_allows_WHEN_it_is_published_THEN_it_fails_permanently()
            throws Exception {
        // AMQP carries a routing key as a short string, at most 255 bytes: a long aggregate type turns
        // into a longer key, which no retry can ever publish.
        OutboxRecord tooLong = OutboxRecord.builder()
                .id(501)
                .message(OutboxMessage.builder()
                        .aggregateId("order-1").aggregateType("Order".repeat(50)).seq(1).payload("{}".getBytes()).build())
                .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
                .build();

        try (RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))) {
            assertThatThrownBy(() -> relay.dispatch(tooLong).get(10, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOf(OutboxDispatchException.class)
                    .satisfies(failure -> assertThat(((OutboxDispatchException) failure).isRetriable()).isFalse());
        }
    }

    @Test
    void GIVEN_a_row_whose_header_name_is_longer_than_AMQP_allows_WHEN_it_is_published_THEN_it_fails_permanently_and_the_next_row_arrives()
            throws Exception {
        OutboxRecord badHeader = OutboxRecord.builder()
                .id(502)
                .message(OutboxMessage.builder()
                        .aggregateId("order-bad-header").aggregateType("Order").seq(1).payload("{}".getBytes())
                        .header("h".repeat(256), "value").build())
                .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
                .build();

        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))) {
            assertThatThrownBy(() -> relay.dispatch(badHeader).get(10, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOf(OutboxDispatchException.class)
                    .satisfies(failure -> assertThat(((OutboxDispatchException) failure).isRetriable()).isFalse());

            relay.dispatch(order(503, "order-after-bad-header", 1)).get(10, TimeUnit.SECONDS);
            assertThat(headerText(consumeOne(consumer), PREFIX + "id")).isEqualTo("503");
            assertThat(relay.inFlightConfirms()).isZero();
        }
    }

    @Test
    void GIVEN_a_row_whose_headers_exceed_the_brokers_frame_limit_WHEN_a_valid_row_follows_it_THEN_the_first_fails_permanently_and_the_valid_row_arrives()
            throws Exception {
        // amqp-client increments nextPublishSeqNo before checking frameMax (128 KiB by default), so
        // without resetting the channel every later publish on it would wait for the wrong delivery tag
        // until confirm timeout.
        RabbitRelayConfig cfg = new RabbitRelayConfig(URI.create(SOURCE), "application/json", null, EXCHANGE,
                "-topic", Duration.ofSeconds(5));
        OutboxRecord oversizedHeaders = OutboxRecord.builder()
                .id(504)
                .message(OutboxMessage.builder()
                        .aggregateId("order-oversized").aggregateType("Order").seq(1).payload("{}".getBytes())
                        .header("x-big", "a".repeat(140_000)).build())
                .createdAt(Instant.parse("2024-01-01T00:00:00Z"))
                .build();

        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = new RabbitRelay(connectionFactory(), cfg)) {
            assertThatThrownBy(() -> relay.dispatch(oversizedHeaders).get(5, TimeUnit.SECONDS))
                    .cause()
                    .isInstanceOf(OutboxDispatchException.class)
                    .satisfies(failure -> assertThat(((OutboxDispatchException) failure).isRetriable()).isFalse());

            relay.dispatch(order(505, "order-after-frame-overflow", 1)).get(5, TimeUnit.SECONDS);
            assertThat(headerText(consumeOne(consumer), PREFIX + "id")).isEqualTo("505");
            assertThat(relay.inFlightConfirms()).isZero();
        }
    }

    @Test
    void GIVEN_an_exchange_recreated_while_the_relay_runs_WHEN_the_next_row_is_published_THEN_it_arrives()
            throws Exception {
        String exchange = "tandem-recreated";
        String queue = "recreated-orders";
        try (Connection connection = connectionFactory().newConnection();
             Channel operator = connection.createChannel()) {
            declareBound(operator, exchange, queue);

            try (RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, exchange))) {
                relay.dispatch(order(601, "order-recreated", 1)).get(10, TimeUnit.SECONDS);

                // The operator redeploys the topology: one publish lands in the gap and the broker
                // closes the publishing channel over it.
                operator.exchangeDelete(exchange);
                assertThatThrownBy(() -> relay.dispatch(order(602, "order-recreated", 2)).get(10, TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOf(OutboxDispatchException.class);
                declareBound(operator, exchange, queue);

                relay.dispatch(order(603, "order-recreated", 3)).get(10, TimeUnit.SECONDS);
                assertThat(headerText(consumeOne(operator, queue), PREFIX + "id")).isEqualTo("601");
                assertThat(headerText(consumeOne(operator, queue), PREFIX + "id")).isEqualTo("603");
            }
        }
    }

    @Test
    void GIVEN_a_channel_recovery_has_not_yet_put_back_in_confirm_mode_WHEN_a_row_is_dispatched_THEN_it_is_retried_without_reaching_the_queue_and_the_next_row_arrives()
            throws Exception {
        String exchange = "tandem-recovering";
        String queue = "recovering-orders";
        try (Connection connection = connectionFactory().newConnection();
             Channel operator = connection.createChannel()) {
            declareBound(operator, exchange, queue);
            // What automatic recovery leaves behind before re-sending confirm.select: an open channel that
            // publishes without counting. Closing the relay closes its connection.
            Connection publishing = connectionFactory().newConnection();
            Channel recovering = publishing.createChannel();
            RabbitRelayConfig cfg = RabbitRelayConfig.of(SOURCE, exchange);
            try (RabbitRelay relay = new RabbitRelay(new AmqpPublishChannel(publishing, recovering),
                    new CloudEventAmqpEncoder(RabbitRouter.kebabWithSuffix(exchange, "-topic"), cfg),
                    new DefaultRabbitErrorClassifier(), 10_000, TandemSpanRecorder.NOOP,
                    Executors.newSingleThreadScheduledExecutor())) {

                assertThatThrownBy(() -> relay.dispatch(order(701, "order-recovering", 1)).get(10, TimeUnit.SECONDS))
                        .cause()
                        .isInstanceOf(OutboxDispatchException.class)
                        .satisfies(failure -> assertThat(((OutboxDispatchException) failure).isRetriable()).isTrue());
                recovering.confirmSelect();

                relay.dispatch(order(702, "order-recovering", 1)).get(10, TimeUnit.SECONDS);
                assertThat(headerText(consumeOne(operator, queue), PREFIX + "id")).isEqualTo("702");
                assertThat(operator.messageCount(queue)).isZero();
                assertThat(relay.inFlightConfirms()).isZero();
            }
        }
    }

    @Test
    void GIVEN_recovery_completing_between_a_tag_being_issued_and_its_publish_WHEN_the_row_is_published_THEN_it_is_refused_rather_than_tracked_under_the_wrong_tag()
            throws Exception {
        String exchange = "tandem-recovered-midway";
        String queue = "recovered-midway-orders";
        try (Connection connection = connectionFactory().newConnection();
             Channel operator = connection.createChannel()) {
            declareBound(operator, exchange, queue);
            Connection publishing = connectionFactory().newConnection();
            Channel recovering = publishing.createChannel();
            AmqpPublishChannel publishChannel = new AmqpPublishChannel(publishing, recovering);
            AmqpRoute route = new AmqpRoute(exchange, ORDER_ROUTING_KEY);
            AMQP.BasicProperties properties = new AMQP.BasicProperties.Builder().messageId("801").build();

            publishChannel.nextPublishSeqNo();
            recovering.confirmSelect();

            assertThatThrownBy(() -> publishChannel.publish(route, properties, new byte[0]))
                    .isInstanceOf(PublishChannel.RecoveringException.class);
            publishChannel.close();
            assertThat(operator.messageCount(queue)).isZero();
        }
    }

    @Test
    void GIVEN_a_channel_that_closed_before_recovery_put_it_back_in_confirm_mode_WHEN_a_new_one_replaces_it_THEN_its_tags_keep_counting_forward()
            throws Exception {
        // A channel closed at sequence number 0 issued no tag: its replacement starts after the last one
        // issued, never on it.
        Connection publishing = connectionFactory().newConnection();
        Channel neverConfirming = publishing.createChannel();
        try (AmqpPublishChannel publishChannel = new AmqpPublishChannel(publishing, neverConfirming)) {
            neverConfirming.close();

            assertThat(publishChannel.nextPublishSeqNo()).isEqualTo(1);
        }
    }

    @Test
    void GIVEN_a_channel_recovery_that_has_not_finished_WHEN_a_row_is_published_THEN_it_is_refused_until_the_recovery_ends()
            throws Exception {
        // The client puts the recovered channel back in confirm mode before telling anyone the recovery ended,
        // and until it ends a publish may cross the confirm.select on the wire, outside confirm mode, which
        // would leave every later delivery tag one off the broker's.
        String exchange = "tandem-recovery-window";
        String queue = "recovery-window-orders";
        try (Connection setup = connectionFactory().newConnection(); Channel operator = setup.createChannel()) {
            declareBound(operator, exchange, queue);
        }
        ConnectionFactory recovering = connectionFactory();
        recovering.setAutomaticRecoveryEnabled(true);
        recovering.setNetworkRecoveryInterval(200);
        Connection publishing = recovering.newConnection("tandem-recovery-window");
        Channel channel = publishing.createChannel();
        channel.confirmSelect();
        // Registered before the relay's own listener, so the relay hears that the recovery ended only once this
        // one lets it go: until then the channel is back in confirm mode and the recovery is not over.
        CountDownLatch confirmModeRestored = new CountDownLatch(1);
        CountDownLatch finishRecovery = new CountDownLatch(1);
        ((Recoverable) channel).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                confirmModeRestored.countDown();
                try {
                    finishRecovery.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });
        AmqpPublishChannel publishChannel = new AmqpPublishChannel(publishing, channel);
        AmqpRoute route = new AmqpRoute(exchange, ORDER_ROUTING_KEY);
        try {
            RABBIT.execInContainer("rabbitmqctl", "close_all_connections", "forced by the test");
            assertThat(confirmModeRestored.await(20, TimeUnit.SECONDS)).isTrue();

            publishChannel.nextPublishSeqNo();
            assertThatThrownBy(() -> publishChannel.publish(route,
                    new AMQP.BasicProperties.Builder().messageId("901").build(), new byte[0]))
                    .isInstanceOf(PublishChannel.RecoveringException.class);

            finishRecovery.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            boolean published = false;
            while (!published && System.nanoTime() < deadline) {
                publishChannel.nextPublishSeqNo();
                try {
                    publishChannel.publish(route, new AMQP.BasicProperties.Builder().messageId("902").build(),
                            new byte[0]);
                    published = true;
                } catch (PublishChannel.RecoveringException stillRecovering) {
                    Thread.sleep(50);
                }
            }
            assertThat(published).isTrue();
        } finally {
            finishRecovery.countDown();
            publishChannel.close();
        }
        try (Connection check = connectionFactory().newConnection(); Channel operator = check.createChannel()) {
            // Only the publish made after the recovery ended reached the queue.
            assertThat(consumeOne(operator, queue).getProps().getMessageId()).isEqualTo("902");
            assertThat(operator.messageCount(queue)).isZero();
        }
    }

    @Test
    void GIVEN_a_tag_issued_before_a_channel_recovery_WHEN_the_row_is_published_after_it_THEN_it_is_refused()
            throws Exception {
        // The recovered channel counts from 1 again, so a tag issued before the recovery can match its sequence
        // number by coincidence: only the recovery itself tells that the tag belongs to the channel it replaced.
        String exchange = "tandem-recovered-before-publish";
        String queue = "recovered-before-publish-orders";
        try (Connection setup = connectionFactory().newConnection(); Channel operator = setup.createChannel()) {
            declareBound(operator, exchange, queue);
        }
        ConnectionFactory recovering = connectionFactory();
        recovering.setAutomaticRecoveryEnabled(true);
        recovering.setNetworkRecoveryInterval(200);
        Connection publishing = recovering.newConnection("tandem-recovered-before-publish");
        Channel channel = publishing.createChannel();
        channel.confirmSelect();
        AmqpPublishChannel publishChannel = new AmqpPublishChannel(publishing, channel);
        // Registered after the relay's own listener, so it hears that the recovery ended after the relay did.
        CountDownLatch recovered = new CountDownLatch(1);
        ((Recoverable) channel).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                recovered.countDown();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });
        try {
            publishChannel.nextPublishSeqNo();
            RABBIT.execInContainer("rabbitmqctl", "close_all_connections", "forced by the test");
            assertThat(recovered.await(20, TimeUnit.SECONDS)).isTrue();

            assertThatThrownBy(() -> publishChannel.publish(new AmqpRoute(exchange, ORDER_ROUTING_KEY),
                    new AMQP.BasicProperties.Builder().messageId("911").build(), new byte[0]))
                    .isInstanceOf(PublishChannel.RecoveringException.class);
        } finally {
            publishChannel.close();
        }
        try (Connection check = connectionFactory().newConnection(); Channel operator = check.createChannel()) {
            assertThat(operator.messageCount(queue)).isZero();
        }
    }

    private static void declareBound(Channel channel, String exchange, String queue) throws Exception {
        channel.exchangeDeclare(exchange, BuiltinExchangeType.TOPIC, true);
        channel.queueDeclare(queue, true, false, false, null);
        channel.queueBind(queue, exchange, ORDER_ROUTING_KEY);
    }

    @Test
    void GIVEN_tracing_enabled_and_no_format_chosen_WHEN_a_row_is_published_THEN_the_default_envelope_gets_a_publish_span()
            throws Exception {
        OutboxRecord record = order(98, "order-8", 1);
        RabbitRelayTest.RecordingSpanRecorder spans = new RabbitRelayTest.RecordingSpanRecorder();

        try (Connection connection = connectionFactory().newConnection();
             Channel consumer = connection.createChannel();
             RabbitRelay relay = RabbitRelay.builder(connectionFactory(), RabbitRelayConfig.of(SOURCE, EXCHANGE))
                     .spanRecorder(spans)
                     .build()) {
            relay.dispatch(record).get(10, TimeUnit.SECONDS);

            assertThat(headerText(consumeOne(consumer), PREFIX + "id")).isEqualTo(String.valueOf(record.id()));
        }
        assertThat(spans.started).singleElement().satisfies(span -> assertThat(span.rowId()).isEqualTo(record.id()));
    }

    @Test
    void GIVEN_an_exchange_nobody_created_WHEN_the_relay_starts_THEN_it_refuses_to_start_instead_of_failing_row_by_row() {
        assertThatThrownBy(() -> new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, "no-such-exchange")))
                .isInstanceOf(TandemConfigurationException.class)
                .hasMessageContaining("no-such-exchange");
    }

    @Test
    void GIVEN_a_missing_encoder_or_span_recorder_WHEN_the_relay_is_built_THEN_it_refuses_without_leaving_a_connection_open() {
        RecordingConnectionFactory broker = new RecordingConnectionFactory();
        RabbitRelayConfig cfg = RabbitRelayConfig.of(SOURCE, EXCHANGE);
        assertThatThrownBy(() -> RabbitRelay.builder(broker, cfg).encoder(null).build())
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> RabbitRelay.builder(broker, cfg).spanRecorder(null).build())
                .isInstanceOf(NullPointerException.class);

        assertThat(broker.opened).noneMatch(Connection::isOpen);
    }

    /** The broker's connection settings, keeping every connection it opened for the test to inspect. */
    private static final class RecordingConnectionFactory extends ConnectionFactory {
        private final List<Connection> opened = new CopyOnWriteArrayList<>();

        RecordingConnectionFactory() {
            setHost(RABBIT.getHost());
            setPort(RABBIT.getAmqpPort());
            setUsername(RABBIT.getAdminUsername());
            setPassword(RABBIT.getAdminPassword());
        }

        @Override
        public Connection newConnection() throws IOException, TimeoutException {
            Connection connection = super.newConnection();
            opened.add(connection);
            return connection;
        }
    }

    @Test
    void GIVEN_the_brokers_default_exchange_WHEN_the_relay_starts_THEN_it_does_not_try_to_verify_what_cannot_be_declared() {
        // AMQP's default exchange always exists and cannot be declared, passively or otherwise, so the
        // startup check must skip it rather than fail every relay configured that way (LLD-rabbitmq §1).
        try (RabbitRelay relay = new RabbitRelay(connectionFactory(), RabbitRelayConfig.of(SOURCE, ""))) {
            assertThat(relay.deliveryTimeoutMillis()).isPresent();
        }
    }

    private static String headerText(GetResponse delivered, String name) {
        Object value = delivered.getProps().getHeaders().get(name);
        return value == null ? null : value.toString();
    }
}
