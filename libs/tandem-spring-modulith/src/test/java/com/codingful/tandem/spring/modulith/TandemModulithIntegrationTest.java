package com.codingful.tandem.spring.modulith;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.PayloadSerializer;
import com.codingful.tandem.spring.producer.TandemProducerAutoConfiguration;
import com.codingful.tandem.spring.relay.TandemKafkaAutoConfiguration;
import com.codingful.tandem.spring.relay.TandemRelayAutoConfiguration;
import com.codingful.tandem.test.TandemTestContainer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.modulith.events.config.EventExternalizationAutoConfiguration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * End to end against a real PostgreSQL and Kafka (HLD-spring-modulith §11): Spring Modulith selects and
 * routes, the recorder writes in the publisher's transaction, and the autoconfigured relay publishes each
 * event to the topic Modulith names, keyed by Modulith's key, beside a row of another tier that names no
 * destination and follows the default rule (HLD-row-destination §9).
 */
@Tag("integration")
class TandemModulithIntegrationTest {

    private static final String TOPIC = "orders";
    /** Where the default rule sends the aggregate type {@code Invoice}. */
    private static final String INVOICE_TOPIC = "invoice-topic";
    private static final String TYPE_HEADER = CloudEventsHeaders.BINARY_PREFIX + "type";
    private static final String ORDER_ID = "order-it-1";
    private static final String ROLLED_BACK_ORDER_ID = "order-it-rolled-back";

    private static TandemTestContainer infrastructure;

    @BeforeAll
    static void startContainer() {
        infrastructure = new TandemTestContainer().start();
    }

    @AfterAll
    static void stopContainer() {
        if (infrastructure != null) {
            infrastructure.close();
        }
    }

    @Test
    void GIVEN_externalized_events_published_in_transactions_WHEN_the_relay_runs_THEN_the_committed_ones_reach_modulith_topic_in_order_per_key() {
        infrastructure.createTopic(TOPIC, 4);
        infrastructure.createTopic(ShipmentScheduled.class.getSimpleName(), 1);
        infrastructure.createTopic(INVOICE_TOPIC, 1);

        new ApplicationContextRunner()
                .withInitializer(context -> AutoConfigurationPackages.register(
                        (BeanDefinitionRegistry) context.getBeanFactory(), getClass().getPackageName()))
                .withConfiguration(AutoConfigurations.of(EventExternalizationAutoConfiguration.class,
                        TandemProducerAutoConfiguration.class, TandemModulithAutoConfiguration.class,
                        TandemKafkaAutoConfiguration.class, TandemRelayAutoConfiguration.class))
                .withBean(DataSource.class, () -> infrastructure.dataSource())
                .withBean(PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(infrastructure.dataSource()))
                .withBean(PayloadSerializer.class, JsonStringPayloadSerializer::new)
                .withPropertyValues(
                        TandemModulithAutoConfiguration.MODE + "=outbox",
                        "tandem.kafka.topic-from-header=true",
                        "tandem.kafka.source=/tandem/modulith-it",
                        "tandem.kafka.producer[bootstrap.servers]=" + infrastructure.bootstrapServers())
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    TransactionTemplate transactions =
                            new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
                    List<Object> committed = List.of(new OrderLineAdded(ORDER_ID, 1), new OrderLineAdded(ORDER_ID, 2),
                            new OrderCompleted(ORDER_ID));
                    transactions.executeWithoutResult(status -> committed.forEach(context::publishEvent));
                    transactions.executeWithoutResult(status -> {
                        context.publishEvent(new OrderCompleted(ROLLED_BACK_ORDER_ID));
                        status.setRollbackOnly();
                    });
                    ShipmentScheduled keyless = new ShipmentScheduled(ORDER_ID);
                    transactions.executeWithoutResult(status -> context.publishEvent(keyless));
                    OutboxMessage unnamed = OutboxMessage.builder().aggregateType("Invoice").aggregateId("invoice-1")
                            .unsequenced().payload(JsonStringPayloadSerializer.bytesOf("invoice")).build();
                    transactions.executeWithoutResult(status -> context.publishEvent(unnamed));

                    try (KafkaConsumer<String, byte[]> orders = infrastructure.newConsumer("modulith-it-orders", TOPIC)) {
                        List<ConsumerRecord<String, byte[]>> delivered = consume(orders, committed.size());
                        assertThat(delivered).extracting(ConsumerRecord::key).containsOnly(ORDER_ID);
                        assertThat(delivered).extracting(ConsumerRecord::value).containsExactlyElementsOf(
                                committed.stream().map(JsonStringPayloadSerializer::bytesOf).toList());
                        assertThat(delivered).extracting(record -> header(record, TYPE_HEADER))
                                .containsExactlyElementsOf(committed.stream().map(event -> event.getClass().getName())
                                        .toList());
                        assertThat(delivered).as("the destination is addressed to the relay").allSatisfy(record ->
                                assertThat(record.headers().lastHeader(TandemHeaders.DESTINATION)).isNull());
                        assertThat(nothingMore(orders)).as("the rolled back event").isEmpty();
                    }
                    try (KafkaConsumer<String, byte[]> shipments = infrastructure.newConsumer("modulith-it-shipments",
                            ShipmentScheduled.class.getSimpleName())) {
                        assertThat(consume(shipments, 1)).singleElement().satisfies(record -> {
                            assertThat(record.key()).isNotEqualTo(keyless.id());
                            assertThat(record.value()).isEqualTo(JsonStringPayloadSerializer.bytesOf(keyless));
                        });
                    }
                    try (KafkaConsumer<String, byte[]> invoices =
                            infrastructure.newConsumer("modulith-it-invoices", INVOICE_TOPIC)) {
                        assertThat(consume(invoices, 1)).singleElement().satisfies(record -> {
                            assertThat(record.key()).isEqualTo(unnamed.aggregateId().value());
                            assertThat(record.value()).isEqualTo(unnamed.payload());
                        });
                    }
                });
    }

    private static List<ConsumerRecord<String, byte[]>> consume(KafkaConsumer<String, byte[]> consumer, int expected) {
        return poll(consumer, expected, Duration.ofSeconds(30));
    }

    /** What else arrives within a few seconds, which the relay's poll interval comfortably exceeds. */
    private static List<ConsumerRecord<String, byte[]>> nothingMore(KafkaConsumer<String, byte[]> consumer) {
        return poll(consumer, Integer.MAX_VALUE, Duration.ofSeconds(3));
    }

    private static List<ConsumerRecord<String, byte[]>> poll(KafkaConsumer<String, byte[]> consumer, int expected,
            Duration timeout) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (records.size() < expected && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(200)).forEach(records::add);
        }
        return records;
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
