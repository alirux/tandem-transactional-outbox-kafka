package com.codingful.tandem.sample.modulith;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.sample.modulith.order.OrderCompleted;
import com.codingful.tandem.sample.modulith.order.OrderLineAdded;
import com.codingful.tandem.sample.modulith.order.OrderManagement;
import com.codingful.tandem.sample.modulith.order.OrderPlaced;
import com.codingful.tandem.sample.modulith.shipping.ShipmentScheduled;
import com.codingful.tandem.test.TandemTestContainer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

/**
 * The end-to-end smoke test of the Spring Modulith integration: it boots the <b>real sample application</b>,
 * so Spring Modulith, Tandem's recorder and the autoconfigured relay run together as a reader runs them, and
 * asserts that what the order and shipping modules publish reaches the topics Spring Modulith names. Living
 * here, it also keeps the published sample from rotting unnoticed.
 *
 * <p>The {@code test} profile keeps the demo runner out of the context, so this test drives the order module
 * itself, with order ids of its own.
 */
@Tag("integration")
@SpringBootTest
@ActiveProfiles("test")
class SampleModulithSmokeIT {

    private static final String TYPE_HEADER = CloudEventsHeaders.BINARY_PREFIX + "type";
    private static final String ORDER = "smoke-order";
    private static final String EMPTY_ORDER = "smoke-empty";

    @Autowired
    private OrderManagement orders;

    @Autowired
    private TandemTestContainer infrastructure;

    @Test
    void GIVEN_the_modulith_application_WHEN_orders_are_placed_and_completed_THEN_their_events_reach_modulith_topics_in_commit_order() {
        orders.place(ORDER, "smoke");
        orders.addLine(ORDER, "book", 1);
        orders.complete(ORDER);
        orders.place(EMPTY_ORDER, "smoke");
        assertThatThrownBy(() -> orders.complete(EMPTY_ORDER)).isInstanceOf(IllegalStateException.class);

        List<ConsumerRecord<String, byte[]>> orderEvents = consume(DemoContainerInitializer.ORDERS_TOPIC,
                record -> record.key().startsWith("smoke-"), 4);
        assertThat(orderEvents).filteredOn(record -> record.key().equals(ORDER))
                .extracting(record -> header(record, TYPE_HEADER))
                .containsExactly(OrderPlaced.class.getName(), OrderLineAdded.class.getName(),
                        OrderCompleted.class.getName());
        assertThat(orderEvents).filteredOn(record -> record.key().equals(EMPTY_ORDER))
                .extracting(record -> header(record, TYPE_HEADER))
                .as("the completion that rolled back is never published")
                .containsExactly(OrderPlaced.class.getName());

        List<ConsumerRecord<String, byte[]>> shipments = consume(DemoContainerInitializer.SHIPMENTS_TOPIC,
                record -> new String(record.value(), StandardCharsets.UTF_8).contains(ORDER), 1);
        assertThat(shipments).singleElement().satisfies(record -> {
            assertThat(header(record, TYPE_HEADER)).isEqualTo(ShipmentScheduled.class.getName());
            assertThat(record.key()).as("a keyless event gets a key of its own").isNotEqualTo(ORDER);
        });
    }

    /**
     * Polls a topic until {@code expected} records this test wrote have arrived, ignoring others. A unique
     * consumer group reads from the beginning, so records published before the first poll are still seen.
     */
    private List<ConsumerRecord<String, byte[]>> consume(String topic, Predicate<ConsumerRecord<String, byte[]>> mine,
            int expected) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = infrastructure.newConsumer("smoke-it-" + System.nanoTime(), topic)) {
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(record -> {
                    if (mine.test(record)) {
                        records.add(record);
                    }
                });
            }
        }
        return records;
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
