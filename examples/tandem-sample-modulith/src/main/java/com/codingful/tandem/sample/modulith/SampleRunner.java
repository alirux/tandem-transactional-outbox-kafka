package com.codingful.tandem.sample.modulith;

import com.codingful.tandem.core.CloudEventsHeaders;
import com.codingful.tandem.sample.modulith.order.OrderManagement;
import com.codingful.tandem.test.TandemTestContainer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * [DEMO-ONLY] Drives the sample once the context is up, and narrates it on the console: it uses the order
 * module as an application would, shows the rows Tandem wrote and the deliveries Spring Modulith tracked, then
 * reads back from Kafka what the autoconfigured relay published. A real application has no such runner: its
 * code is the {@code order} and {@code shipping} modules, and the relay runs itself.
 */
@Component
@Profile("!test")   // the smoke test drives the order module itself
class SampleRunner implements CommandLineRunner {

    private static final String TYPE_HEADER = CloudEventsHeaders.BINARY_PREFIX + "type";
    private static final int ORDER_EVENTS = 8;
    private static final int SHIPMENTS = 2;
    private static final String ORDER_A = "order-A";
    private static final String ORDER_B = "order-B";
    private static final String ORDER_EMPTY = "order-empty";

    private final OrderManagement orders;
    private final TandemTestContainer infrastructure;

    SampleRunner(OrderManagement orders, TandemTestContainer infrastructure) {
        this.orders = orders;
        this.infrastructure = infrastructure;
    }

    @Override
    public void run(String... args) throws Exception {
        banner();                          // [DEMO-ONLY] console narration
        useTheOrderModule();               // [CALLER] the orders.* calls are real application code
        List<ConsumerRecord<String, byte[]>> shipments = waitForShipments();   // [DEMO-ONLY]
        printOutboxRows();                 // [DEMO-ONLY] what Tandem wrote, read straight from tandem_outbox
        printModulithRegistry();           // [DEMO-ONLY] what Spring Modulith tracked, from event_publication
        printOrderTopic();                 // [DEMO-ONLY] what the relay published on "orders"
        printShipments(shipments);
        System.out.println("\nDone.");
    }

    /** Step 1 [CALLER]: ordinary calls to the order module. Nothing in them names Tandem. */
    private void useTheOrderModule() {
        System.out.println("► Using the order module (plain Spring Modulith code)\n");

        // Two orders, their calls interleaved on purpose: the order that matters is the one within each
        // order, and Tandem keeps it per key whatever happens around it.
        orders.place(ORDER_A, "alice");
        orders.place(ORDER_B, "bob");
        orders.addLine(ORDER_A, "book", 1);
        orders.addLine(ORDER_B, "lamp", 2);
        orders.addLine(ORDER_A, "pen", 3);
        orders.complete(ORDER_A);
        orders.complete(ORDER_B);
        System.out.println("  order-A: placed, two lines, completed");
        System.out.println("  order-B: placed, one line, completed");

        // A transaction that fails after publishing: its outbox row rolls back with the order's change.
        orders.place(ORDER_EMPTY, "carol");
        try {
            orders.complete(ORDER_EMPTY);
        } catch (IllegalStateException refused) {
            System.out.println("  order-empty: placed, then its completion failed and rolled back");
        }
        System.out.println();
    }

    /**
     * The shipping module schedules a shipment after each order completes, asynchronously: wait for the two
     * shipments to be published before showing the tables, so they hold the whole story.
     */
    private List<ConsumerRecord<String, byte[]>> waitForShipments() {
        try (KafkaConsumer<String, byte[]> consumer =
                infrastructure.newConsumer("sample-modulith-shipments", DemoContainerInitializer.SHIPMENTS_TOPIC)) {
            return consume(consumer, SHIPMENTS);
        }
    }

    /** Step 2: one Tandem row per externalized event, written in the transaction that published it. */
    private void printOutboxRows() throws Exception {
        System.out.println("► tandem_outbox (written by Tandem's recorder, in each publishing transaction):");
        System.out.println("    aggregate_type              aggregate_id                          type");
        query("SELECT aggregate_type, aggregate_id, type FROM tandem_outbox ORDER BY id", resultSet ->
                System.out.printf("    %-27s %-37s %s%n", resultSet.getString(1), resultSet.getString(2),
                        simpleName(resultSet.getString(3))));
        System.out.println("\n  The aggregate type is the topic Spring Modulith names, the aggregate id its key.");
        System.out.println("  order-empty has no OrderCompleted: that transaction rolled back, outbox row included.");
        System.out.println("  ShipmentScheduled has no key, so each one is an aggregate of its own.\n");
    }

    /** Step 3: Spring Modulith keeps tracking its own listeners, unchanged by Tandem. */
    private void printModulithRegistry() throws Exception {
        waitUntilModulithCompletesItsListeners();
        System.out.println("► event_publication (Spring Modulith's registry, for listeners inside the app):");
        query("SELECT listener_id, completion_date IS NOT NULL FROM event_publication ORDER BY publication_date",
                resultSet -> System.out.printf("    %-48s %s%n",
                        resultSet.getString(1).replace(SampleModulithApplication.class.getPackageName() + ".", ""),
                        resultSet.getBoolean(2) ? "completed" : "pending"));
        System.out.println("\n  One entry per delivery to the shipping listener: the registry retries those.");
        System.out.println("  Tandem's recorder is not a transactional listener, so it adds no entry.\n");
    }

    /** Step 4: what the relay published on "orders", in the order a consumer of each key reads it. */
    private void printOrderTopic() {
        System.out.println("► Kafka topic \"" + DemoContainerInitializer.ORDERS_TOPIC + "\" (published by the relay):");
        Map<String, List<String>> typesByKey = new LinkedHashMap<>();
        try (KafkaConsumer<String, byte[]> consumer =
                infrastructure.newConsumer("sample-modulith-orders", DemoContainerInitializer.ORDERS_TOPIC)) {
            for (ConsumerRecord<String, byte[]> record : consume(consumer, ORDER_EVENTS)) {
                typesByKey.computeIfAbsent(record.key(), key -> new ArrayList<>())
                        .add(simpleName(header(record, TYPE_HEADER)));
            }
        }
        typesByKey.forEach((key, types) -> System.out.printf("    key %-12s %s%n", key, types));

        boolean inOrder = List.of("OrderPlaced", "OrderLineAdded", "OrderLineAdded", "OrderCompleted")
                .equals(typesByKey.get(ORDER_A))
                && List.of("OrderPlaced", "OrderLineAdded", "OrderCompleted").equals(typesByKey.get(ORDER_B))
                && List.of("OrderPlaced").equals(typesByKey.get(ORDER_EMPTY));
        System.out.println();
        System.out.println(inOrder
                ? "  ✓ Each order's events arrived in commit order; the rolled back completion never did."
                : "  ✗ Ordering check failed: see the output above.");
        System.out.println();
    }

    /** Step 5: the keyless events, on the topic Spring Modulith derived from their type. */
    private static void printShipments(List<ConsumerRecord<String, byte[]>> shipments) {
        System.out.println("► Kafka topic \"" + DemoContainerInitializer.SHIPMENTS_TOPIC + "\":");
        for (ConsumerRecord<String, byte[]> record : shipments) {
            System.out.printf("    key %s  %s%n", record.key(), new String(record.value(), StandardCharsets.UTF_8));
        }
        System.out.println("\n  No key in @Externalized: each event got a random one, and no order is kept.");
    }

    /** The registry marks a delivery completed just after the listener returns, so allow it a moment. */
    private void waitUntilModulithCompletesItsListeners() throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline && countPending() > 0) {
            Thread.sleep(100);
        }
    }

    private long countPending() throws Exception {
        long[] pending = new long[1];
        query("SELECT count(*) FROM event_publication WHERE completion_date IS NULL",
                resultSet -> pending[0] = resultSet.getLong(1));
        return pending[0];
    }

    private void query(String sql, RowPrinter printer) throws Exception {
        try (Connection connection = infrastructure.dataSource().getConnection();
                PreparedStatement statement = connection.prepareStatement(sql);
                ResultSet resultSet = statement.executeQuery()) {
            while (resultSet.next()) {
                printer.print(resultSet);
            }
        }
    }

    @FunctionalInterface
    private interface RowPrinter {
        void print(ResultSet resultSet) throws Exception;
    }

    /** Polls until {@code expected} records arrive, or 30 seconds pass. */
    private static List<ConsumerRecord<String, byte[]>> consume(KafkaConsumer<String, byte[]> consumer, int expected) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (records.size() < expected && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(200)).forEach(records::add);
        }
        return records;
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static String simpleName(String className) {
        return className.substring(className.lastIndexOf('.') + 1);
    }

    private static void banner() {
        System.out.println("=".repeat(64));
        System.out.println(" Tandem behind Spring Modulith's event externalization");
        System.out.println("=".repeat(64));
        System.out.println();
        System.out.println(" Spring Modulith decides which events leave the application, their topic");
        System.out.println(" and their key. Tandem writes each one in the transaction that published");
        System.out.println(" it, and its relay publishes them to Kafka in commit order per key.");
        System.out.println();
    }
}
