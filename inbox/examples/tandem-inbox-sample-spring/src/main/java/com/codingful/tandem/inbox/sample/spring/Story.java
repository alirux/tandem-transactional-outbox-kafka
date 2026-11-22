package com.codingful.tandem.inbox.sample.spring;

import com.codingful.tandem.inbox.sample.spring.Outcomes.Counts;
import com.codingful.tandem.inbox.sample.spring.billing.BillingApplication;
import com.codingful.tandem.inbox.sample.spring.billing.ContrastListener;
import com.codingful.tandem.inbox.sample.spring.orders.OrderService;
import com.codingful.tandem.inbox.sample.spring.orders.OrdersApplication;
import java.io.PrintStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

/**
 * <b>[DEMO-ONLY]</b> The five steps of the example, in a class of their own so that the application and
 * the integration test run the same story. Each step is printed as it runs, tagged with who owns it.
 *
 * <p>The two services are two Spring Boot contexts in this process, each with the beans of its own
 * service only. The story starts them, stops them and restarts the billing one, as an operator would.
 *
 * <ul>
 *   <li><b>[PRODUCER]</b>: the code of the orders service.</li>
 *   <li><b>[CONSUMER]</b>: the code of the billing service.</li>
 *   <li><b>[TANDEM]</b> and <b>[TANDEM INBOX]</b>: the libraries, configured and started, never called
 *       inside.</li>
 *   <li><b>[DEMO-ONLY]</b>: containers, offsets, narration and the checks at the end.</li>
 * </ul>
 */
public final class Story {

    /** An order the story places and pays. */
    private record Order(String id, String customer, long amount) {
    }

    private static final Order O1 = new Order("order-1", "alice", 50);
    private static final Order O2 = new Order("order-2", "bob", 30);
    private static final Order O3 = new Order("order-3", "alice", 20);
    private static final Order O4 = new Order("order-4", "bob", 45);
    private static final int EVENTS = 8;   // four orders, each placed and paid
    private static final String GROUP = "billing";

    /**
     * What the story ended with.
     *
     * @param expected     the balances the orders add up to
     * @param balances     the balances in billing after the five steps
     * @param contrast     the balances written by the listener that does not use the inbox
     * @param applied      the inbox's decisions in step 2
     * @param afterStop    the decisions in step 3
     * @param rewound      the records step 3 left to read again
     * @param reread       the decisions in step 4
     * @param problems     what differs from what the story promises, empty when it all holds
     */
    public record Result(Map<String, Long> expected, Map<String, Long> balances, Map<String, Long> contrast,
                         Counts applied, Counts afterStop, long rewound, Counts reread, List<String> problems) {

        /** @return {@code true} when every check holds */
        public boolean ok() {
            return problems.isEmpty();
        }
    }

    private Story() {
    }

    /**
     * Runs the five steps and the final check.
     *
     * @param infrastructure the started containers and databases
     * @param out            where the narration goes
     * @return the balances, the counts of each pass and the problems found
     * @throws Exception when a step fails
     */
    @SuppressWarnings("try")   // the billing context is a resource kept running while the group catches up, never referenced
    public static Result run(Infrastructure infrastructure, PrintStream out) throws Exception {
        Map<String, Long> expected = new TreeMap<>();
        for (Order order : List.of(O1, O2, O3, O4)) {
            expected.merge(order.customer(), order.amount(), Long::sum);
        }
        Offsets offsets = new Offsets(infrastructure.bootstrapServers(), Infrastructure.TOPIC);
        Outcomes outcomes = new Outcomes();

        try (ConfigurableApplicationContext orders = ordersContext(infrastructure)) {
            // ------------------------------------------------------------ step 1
            section(out, "Step 1: place and pay orders for two customers, interleaved");
            out.println("[TANDEM] the orders context starts Tandem's producer and its relay from the tandem.* properties");
            out.println("[PRODUCER] each call below is one transaction: the order row and its event commit together");
            OrderService service = orders.getBean(OrderService.class);
            said(out, "placed", O1, service.place(O1.id(), O1.customer(), O1.amount()));
            said(out, "placed", O2, service.place(O2.id(), O2.customer(), O2.amount()));
            said(out, "paid  ", O1, service.pay(O1.id()));
            said(out, "placed", O3, service.place(O3.id(), O3.customer(), O3.amount()));
            said(out, "paid  ", O2, service.pay(O2.id()));
            said(out, "placed", O4, service.place(O4.id(), O4.customer(), O4.amount()));
            said(out, "paid  ", O3, service.pay(O3.id()));
            said(out, "paid  ", O4, service.pay(O4.id()));
            out.println("[TANDEM] the relay reads the outbox and publishes each event to Kafka, keyed by order");
            offsets.awaitPublished(EVENTS);
            out.println("[DEMO-ONLY] " + EVENTS + " events are on the topic '" + Infrastructure.TOPIC + "'");

            // ------------------------------------------------------------ step 2
            section(out, "Step 2: the billing service applies the events");
            out.println("[CONSUMER] the billing context starts: Spring Kafka listener 'on' of BalanceListener, group '" + GROUP + "'");
            Counts applied;
            Counts afterStop;
            Counts reread;
            long rewound;
            Map<String, Long> balances;
            Map<String, Long> contrast;
            try (ConfigurableApplicationContext billing = billingContext(infrastructure, outcomes)) {
                offsets.awaitCaughtUp(GROUP, EVENTS);
                applied = outcomes.read();
                out.println("[TANDEM INBOX] " + describe(applied));
                out.println("[CONSUMER] balances: " + balances(infrastructure));
                out.println("[DEMO-ONLY] the group has committed the end of every partition");
            }

            // ------------------------------------------------------------ step 3
            section(out, "Step 3: billing starts again after a stop between its transaction and its offset commit");
            rewound = offsets.rewind(GROUP, 1);
            out.println("[DEMO-ONLY] the billing context is stopped; the committed offsets of the group move back by one record");
            out.println("[DEMO-ONLY] on each partition, the state a crash after the transaction and before the commit leaves: "
                    + rewound + " records will come again");
            Counts before = outcomes.read();
            try (ConfigurableApplicationContext billing = billingContext(infrastructure, outcomes)) {
                offsets.awaitCaughtUp(GROUP, EVENTS);
                afterStop = outcomes.read().since(before);
                out.println("[TANDEM INBOX] " + describe(afterStop) + ": the annotated method did not run for them");
                out.println("[CONSUMER] balances: " + balances(infrastructure) + " (unchanged)");
            }

            // ------------------------------------------------------------ step 4
            section(out, "Step 4: billing reads the whole topic again from the start");
            long again = offsets.rewindToBeginning(GROUP);
            out.println("[DEMO-ONLY] the billing context is stopped; the committed offsets of the group move to the beginning: "
                    + again + " records will come again");
            before = outcomes.read();
            try (ConfigurableApplicationContext billing = billingContext(infrastructure, outcomes)) {
                offsets.awaitCaughtUp(GROUP, EVENTS);
                reread = outcomes.read().since(before);
                out.println("[TANDEM INBOX] " + describe(reread));
                out.println("[CONSUMER] balances: " + balances(infrastructure) + " (unchanged)");
                balances = balances(infrastructure);

                // -------------------------------------------------------- step 5
                section(out, "Step 5: for contrast, the same re read without the inbox");
                copyBalancesToContrast(infrastructure);
                out.println("[DEMO-ONLY] balance_contrast starts as a copy of the balances: " + contrast(infrastructure));
                out.println("[CONSUMER] ContrastListener has a group of its own and no @TransactionalInbox: nothing recognizes a duplicate");
                billing.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(ContrastListener.ID).start();
                offsets.awaitCaughtUp(ContrastListener.GROUP, EVENTS);
                contrast = contrast(infrastructure);
                out.println("[CONSUMER] balances without the inbox: " + contrast + " (doubled)");
            }

            // ------------------------------------------------------------ the check
            List<String> problems = new ArrayList<>();
            check(problems, "balances after step 4", expected, balances);
            check(problems, "step 2 applied", (long) EVENTS, applied.applied());
            check(problems, "step 2 duplicates", 0L, applied.duplicates());
            check(problems, "step 3 applied", 0L, afterStop.applied());
            check(problems, "step 3 duplicates", rewound, afterStop.duplicates());
            check(problems, "step 3 records read again", true, rewound > 0);
            check(problems, "step 4 applied", 0L, reread.applied());
            check(problems, "step 4 duplicates", (long) EVENTS, reread.duplicates());
            check(problems, "order violations", 0L,
                    applied.orderViolations() + afterStop.orderViolations() + reread.orderViolations());
            Map<String, Long> doubled = new TreeMap<>();
            expected.forEach((customer, amount) -> doubled.put(customer, 2 * amount));
            check(problems, "balances without the inbox", doubled, contrast);

            section(out, "Self check");
            out.println("[DEMO-ONLY] expected balances:           " + expected);
            out.println("[DEMO-ONLY] balances with Tandem Inbox:  " + balances);
            out.println("[DEMO-ONLY] balances without the inbox:  " + contrast + " (expected " + doubled + ")");
            if (problems.isEmpty()) {
                out.println("[DEMO-ONLY] OK: every event was applied once, however many times it was delivered.");
            } else {
                problems.forEach(problem -> out.println("[DEMO-ONLY] FAILED: " + problem));
            }
            return new Result(expected, balances, contrast, applied, afterStop, rewound, reread, problems);
        }
    }

    // ---------------------------------------------------------------------- the two contexts

    static ConfigurableApplicationContext ordersContext(Infrastructure infrastructure) {
        return new SpringApplicationBuilder(OrdersApplication.class)
                .web(WebApplicationType.NONE)
                .properties("spring.config.name=orders",
                        "spring.datasource.url=" + infrastructure.jdbcUrl("orders"),
                        "spring.datasource.username=" + infrastructure.username(),
                        "spring.datasource.password=" + infrastructure.password(),
                        // Bracketed, so the dotted key binds as the single producer property.
                        "tandem.kafka.producer[bootstrap.servers]=" + infrastructure.bootstrapServers())
                .run();
    }

    static ConfigurableApplicationContext billingContext(Infrastructure infrastructure, Outcomes outcomes,
            String... extra) {
        return new SpringApplicationBuilder(BillingApplication.class)
                .web(WebApplicationType.NONE)
                .properties(extra)
                .properties("spring.config.name=billing",
                        "spring.datasource.url=" + infrastructure.jdbcUrl("billing"),
                        "spring.datasource.username=" + infrastructure.username(),
                        "spring.datasource.password=" + infrastructure.password(),
                        "spring.kafka.bootstrap-servers=" + infrastructure.bootstrapServers())
                // The InboxMetrics bean: Tandem Inbox picks it up from the context.
                .initializers(context -> context.getBeanFactory().registerSingleton("outcomes", outcomes))
                .run();
    }

    // ---------------------------------------------------------------------- the balances

    private static Map<String, Long> balances(Infrastructure infrastructure) throws SQLException {
        return read(infrastructure, "balance");
    }

    private static Map<String, Long> contrast(Infrastructure infrastructure) throws SQLException {
        return read(infrastructure, "balance_contrast");
    }

    private static Map<String, Long> read(Infrastructure infrastructure, String table) throws SQLException {
        Map<String, Long> balances = new TreeMap<>();
        try (Connection connection = infrastructure.billing().getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT customer, amount FROM " + table)) {
            while (rows.next()) {
                balances.put(rows.getString(1), rows.getLong(2));
            }
        }
        return balances;
    }

    private static void copyBalancesToContrast(Infrastructure infrastructure) throws SQLException {
        try (Connection connection = infrastructure.billing().getConnection();
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM balance_contrast");
            statement.executeUpdate("INSERT INTO balance_contrast SELECT customer, amount FROM balance");
        }
    }

    // ---------------------------------------------------------------------- narration

    private static String describe(Counts counts) {
        return counts.applied() + " APPLIED, " + counts.duplicates() + " DUPLICATE";
    }

    private static void section(PrintStream out, String title) {
        out.println();
        out.println(title);
        out.println("-".repeat(title.length()));
    }

    private static void said(PrintStream out, String what, Order order, long ceId) {
        out.printf("  [PRODUCER] %s %s  ce_id=%-3d for %s, amount %d%n",
                what, order.id(), ceId, order.customer(), order.amount());
    }

    private static void check(List<String> problems, String what, Object expected, Object actual) {
        if (!expected.equals(actual)) {
            problems.add(what + ": expected " + expected + " but was " + actual);
        }
    }
}
