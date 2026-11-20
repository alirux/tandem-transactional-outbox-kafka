package com.codingful.tandem.inbox.sample;

import com.codingful.tandem.inbox.sample.billing.BillingService;
import com.codingful.tandem.inbox.sample.billing.BillingService.Counts;
import com.codingful.tandem.inbox.sample.orders.OrderService;
import com.codingful.tandem.inbox.sample.orders.OrdersRelay;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * <b>[DEMO-ONLY]</b> The five steps of the example, in a class of their own so that the application and
 * the integration test run the same story. Each step is printed as it runs, tagged with who owns it.
 *
 * <ul>
 *   <li><b>[PRODUCER]</b>: the code of the orders service.</li>
 *   <li><b>[CONSUMER]</b>: the code of the billing service.</li>
 *   <li><b>[TANDEM]</b> and <b>[TANDEM INBOX]</b>: the libraries, configured and started, never called
 *       inside.</li>
 *   <li><b>[DEMO-ONLY]</b>: containers, narration and the checks at the end.</li>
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

    /**
     * What the story ended with.
     *
     * @param expected        the balances the orders add up to
     * @param balances        the balances in billing after the five steps
     * @param contrast        the balances written by the handler that does not use the inbox
     * @param applied         the pass of step 2
     * @param afterStop       the pass of step 3
     * @param reread          the pass of step 4
     * @param withoutInbox    the pass of step 5
     * @param problems        what differs from what the story promises, empty when it all holds
     */
    public record Result(Map<String, Long> expected, Map<String, Long> balances, Map<String, Long> contrast,
                         Counts applied, Counts afterStop, Counts reread, Counts withoutInbox,
                         List<String> problems) {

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
    @SuppressWarnings("try")   // the relay is a resource kept running while the topic fills, never referenced
    public static Result run(Infrastructure infrastructure, PrintStream out) throws Exception {
        OrderService.createTables(infrastructure.orders());
        BillingService.createTables(infrastructure.billing());
        Map<String, Long> expected = new TreeMap<>();
        for (Order order : List.of(O1, O2, O3, O4)) {
            expected.merge(order.customer(), order.amount(), Long::sum);
        }

        // ---------------------------------------------------------------- step 1
        section(out, "Step 1: place and pay orders for two customers, interleaved");
        out.println("[PRODUCER] each call below is one transaction: the order row and its event commit together");
        OrderService orders = new OrderService(infrastructure.orders());
        said(out, "placed", O1, orders.place(O1.id(), O1.customer(), O1.amount()));
        said(out, "placed", O2, orders.place(O2.id(), O2.customer(), O2.amount()));
        said(out, "paid  ", O1, orders.pay(O1.id()));
        said(out, "placed", O3, orders.place(O3.id(), O3.customer(), O3.amount()));
        said(out, "paid  ", O2, orders.pay(O2.id()));
        said(out, "placed", O4, orders.place(O4.id(), O4.customer(), O4.amount()));
        said(out, "paid  ", O3, orders.pay(O3.id()));
        said(out, "paid  ", O4, orders.pay(O4.id()));
        out.println("[TANDEM] the relay reads the outbox and publishes each event to Kafka, keyed by order");
        try (OrdersRelay relay = OrdersRelay.start(infrastructure.orders(), infrastructure.bootstrapServers(),
                Infrastructure.TOPIC)) {
            infrastructure.awaitPublished(EVENTS);
            out.println("[DEMO-ONLY] " + EVENTS + " events are on the topic '" + Infrastructure.TOPIC + "'");
        }

        BillingService billing = new BillingService(infrastructure.billing(), infrastructure.bootstrapServers(),
                Infrastructure.TOPIC, observed -> out.printf("  %-15s %-8s ce_id=%-3d %-10s %s%n",
                        observed.viaInbox() ? "[TANDEM INBOX]" : "[CONSUMER]", observed.aggregate(), observed.id(),
                        observed.type(), observed.outcome()));

        // ---------------------------------------------------------------- step 2
        section(out, "Step 2: the billing service applies the events");
        out.println("[CONSUMER] a poll loop: one transaction per record, offsets committed after it");
        out.println("[CONSUMER] the records come partition by partition: the ce_ids of one order grow, across orders they need not");
        Counts applied = billing.consume(true);
        out.println("[DEMO-ONLY] the process is killed right after its last transaction, before that offset commit");
        out.println("[CONSUMER] balances: " + billing.balances());

        // ---------------------------------------------------------------- step 3
        section(out, "Step 3: billing starts again after the stop");
        out.println("[CONSUMER] billing starts again in the same group 'billing': Kafka resumes each partition from the offset the group committed");
        out.println("[CONSUMER] that offset is before the last record applied, so Kafka delivers that record again");
        Counts afterStop = billing.consume(false);
        out.println("[CONSUMER] balances: " + billing.balances() + " (unchanged)");

        // ---------------------------------------------------------------- step 4
        section(out, "Step 4: billing reads the whole topic again from the start");
        out.println("[CONSUMER] a new consumer takes the partitions without joining the group 'billing' and seeks to the beginning,");
        out.println("[CONSUMER] not to the group's committed offsets as in step 3: every record comes back");
        Counts reread = billing.replayWithInbox();
        out.println("[CONSUMER] balances: " + billing.balances() + " (unchanged)");

        // ---------------------------------------------------------------- step 5
        section(out, "Step 5: for contrast, the same re read without the inbox");
        billing.copyBalancesToContrast();
        out.println("[DEMO-ONLY] balance_contrast starts as a copy of the balances: " + billing.contrastBalances());
        out.println("[CONSUMER] the same loop, but the handler just adds: nothing recognizes a duplicate");
        Counts withoutInbox = billing.replayWithoutInbox();
        Map<String, Long> contrast = billing.contrastBalances();
        out.println("[CONSUMER] balances without the inbox: " + contrast + " (doubled)");

        // ---------------------------------------------------------------- the check
        Map<String, Long> balances = billing.balances();
        List<String> problems = new ArrayList<>();
        check(problems, "balances after step 4", expected, balances);
        check(problems, "step 2 applied", EVENTS, applied.applied());
        check(problems, "step 2 duplicates", 0, applied.duplicates());
        check(problems, "step 3 applied", 0, afterStop.applied());
        check(problems, "step 3 duplicates", 1, afterStop.duplicates());
        check(problems, "step 4 applied", 0, reread.applied());
        check(problems, "step 4 duplicates", EVENTS, reread.duplicates());
        check(problems, "order violations", 0,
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
        return new Result(expected, balances, contrast, applied, afterStop, reread, withoutInbox, problems);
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
