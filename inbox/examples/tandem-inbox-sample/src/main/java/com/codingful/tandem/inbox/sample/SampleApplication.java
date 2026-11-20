package com.codingful.tandem.inbox.sample;

/**
 * <h2>Tandem and Tandem Inbox together</h2>
 *
 * <p>Run this class directly (or {@code run.sh}). Docker must be running; the containers start
 * automatically. The example takes about a minute and ends with an exit code: 0 when every check holds.
 *
 * <h3>The story</h3>
 *
 * <p>Two services, each with its own database. An <b>orders</b> service writes an order and its event in
 * one transaction, with Tandem's outbox. A <b>billing</b> service reads the events from Kafka and adds
 * each paid order's amount to its customer's balance. The effect is not idempotent on purpose: an event
 * applied twice would show as a wrong balance.
 *
 * <p>Kafka delivers at least once, so the same event can come twice. Tandem Inbox makes the effect happen
 * once. The five steps:
 *
 * <ol>
 *   <li>Orders for two customers are placed and paid, interleaved. Each order and its event commit
 *       together, and Tandem's relay publishes the events.</li>
 *   <li>Billing applies the events: every one is {@code APPLIED}, the balances are right.</li>
 *   <li>Billing stops after its last transaction commits and before its offset is committed, then
 *       starts again. The event is delivered again and is a {@code DUPLICATE}: the balances do not
 *       change.</li>
 *   <li>Billing reads the whole topic again from the start: every event is a {@code DUPLICATE}.</li>
 *   <li>For contrast, the same re read with a handler that does not use the inbox: the balances
 *       double.</li>
 * </ol>
 *
 * <h3>Who does what</h3>
 *
 * <p>Every printed line is tagged with who owns it in a real application:
 *
 * <ul>
 *   <li><b>[PRODUCER]</b>: the orders service, in {@code ...sample.orders}. The only Tandem classes it
 *       uses are the outbox repository and its message.</li>
 *   <li><b>[CONSUMER]</b>: the billing service, in {@code ...sample.billing}. It imports no Tandem
 *       class: only Kafka, JDBC and Tandem Inbox.</li>
 *   <li><b>[TANDEM]</b>: the relay that publishes the outbox to Kafka. You configure and start it; you
 *       never call inside it.</li>
 *   <li><b>[TANDEM INBOX]</b>: the inbox that decides, for each event, whether to run the handler.</li>
 *   <li><b>[DEMO-ONLY]</b>: containers, topic creation, the narration and the final check. None of it
 *       ships with either library or appears in a real application.</li>
 * </ul>
 *
 * <p>The guide chapter "Tandem and Tandem Inbox Together" walks through this code.
 */
public final class SampleApplication {

    private SampleApplication() {
    }

    /**
     * @param args ignored
     * @throws Exception when the infrastructure or a step fails
     */
    public static void main(String[] args) throws Exception {
        System.out.println("=".repeat(64));
        System.out.println(" Tandem and Tandem Inbox together");
        System.out.println("=".repeat(64));
        System.out.println();
        System.out.println("[DEMO-ONLY] Starting PostgreSQL and Kafka (Docker)...");
        boolean ok;
        try (Infrastructure infrastructure = new Infrastructure().start()) {
            System.out.println("[DEMO-ONLY] ready. PostgreSQL " + infrastructure.jdbcUrl()
                    + " (databases orders and billing), Kafka " + infrastructure.bootstrapServers());
            ok = Story.run(infrastructure, System.out).ok();
        }
        System.out.println();
        System.out.println(ok ? "Done." : "Failed: see the lines marked FAILED above.");
        System.exit(ok ? 0 : 1);
    }
}
