package com.codingful.tandem.inbox.sample.spring;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * <h2>Tandem and Tandem Inbox together, on Spring Boot</h2>
 *
 * <p>Run this class directly (or {@code run.sh}). Docker must be running; the containers start
 * automatically. The example takes about a minute and ends with an exit code: 0 when every check holds.
 *
 * <h3>The story</h3>
 *
 * <p>The same story as the plain example, on Spring Boot. Two services, each with its own database and
 * its own Spring Boot context, both in this process. An <b>orders</b> service writes an order and its
 * event in one transaction, with Tandem's Spring producer, and Tandem's relay publishes the events. A
 * <b>billing</b> service reads them from Kafka with a {@code @KafkaListener} marked
 * {@code @TransactionalInbox}, and adds each paid order's amount to its customer's balance. The effect is
 * not idempotent on purpose: an event applied twice would show as a wrong balance.
 *
 * <p>Kafka delivers at least once, so the same event can come twice. Tandem Inbox makes the effect happen
 * once. The five steps:
 *
 * <ol>
 *   <li>Orders for two customers are placed and paid, interleaved. Each order and its event commit
 *       together, and Tandem's relay publishes the events.</li>
 *   <li>Billing applies the events: every one is {@code APPLIED}, the balances are right.</li>
 *   <li>Billing stops, the committed offsets of its group move back by one record per partition (what a
 *       crash between the transaction and the offset commit leaves), and billing starts again. Those
 *       records are {@code DUPLICATE}: the balances do not change.</li>
 *   <li>Billing stops, its group goes back to the beginning of the topic and billing starts again: every
 *       event is a {@code DUPLICATE}.</li>
 *   <li>For contrast, a listener without the inbox, in a group of its own, reads the whole topic: the
 *       balances double.</li>
 * </ol>
 *
 * <h3>Who does what</h3>
 *
 * <p>Every printed line is tagged with who owns it in a real application:
 *
 * <ul>
 *   <li><b>[PRODUCER]</b>: the orders service, in {@code ...sample.spring.orders}.</li>
 *   <li><b>[CONSUMER]</b>: the billing service, in {@code ...sample.spring.billing}. It imports no
 *       Tandem class: only Spring, Kafka and Tandem Inbox.</li>
 *   <li><b>[TANDEM]</b>: the producer and the relay, wired by Tandem's Spring modules from properties.</li>
 *   <li><b>[TANDEM INBOX]</b>: the inbox that decides, for each event, whether the method runs.</li>
 *   <li><b>[DEMO-ONLY]</b>: containers, offsets, the narration and the final check. None of it ships
 *       with either library or appears in a real application.</li>
 * </ul>
 *
 * <p>The guide chapter "Tandem and Tandem Inbox Together" walks through this code.
 *
 * <p>With {@code --live} it tells no story: orders are placed without end and the standalone Admin API server
 * runs on the billing database, to try the command line on a real consumer ({@link Live}).
 */
public final class SampleSpringApplication {

    private SampleSpringApplication() {
    }

    /**
     * @param args {@code --live} for the live mode, else nothing
     * @throws Exception when the infrastructure or a step fails
     */
    public static void main(String[] args) throws Exception {
        System.out.println("=".repeat(64));
        System.out.println(" Tandem and Tandem Inbox together, on Spring Boot");
        System.out.println("=".repeat(64));
        System.out.println();
        System.out.println("[DEMO-ONLY] Starting PostgreSQL and Kafka (Docker)...");
        boolean live = List.of(args).contains("--live");
        boolean ok = true;
        try (Infrastructure infrastructure = new Infrastructure().start()) {
            System.out.println("[DEMO-ONLY] ready. PostgreSQL " + infrastructure.jdbcUrl("postgres")
                    + " (databases orders and billing), Kafka " + infrastructure.bootstrapServers());
            if (live) {
                Live.run(infrastructure, System.out, new BufferedReader(
                        new InputStreamReader(System.in, StandardCharsets.UTF_8)));
            } else {
                ok = Story.run(infrastructure, System.out).ok();
            }
        }
        System.out.println();
        System.out.println(ok ? "Done." : "Failed: see the lines marked FAILED above.");
        System.exit(ok ? 0 : 1);
    }
}
