package com.codingful.tandem.inbox.sample.spring;

import com.codingful.tandem.inbox.sample.spring.Outcomes.Counts;
import com.codingful.tandem.inbox.sample.spring.billing.BalanceListener;
import com.codingful.tandem.inbox.sample.spring.orders.OrderService;
import java.io.BufferedReader;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * <b>[DEMO-ONLY]</b> The live mode of the example ({@code run.sh --live}): the same two services, with orders
 * placed and paid without end, and the standalone Admin API server on the billing database, so that the
 * command line can be tried on a real consumer. It runs until {@code quit} or Ctrl+C.
 *
 * <p>Commands, one per line on the standard input, play the operator of the runbooks: {@code stop} and
 * {@code start} the billing service, {@code rewind} its group's offsets to the beginning while it is
 * stopped, {@code poison} to place and pay an order whose payment billing refuses at every attempt (a poison
 * event, to pass over with {@code tandem-inbox-cli marks skip}), {@code quit}.
 *
 * <p>Billing runs here with a consumer per partition, as several instances would: a poison event then holds
 * its own partition only, and the others keep moving.
 */
final class Live {

    /** The image of the standalone server: built from this commit by {@code run.sh --live}. */
    static final String ADMIN_IMAGE =
            System.getProperty("tandem.inbox.sample.admin.image", "tandem-inbox-admin-server:local");

    private static final List<String> CUSTOMERS = List.of("alice", "bob", "carol");
    private static final Duration PACE = Duration.ofMillis(200);   // one order placed and one paid: 10 events a second
    private static final String GROUP = "billing";
    private static final String COMMANDS = "Commands: stop | start | rewind (stopped only) | poison | quit";
    /** One consumer per partition of the topic, as three instances of billing would be. */
    private static final String CONSUMER_PER_PARTITION = "spring.kafka.listener.concurrency=3";

    private Live() {
    }

    /**
     * Runs the live mode until {@code quit} or the end of the input.
     *
     * @param infrastructure the started containers and databases
     * @param out            where the narration goes
     * @param in             the operator's commands
     * @throws Exception when a service or the server fails to start
     */
    static void run(Infrastructure infrastructure, PrintStream out, BufferedReader in) throws Exception {
        Outcomes outcomes = new Outcomes();
        Offsets offsets = new Offsets(infrastructure.bootstrapServers(), Infrastructure.TOPIC);
        ScheduledExecutorService traffic = Executors.newSingleThreadScheduledExecutor();
        try (GenericContainer<?> admin = adminServer(infrastructure);
             ConfigurableApplicationContext orders = Story.ordersContext(infrastructure)) {
            ConfigurableApplicationContext billing = Story.billingContext(infrastructure, outcomes, CONSUMER_PER_PARTITION);
            OrderService service = orders.getBean(OrderService.class);
            AtomicLong placed = new AtomicLong();
            traffic.scheduleWithFixedDelay(() -> {
                try {
                    long n = placed.incrementAndGet();
                    service.place("order-" + n, CUSTOMERS.get((int) (n % CUSTOMERS.size())), 10 + n % 90);
                    if (n > 1) {
                        service.pay("order-" + (n - 1));
                    }
                } catch (RuntimeException e) {
                    out.println("[DEMO-ONLY] the orders service failed: " + e.getMessage());
                }
            }, 0, PACE.toMillis(), TimeUnit.MILLISECONDS);
            Counts[] last = {outcomes.read()};
            traffic.scheduleAtFixedRate(() -> {
                Counts now = outcomes.read();
                Counts delta = now.since(last[0]);
                last[0] = now;
                out.printf("[LIVE] last 10s: %d events applied, %d duplicates, %d failed attempts."
                                + " Since the start: %d orders, %d applied, %d duplicates, %d failed attempts.%n",
                        delta.applied(), delta.duplicates(), delta.failures(),
                        placed.get(), now.applied(), now.duplicates(), now.failures());
            }, 10, 10, TimeUnit.SECONDS);

            String url = "http://" + admin.getHost() + ":" + admin.getMappedPort(8080) + "/tandem-inbox/admin/v1";
            out.println();
            out.println("Live: orders are placed and paid without end, billing applies them.");
            out.println("The Admin API of the billing database, for tandem-inbox-cli:");
            out.println();
            out.println("  export TANDEM_INBOX_ADMIN_URL=" + url);
            out.println("  tandem-inbox-cli marks summary --consumer billing --watch --interval 2s");
            out.println();
            out.println("Consumer billing, source /orders, stream " + Infrastructure.TOPIC + ", aggregates order-1, order-2...");
            out.println("Every 10 seconds a [LIVE] line counts billing's events: applied, discarded as duplicates,");
            out.println("and failed attempts (rolled back, retried in place).");
            out.println(COMMANDS);

            try {
                operate(infrastructure, outcomes, offsets, service, billing, out, in);
            } finally {
                // The traffic stops before the services it calls are closed.
                traffic.shutdownNow();
                traffic.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Applies the operator's commands until {@code quit} or the end of the input, then stops billing.
     */
    private static void operate(Infrastructure infrastructure, Outcomes outcomes,
            Offsets offsets, OrderService service, ConfigurableApplicationContext running, PrintStream out,
            BufferedReader in)
            throws Exception {
        ConfigurableApplicationContext billing = running;
        int poisoned = 0;
        try {
            String line;
            while ((line = in.readLine()) != null) {
                switch (line.trim()) {
                    case "stop" -> {
                        if (billing == null) {
                            out.println("[DEMO-ONLY] billing is already stopped");
                        } else {
                            billing.close();
                            billing = null;
                            out.println("[DEMO-ONLY] billing stopped: its marks stay still, a reset or a delete may run");
                        }
                    }
                    case "start" -> {
                        if (billing != null) {
                            out.println("[DEMO-ONLY] billing is already running");
                        } else {
                            billing = Story.billingContext(infrastructure, outcomes, CONSUMER_PER_PARTITION);
                            out.println("[DEMO-ONLY] billing started: it reads from its group's committed offsets");
                        }
                    }
                    case "rewind" -> {
                        if (billing != null) {
                            out.println("[DEMO-ONLY] stop billing first: a group with a running member keeps its offsets");
                        } else {
                            long again = offsets.rewindToBeginning(GROUP);
                            out.println("[DEMO-ONLY] the offsets of group " + GROUP + " are at the beginning: " + again
                                    + " records will come again on start; those above the marks are applied");
                        }
                    }
                    case "poison" -> {
                        String order = "order-" + BalanceListener.POISON + "-" + ++poisoned;
                        service.place(order, BalanceListener.POISON, 66);
                        long ceId = service.pay(order);
                        out.println("[DEMO-ONLY] " + order + " placed and paid: billing refuses customer "
                                + BalanceListener.POISON + ", so its payment (ce_id " + ceId + ") fails at every attempt and");
                        out.println("holds its partition; the failed attempts climb. The others keep moving. To pass over it,");
                        out.println("billing running:");
                        out.println();
                        out.println("  tandem-inbox-cli marks skip --consumer billing --source /orders --stream "
                                + Infrastructure.TOPIC + " --aggregate-id " + order + " --event-id " + ceId
                                + " --reason \"poison event\"");
                        out.println();
                    }
                    case "quit" -> {
                        return;
                    }
                    case "" -> { }
                    default -> out.println(COMMANDS);
                }
            }
        } finally {
            if (billing != null) {
                billing.close();
            }
        }
    }

    /** The standalone Admin API server on the billing database, reached through the host's mapped port. */
    private static GenericContainer<?> adminServer(Infrastructure infrastructure) {
        Testcontainers.exposeHostPorts(infrastructure.postgresPort());
        GenericContainer<?> admin = new GenericContainer<>(DockerImageName.parse(ADMIN_IMAGE))
                .withEnv("SPRING_DATASOURCE_URL",
                        "jdbc:postgresql://host.testcontainers.internal:" + infrastructure.postgresPort() + "/billing")
                .withEnv("SPRING_DATASOURCE_USERNAME", infrastructure.username())
                .withEnv("SPRING_DATASOURCE_PASSWORD", infrastructure.password())
                .withExposedPorts(8080, 8081)
                .waitingFor(Wait.forHttp("/actuator/health/readiness").forPort(8081)
                        .withStartupTimeout(Duration.ofMinutes(2)));
        admin.start();
        return admin;
    }
}
