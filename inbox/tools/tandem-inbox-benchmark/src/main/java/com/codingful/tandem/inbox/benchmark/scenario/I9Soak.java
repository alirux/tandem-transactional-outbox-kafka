package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.BenchmarkEnvironment;
import com.codingful.tandem.inbox.benchmark.ConsumerGroup;
import com.codingful.tandem.inbox.benchmark.Effect;
import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Pacer;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.RunConfig;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxHandler;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * {@code I9}: correctness over a long run, for {@code --duration} seconds. Two consumer groups share one consumer name,
 * so every record is delivered at least twice and two transactions race on the same marks. The producer repeats
 * events, at once and an event later, and delivers one id after the next one, which must be refused. All the
 * while something fails: a consumer dies after its commit or inside its transaction, the server ends every
 * connection, the server is killed and started again.
 *
 * <p>At the end each event has its effect once, and the effects of an aggregate were applied in order with none missing
 * ({@code bench_chain}, which every effect advances and which counts a step that does not follow the last).
 */
public final class I9Soak implements Scenario {

    /** What goes wrong, in turn. */
    private enum Fault { CRASH_AFTER_COMMIT, KILL_CONNECTIONS, CRASH_IN_TRANSACTION, KILL_SERVER }

    /** One in this many faults kills the server; the others take turns. */
    private static final int KILL_SERVER_EVERY = 10;
    private static final Duration CATCH_UP = Duration.ofMinutes(10);
    private static final String CONSUMER = "bench-i9";
    private static final String ORDERED = "i9-";
    private static final String REORDERED = "i9v-";

    @Override
    public String id() {
        return "I9";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        RunConfig config = context.config();
        BenchmarkEnvironment environment = context.environment();
        environment.resetBilling();
        String topic = context.newTopic(id(), "");
        int seconds = config.smoke() ? 20 : config.duration();
        long events = (long) seconds * config.rate();
        int aggregates = (int) Math.max(1, Math.min(config.aggregates(), events / 4));
        long rounds = events / aggregates;
        long total = rounds * aggregates;
        seedChains(environment, aggregates);

        JdbcTransactions transactions = new JdbcTransactions(environment.billing());
        MarkInbox inbox = MarkInbox.builder(CONSUMER, new JdbcMarkStore(transactions), transactions).build();
        LongAdder wrongViolations = new LongAdder();
        Inbox watched = watching(inbox, wrongViolations);
        AtomicBoolean producing = new AtomicBoolean(true);
        Map<Fault, AtomicLong> faults = new TreeMap<>();
        for (Fault fault : Fault.values()) {
            faults.put(fault, new AtomicLong());
        }
        AtomicLong sentSoFar = new AtomicLong();
        long amount = 0;
        long repeated = 0;
        long reordered = 0;
        try (ConsumerGroup first = new ConsumerGroup(environment, topic, CONSUMER + "-a", watched, transactions, null);
             ConsumerGroup second = new ConsumerGroup(environment, topic, CONSUMER + "-b", watched, transactions, null);
             EventSource source = new EventSource(environment.bootstrapServers());
             Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, environment.bootstrapServers()))) {
            List<ConsumerGroup> groups = List.of(first, second);
            for (ConsumerGroup group : groups) {
                group.retryUntilApplied();
                group.handler(I9Soak::handle);
                group.start(3);
            }
            environment.timeline().variant("soak", () -> first.counts().applied.sum() + second.counts().applied.sum());
            Duration every = config.smoke() ? Duration.ofSeconds(3) : Duration.ofSeconds(20);
            Thread saboteur = new Thread(() -> sabotage(environment, groups, faults, producing, every,
                    config.smoke() ? 4 : KILL_SERVER_EVERY), "bench-saboteur");
            saboteur.setDaemon(true);
            saboteur.start();
            Thread reporter = new Thread(() -> progress(sentSoFar, groups, faults, producing), "bench-progress");
            reporter.setDaemon(true);
            reporter.start();

            Pacer pacer = new Pacer(System.nanoTime(), config.rate());
            for (long n = 0; n < total; n++) {
                long intended = pacer.awaitIntended(n);
                source.send(EventSource.record(topic, "i9", aggregates, n, intended));
                amount += EventSource.amountOf(n);
                if (n % 10 == 0) {
                    source.send(EventSource.record(topic, "i9", aggregates, n, intended));
                    repeated++;
                }
                if (n % 50 == 7 && n >= aggregates) {
                    source.send(EventSource.record(topic, "i9", aggregates, n - aggregates, intended));
                    repeated++;
                }
                if (n % 500 == 0) {
                    // The third is refused: its id is below the mark and was never applied.
                    String aggregate = REORDERED + n;
                    for (long id : new long[] {1, 3, 2}) {
                        source.send(EventSource.record(topic, aggregate, id, 1, intended));
                    }
                    reordered++;
                    amount += 2;
                }
                sentSoFar.set(n + 1);
            }
            source.flush();
            producing.set(false);
            saboteur.join();
            reporter.interrupt();

            for (ConsumerGroup group : groups) {
                long lag = awaitNoLag(admin, topic, group == first ? CONSUMER + "-a" : CONSUMER + "-b");
                report.check(lag == 0, "soak: " + lag + " records not handled after " + CATCH_UP);
            }
            report.check(source.failures() == 0, "soak: " + source.failures() + " sends failed");
            verify(environment, report, topic, new Expected(aggregates, rounds, total, reordered, amount));

            long twice = first.counts().appliedTwice.sum() + second.counts().appliedTwice.sum();
            long applied = first.counts().applied.sum() + second.counts().applied.sum();
            long duplicates = first.counts().duplicates.sum() + second.counts().duplicates.sum();
            long violations = first.counts().violations.sum() + second.counts().violations.sum();
            report.check(twice == 0, "soak: " + twice + " duplicates reached the handler");
            report.check(wrongViolations.sum() == 0, "soak: " + wrongViolations.sum()
                    + " order violations on aggregates sent in order");
            report.check(violations >= reordered, "soak: " + violations + " order violations, " + reordered + " sent");
            report.check(first.counts().failures.sum() + second.counts().failures.sum() == 0, "soak: records given up");
            // A commit whose answer was lost with its connection is applied, and seen as a duplicate by the retry.
            report.check(applied <= total + 2 * reordered, "soak: " + applied + " applied, more than were sent");

            report.row(Row.of("soak", "duration", seconds, "s"));
            report.row(Row.of("soak", "events.sent", total + 2 * reordered, "events"));
            report.row(Row.of("soak", "events.repeated", repeated, "events"));
            report.row(Row.of("soak", "events.reordered", reordered, "events"));
            report.row(Row.of("soak", "applied", applied, "events"));
            report.row(Row.of("soak", "commits.answer_lost", total + 2 * reordered - applied, "events"));
            report.row(Row.of("soak", "duplicates", duplicates, "events"));
            report.row(Row.of("soak", "order_violations", violations, "events"));
            faults.forEach((fault, count) -> report.row(
                    Row.of("soak", "fault." + fault.name().toLowerCase(Locale.ROOT), count.get(), "faults")));
            Map<String, Long> retried = retried(groups);
            retried.forEach((kind, count) -> report.row(Row.of("soak", "retried." + kind, count, "attempts")));
            report.note(total + 2 * reordered + " events in " + seconds + " s, each with one effect and in order; "
                    + duplicates + " duplicates and " + violations + " late events discarded; faults " + faults
                    + "; attempts made again " + retried);
        }
        return report.finish();
    }

    /** What the producer sent, for {@link #verify}. */
    private record Expected(int aggregates, long rounds, long ordered, long reordered, long amount) {
    }

    private static void verify(BenchmarkEnvironment environment, Report report, String topic, Expected expected)
            throws SQLException {
        new Ledger(environment.billing()).verify(report, "soak", expected.ordered() + 2 * expected.reordered(),
                expected.amount(), 0);
        long gaps = environment.scalar("SELECT coalesce(sum(gaps), 0) FROM bench_chain");
        report.check(gaps == 0, "soak: " + gaps + " effects out of order");
        long behind = environment.scalar("SELECT count(*) FROM bench_chain WHERE last_id <> " + expected.rounds());
        report.check(behind == 0, "soak: " + behind + " aggregates did not reach their last event");
        long late = environment.scalar("SELECT count(*) FROM bench_effect WHERE subject LIKE '" + REORDERED
                + "%' AND event_id = 2");
        report.check(late == 0, "soak: " + late + " late events applied");
        String marks = "SELECT count(*) FROM tandem_inbox_mark WHERE consumer = '" + CONSUMER + "' AND stream = '" + topic
                + "' AND aggregate_id LIKE '";
        long ordered = environment.scalar(marks + ORDERED + "%' AND mark = " + expected.rounds());
        report.check(ordered == expected.aggregates(), "soak: " + ordered + " marks at the last event, "
                + expected.aggregates() + " expected");
        long reordered = environment.scalar(marks + REORDERED + "%' AND mark = 3");
        report.check(reordered == expected.reordered(), "soak: " + reordered + " marks at the event before the late one, "
                + expected.reordered() + " expected");
    }

    /** The effect of every scenario, and for an aggregate sent in order one step of its chain. */
    private static void handle(Connection connection, InboxEvent event, byte[] payload) throws SQLException {
        Effect.apply(connection, event.source(), event.stream(), event.aggregateId(), event.id(), payload);
        if (!event.aggregateId().startsWith(ORDERED)) {
            return;
        }
        try (PreparedStatement step = connection.prepareStatement("UPDATE bench_chain SET "
                + "gaps = gaps + CASE WHEN last_id = ? THEN 0 ELSE 1 END, last_id = ? WHERE subject = ?")) {
            step.setLong(1, event.id() - 1);
            step.setLong(2, event.id());
            step.setString(3, event.aggregateId());
            if (step.executeUpdate() != 1) {
                throw new SQLException("no such chain: " + event.aggregateId());
            }
        }
    }

    private static void seedChains(BenchmarkEnvironment environment, int aggregates) throws SQLException {
        try (Connection connection = environment.billing().getConnection();
             PreparedStatement insert = connection.prepareStatement("INSERT INTO bench_chain VALUES (?, 0, 0)")) {
            connection.setAutoCommit(false);
            for (int i = 0; i < aggregates; i++) {
                insert.setString(1, ORDERED + i);
                insert.addBatch();
                if (i % 1_000 == 999) {
                    insert.executeBatch();
                }
            }
            insert.executeBatch();
            connection.commit();
            connection.setAutoCommit(true);
        }
    }

    /** Counts the violations of the aggregates whose events were sent in order: there must be none. */
    private static Inbox watching(Inbox inbox, LongAdder wrong) {
        return new Inbox() {
            @Override
            public Outcome apply(InboxEvent event, InboxHandler handler) {
                Outcome outcome = inbox.apply(event, handler);
                if (outcome == Outcome.ORDER_VIOLATION && event.aggregateId().startsWith(ORDERED)) {
                    wrong.increment();
                    System.err.println("order violation on " + event.aggregateId() + " id " + event.id());
                }
                return outcome;
            }

            @Override
            public void released(String stream, int partition) {
                inbox.released(stream, partition);
            }
        };
    }

    private static void sabotage(BenchmarkEnvironment environment, List<ConsumerGroup> groups,
                                 Map<Fault, AtomicLong> faults, AtomicBoolean producing, Duration every, int killEvery) {
        Fault[] inTurn = {Fault.CRASH_AFTER_COMMIT, Fault.KILL_CONNECTIONS, Fault.CRASH_IN_TRANSACTION};
        for (int n = 1; producing.get(); n++) {
            try {
                Thread.sleep(every.toMillis());
                if (!producing.get()) {
                    return;
                }
                Fault fault = n % killEvery == 0 ? Fault.KILL_SERVER : inTurn[n % inTurn.length];
                ConsumerGroup group = groups.get(n % groups.size());
                switch (fault) {
                    case CRASH_AFTER_COMMIT -> group.crashOne(ConsumerGroup.Crash.AFTER_COMMIT);
                    case CRASH_IN_TRANSACTION -> group.crashOne(ConsumerGroup.Crash.IN_TRANSACTION);
                    case KILL_CONNECTIONS -> environment.killConnections();
                    case KILL_SERVER -> environment.killServer();
                }
                faults.get(fault).incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                System.err.println("fault not made: " + e);
            }
        }
    }

    private static void progress(AtomicLong sent, List<ConsumerGroup> groups, Map<Fault, AtomicLong> faults,
                                 AtomicBoolean producing) {
        long start = System.nanoTime();
        try {
            while (producing.get()) {
                Thread.sleep(60_000);
                System.out.printf(Locale.ROOT, "I9 %4d s: sent %d, applied %d, duplicates %d, late %d, faults %s, again %s%n",
                        (System.nanoTime() - start) / 1_000_000_000L, sent.get(),
                        groups.stream().mapToLong(g -> g.counts().applied.sum()).sum(),
                        groups.stream().mapToLong(g -> g.counts().duplicates.sum()).sum(),
                        groups.stream().mapToLong(g -> g.counts().violations.sum()).sum(), faults, retried(groups));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Map<String, Long> retried(List<ConsumerGroup> groups) {
        Map<String, Long> all = new TreeMap<>();
        for (ConsumerGroup group : groups) {
            group.counts().retried.forEach((kind, count) -> all.merge(kind, count.sum(), Long::sum));
        }
        return all;
    }

    /** Waits until a group has committed the end of every partition, and returns what is left at the bound. */
    private static long awaitNoLag(Admin admin, String topic, String group) throws Exception {
        long deadline = System.nanoTime() + CATCH_UP.toNanos();
        while (true) {
            Map<TopicPartition, OffsetSpec> ends = new java.util.HashMap<>();
            for (int partition = 0; partition < RunConfig.PARTITIONS; partition++) {
                ends.put(new TopicPartition(topic, partition), OffsetSpec.latest());
            }
            var latest = admin.listOffsets(ends).all().get();
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            long lag = 0;
            for (var end : latest.entrySet()) {
                OffsetAndMetadata offset = committed.get(end.getKey());
                lag += end.getValue().offset() - (offset == null ? 0 : offset.offset());
            }
            if (lag == 0 || System.nanoTime() > deadline) {
                return lag;
            }
            Thread.sleep(500);
        }
    }
}
