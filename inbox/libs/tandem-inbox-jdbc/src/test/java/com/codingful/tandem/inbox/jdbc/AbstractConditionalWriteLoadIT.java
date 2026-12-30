package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Many consumers on few aggregates, on every database, with ids delivered out of order, redelivered and sometimes
 * rolled back: whatever the interleaving, the invariants of the mark hold at the end.
 */
@Tag("integration")
abstract class AbstractConditionalWriteLoadIT {

    private static final int WINDOW = 8;
    private static final int CLIENTS = 16;
    private static final int AGGREGATES = 10;
    private static final int TRANSACTIONS_PER_CLIENT = 500;
    private static final Audit AUDIT = new Audit("test", "ConditionalWriteLoadIT");

    final InboxDatabase database;

    AbstractConditionalWriteLoadIT(InboxDatabase database) {
        this.database = database;
    }

    @BeforeEach
    void prepareTheTables() throws Exception {
        database.emptyTheTables();
        // No unique constraint on purpose: an effect applied twice must show up, not fail the write.
        // `seq` grows in the order the effects of one aggregate were written, since each is written
        // under the lock of that aggregate's mark.
        database.createTheEffectTable();
    }

    @Test
    void everyEffectIsAppliedOnceAndInOrder() throws Exception {
        assertEveryEffectIsAppliedOnceAndInOrder(AbstractConditionalWriteLoadIT::store);
    }

    void assertEveryEffectIsAppliedOnceAndInOrder(Function<Connection, JdbcMarkStore> stores) throws Exception {
        Map<String, List<Long>> applied = run(stores, null);
        try (Connection connection = database.connect()) {
            JdbcMarkStore store = stores.apply(connection);
            for (Map.Entry<String, List<Long>> aggregate : applied.entrySet()) {
                List<Long> effects = aggregate.getValue();
                Mark mark = store.find("c", new MarkKey("s", "t", aggregate.getKey())).orElseThrow();
                long highest = effects.get(effects.size() - 1);
                assertThat(mark.mark()).as("the mark is the highest id applied").isEqualTo(highest);
                assertThat(mark.position().offset()).as("the position is the last record applied").isEqualTo(highest);
                assertThat(mark.recentIds()).as("the window is the last ids applied, newest first")
                        .containsExactlyElementsOf(newestFirst(effects));
            }
        }
    }

    /** One event in ten is skipped by an operator, then delivered. */
    @Test
    void GIVEN_operators_that_skip_events_WHEN_they_are_delivered_THEN_no_skipped_one_is_applied() throws Exception {
        Set<Long> skipped = ConcurrentHashMap.newKeySet();
        Map<String, List<Long>> applied = run(AbstractConditionalWriteLoadIT::store, skipped);
        assertThat(skipped).isNotEmpty();
        assertThat(applied.values()).allSatisfy(effects -> assertThat(effects).doesNotContainAnyElementsOf(skipped));
        try (Connection connection = database.connect()) {
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));
            applied.forEach((aggregate, effects) -> assertThat(
                    store.find("c", new MarkKey("s", "t", aggregate)).orElseThrow().mark())
                    .as("a skip never moves the mark").isEqualTo(effects.get(effects.size() - 1)));
        }
    }

    /**
     * Runs the load and returns the effects of each aggregate, in the order they were written.
     *
     * @param stores  the store of a connection
     * @param skipped where the ids skipped are added; {@code null} to skip none
     */
    private Map<String, List<Long>> run(Function<Connection, JdbcMarkStore> stores, Set<Long> skipped)
            throws Exception {
        AtomicLong ids = new AtomicLong();
        AtomicLong discarded = new AtomicLong();
        ExecutorService clients = Executors.newFixedThreadPool(CLIENTS);
        try {
            List<Future<Void>> running = new ArrayList<>();
            for (int client = 0; client < CLIENTS; client++) {
                running.add(clients.submit(() -> {
                    consume(stores, ids, discarded, skipped);
                    return null;
                }));
            }
            for (Future<Void> client : running) {
                client.get(2, TimeUnit.MINUTES);
            }
        } finally {
            clients.shutdownNow();
        }

        Map<String, List<Long>> applied = appliedInOrder();
        // The load is not vacuous: every aggregate was hit, and both outcomes occurred.
        assertThat(applied).hasSize(AGGREGATES);
        assertThat(discarded.get()).isPositive();
        for (List<Long> effects : applied.values()) {
            assertThat(new HashSet<>(effects)).as("no effect twice").hasSameSizeAs(effects);
            assertThat(effects).as("effects in id order").isSorted();
        }
        return applied;
    }

    /**
     * One consumer: takes the next id, lets other clients overtake it, then runs the transaction of an
     * event (mark, effect, commit). Some transactions roll back after the effect, as a crash before
     * the commit does; some ids are delivered a second time.
     */
    private void consume(Function<Connection, JdbcMarkStore> stores, AtomicLong ids, AtomicLong discarded,
            Set<Long> skipped) throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try (Connection connection = database.begin();
             PreparedStatement effect = connection.prepareStatement(
                     "INSERT INTO effect (aggregate_id, id) VALUES (?, ?)")) {
            JdbcMarkStore store = stores.apply(connection);
            JdbcMarkAdminStore admin = new JdbcMarkAdminStore(new FixedConnection(connection));
            for (int i = 0; i < TRANSACTIONS_PER_CLIENT; i++) {
                String aggregate = "order-" + random.nextInt(AGGREGATES);
                long id = ids.incrementAndGet();
                Thread.sleep(0, random.nextInt(500_000));
                if (skipped != null && random.nextInt(10) == 0) {
                    transaction(connection, () -> admin.skip("c", new MarkKey("s", "t", aggregate), id, WINDOW, AUDIT));
                    connection.commit();
                    skipped.add(id);
                }
                int deliveries = random.nextInt(10) == 0 ? 2 : 1;
                for (int delivery = 0; delivery < deliveries; delivery++) {
                    transaction(connection, () -> {
                        if (store.advance("c", InboxEvent.of("s", id, aggregate, "t", new Position(0, id)), WINDOW)
                                .advanced()) {
                            effect.setString(1, aggregate);
                            effect.setLong(2, id);
                            effect.executeUpdate();
                        } else {
                            discarded.incrementAndGet();
                        }
                        return null;
                    });
                    if (random.nextInt(20) == 0) {
                        connection.rollback();
                    } else {
                        connection.commit();
                    }
                }
            }
        }
    }

    /** Runs the work until it is not the victim of a deadlock, which is a failed attempt like any other. */
    private void transaction(Connection connection, Callable<?> work) throws Exception {
        while (true) {
            try {
                work.call();
                return;
            } catch (MarkStoreException e) {
                if (!(e.getCause() instanceof SQLException cause) || !database.isDeadlock(cause)) {
                    throw e;
                }
                connection.rollback();
            }
        }
    }

    private static JdbcMarkStore store(Connection connection) {
        return new JdbcMarkStore(new FixedConnection(connection));
    }

    /** The ids of the committed effects, per aggregate, in the order they were written. */
    private Map<String, List<Long>> appliedInOrder() throws SQLException {
        Map<String, List<Long>> applied = new TreeMap<>();
        try (Connection connection = database.connect();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT aggregate_id, id FROM effect ORDER BY seq")) {
            while (rs.next()) {
                applied.computeIfAbsent(rs.getString(1), aggregate -> new ArrayList<>()).add(rs.getLong(2));
            }
        }
        return applied;
    }

    private static List<Long> newestFirst(List<Long> effects) {
        List<Long> window = new ArrayList<>();
        for (int i = effects.size() - 1; i >= 0 && window.size() < WINDOW; i--) {
            window.add(effects.get(i));
        }
        return window;
    }
}
