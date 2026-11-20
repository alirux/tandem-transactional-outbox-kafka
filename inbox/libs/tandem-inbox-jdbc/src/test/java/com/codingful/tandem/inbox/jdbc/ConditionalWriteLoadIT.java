package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore.Form;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Many consumers on few aggregates, with ids delivered out of order, redelivered and sometimes rolled
 * back: whatever the interleaving, the invariants of the mark hold at the end. Run on both forms of
 * the conditional write (docs/HLD-data-model.md §5).
 */
class ConditionalWriteLoadIT extends AbstractPostgresIT {

    private static final int WINDOW = 8;
    private static final int CLIENTS = 16;
    private static final int AGGREGATES = 10;
    private static final int TRANSACTIONS_PER_CLIENT = 500;

    @BeforeEach
    void createTheEffectTable() {
        // No unique constraint on purpose: an effect applied twice must show up, not fail the write.
        // `seq` grows in the order the effects of one aggregate were written, since each is written
        // under the lock of that aggregate's mark.
        execute("DROP TABLE IF EXISTS effect",
                "CREATE TABLE effect (seq BIGSERIAL PRIMARY KEY, aggregate_id VARCHAR(255) NOT NULL, id BIGINT NOT NULL)");
    }

    @ParameterizedTest
    @EnumSource(Form.class)
    void everyEffectIsAppliedOnceAndInOrder(Form form) throws Exception {
        AtomicLong ids = new AtomicLong();
        AtomicLong discarded = new AtomicLong();
        ExecutorService clients = Executors.newFixedThreadPool(CLIENTS);
        try {
            List<Future<Void>> running = new ArrayList<>();
            for (int client = 0; client < CLIENTS; client++) {
                running.add(clients.submit(() -> {
                    consume(form, ids, discarded);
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
        try (Connection connection = connect()) {
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));
            for (Map.Entry<String, List<Long>> aggregate : applied.entrySet()) {
                List<Long> effects = aggregate.getValue();
                assertThat(new HashSet<>(effects)).as("no effect twice").hasSameSizeAs(effects);
                assertThat(effects).as("effects in id order").isSorted();

                Mark mark = store.find("c", new MarkKey("s", "t", aggregate.getKey())).orElseThrow();
                long highest = effects.get(effects.size() - 1);
                assertThat(mark.mark()).as("the mark is the highest id applied").isEqualTo(highest);
                assertThat(mark.position().offset()).as("the position is the last record applied").isEqualTo(highest);
                assertThat(mark.recentIds()).as("the window is the last ids applied, newest first")
                        .containsExactlyElementsOf(newestFirst(effects));
            }
        }
    }

    /**
     * One consumer: takes the next id, lets other clients overtake it, then runs the transaction of an
     * event (mark, effect, commit). Some transactions roll back after the effect, as a crash before
     * the commit does; some ids are delivered a second time.
     */
    private static void consume(Form form, AtomicLong ids, AtomicLong discarded)
            throws SQLException, InterruptedException {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try (Connection connection = begin();
             PreparedStatement effect = connection.prepareStatement(
                     "INSERT INTO effect (aggregate_id, id) VALUES (?, ?)")) {
            JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection), form);
            for (int i = 0; i < TRANSACTIONS_PER_CLIENT; i++) {
                String aggregate = "order-" + random.nextInt(AGGREGATES);
                long id = ids.incrementAndGet();
                Thread.sleep(0, random.nextInt(500_000));
                int deliveries = random.nextInt(10) == 0 ? 2 : 1;
                for (int delivery = 0; delivery < deliveries; delivery++) {
                    if (store.advance("c", InboxEvent.of("s", id, aggregate, "t", new Position(0, id)), WINDOW)
                            .advanced()) {
                        effect.setString(1, aggregate);
                        effect.setLong(2, id);
                        effect.executeUpdate();
                    } else {
                        discarded.incrementAndGet();
                    }
                    if (random.nextInt(20) == 0) {
                        connection.rollback();
                    } else {
                        connection.commit();
                    }
                }
            }
        }
    }

    /** The ids of the committed effects, per aggregate, in the order they were written. */
    private static Map<String, List<Long>> appliedInOrder() throws SQLException {
        Map<String, List<Long>> applied = new TreeMap<>();
        try (Connection connection = connect();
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
