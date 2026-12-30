package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The conditional write under concurrency on MySQL, at the isolation level it is recommended with and at the default
 * one (LLD-mysql §4, §7): each interleaving driven step by step on two connections, then a load.
 */
@Tag("integration")
class MySqlConditionalWriteIT {

    private static final int READ_COMMITTED = Connection.TRANSACTION_READ_COMMITTED;
    private static final int REPEATABLE_READ = Connection.TRANSACTION_REPEATABLE_READ;
    private static final int LOCK_NOT_AVAILABLE = 3572;
    private static final int DEADLOCK = 1213;
    private static final int WINDOW = 8;
    private static final int CLIENTS = 8;
    private static final int AGGREGATES = 10;
    private static final int EVENTS_PER_CLIENT = 250;

    private static final ExecutorService SECOND_CONSUMER = Executors.newSingleThreadExecutor();

    @AfterAll
    static void stopTheSecondConsumer() {
        SECOND_CONSUMER.shutdownNow();
    }

    @BeforeEach
    void emptyTheTables() throws SQLException {
        MySqlTestDatabase.emptyTheTables();
        // No unique constraint on purpose: an effect applied twice must show up, not fail the write.
        MySqlTestDatabase.execute("DROP TABLE IF EXISTS effect", "CREATE TABLE effect"
                + " (seq BIGINT AUTO_INCREMENT PRIMARY KEY, aggregate_id VARCHAR(255) NOT NULL, id BIGINT NOT NULL)");
    }

    @ParameterizedTest
    @ValueSource(ints = {READ_COMMITTED, REPEATABLE_READ})
    void GIVEN_the_first_event_in_progress_WHEN_a_higher_one_arrives_THEN_it_waits_and_advances(int isolation)
            throws Exception {
        try (Connection a = MySqlTestDatabase.begin(isolation); Connection b = MySqlTestDatabase.begin(isolation)) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, 6);
            a.commit();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark("order-1").mark()).isEqualTo(6);
        assertThat(mark("order-1").recentIds()).containsExactly(6L, 5L);
    }

    @ParameterizedTest
    @ValueSource(ints = {READ_COMMITTED, REPEATABLE_READ})
    void GIVEN_an_event_in_progress_WHEN_it_or_a_lower_one_arrives_again_THEN_it_waits_and_is_a_duplicate(int isolation)
            throws Exception {
        for (long again : new long[] {5, 4}) {
            MySqlTestDatabase.emptyTheTables();
            try (Connection a = MySqlTestDatabase.begin(isolation); Connection b = MySqlTestDatabase.begin(isolation)) {
                assertThat(advance(a, 5).advanced()).isTrue();
                Future<Advance> second = whileBlocked(b, again);
                a.commit();

                Advance duplicate = second.get(10, TimeUnit.SECONDS);
                assertThat(duplicate.advanced()).isFalse();
                assertThat(duplicate.found().mark()).isEqualTo(5);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {READ_COMMITTED, REPEATABLE_READ})
    void GIVEN_the_first_event_in_progress_WHEN_it_rolls_back_THEN_the_one_that_waited_is_applied(int isolation)
            throws Exception {
        try (Connection a = MySqlTestDatabase.begin(isolation); Connection b = MySqlTestDatabase.begin(isolation)) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, 4);
            a.rollback();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark("order-1").mark()).isEqualTo(4);
        assertThat(mark("order-1").recentIds()).containsExactly(4L);
    }

    @Test
    void GIVEN_a_duplicate_WHEN_it_is_reported_THEN_its_row_stays_locked() throws Exception {
        try (Connection seed = MySqlTestDatabase.connect()) {
            advance(seed, 9);
        }
        try (Connection a = MySqlTestDatabase.begin(READ_COMMITTED); Connection b = MySqlTestDatabase.connect();
             Statement statement = b.createStatement()) {
            assertThat(advance(a, 5).advanced()).isFalse();

            assertThatThrownBy(() -> statement.executeQuery(
                    "SELECT mark FROM tandem_inbox_mark WHERE aggregate_id = 'order-1' FOR UPDATE NOWAIT"))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getErrorCode()).isEqualTo(LOCK_NOT_AVAILABLE));
        }
    }

    @Test
    void GIVEN_a_skipped_event_above_the_mark_WHEN_it_arrives_THEN_it_is_a_duplicate_and_its_neighbours_are_applied()
            throws Exception {
        try (Connection connection = MySqlTestDatabase.connect()) {
            advance(connection, 9);
            MySqlTestDatabase.execute("UPDATE tandem_inbox_mark SET skipped_ids = '[11, 13]'");

            assertThat(advance(connection, 11).advanced()).isFalse();
            assertThat(advance(connection, 10).advanced()).isTrue();
            assertThat(advance(connection, 12).advanced()).isTrue();
        }
        assertThat(mark("order-1").mark()).isEqualTo(12);
        // 11 is below the mark now, so it no longer counts as skipped.
        assertThat(mark("order-1").skippedIds()).containsExactly(13L);
    }

    /** The first use of the store is the case that a schema check before the write would break. */
    @ParameterizedTest
    @ValueSource(ints = {READ_COMMITTED, REPEATABLE_READ})
    void GIVEN_a_consumer_that_waited_for_another_WHEN_its_handler_reads_THEN_it_sees_the_effects_of_the_other(int isolation)
            throws Exception {
        try (Connection a = MySqlTestDatabase.begin(isolation); Connection b = MySqlTestDatabase.begin(isolation)) {
            assertThat(advance(a, 5).advanced()).isTrue();
            effect(a, "order-1", 5);
            Future<Advance> second = whileBlocked(b, 6);
            a.commit();
            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();

            try (Statement statement = b.createStatement();
                 ResultSet rs = statement.executeQuery("SELECT id FROM effect")) {
                assertThat(rs.next()).as("the effect of event 5 is visible").isTrue();
                assertThat(rs.getLong(1)).isEqualTo(5);
            }
        }
    }

    /** Ids delivered out of order, redelivered and sometimes rolled back; a deadlock is a failed attempt, retried. */
    @ParameterizedTest
    @ValueSource(ints = {READ_COMMITTED, REPEATABLE_READ})
    void GIVEN_many_consumers_on_few_aggregates_WHEN_they_race_THEN_every_effect_is_applied_once_and_in_order(int isolation)
            throws Exception {
        AtomicLong ids = new AtomicLong();
        AtomicLong discarded = new AtomicLong();
        ExecutorService clients = Executors.newFixedThreadPool(CLIENTS);
        try {
            List<Future<Void>> running = new ArrayList<>();
            for (int client = 0; client < CLIENTS; client++) {
                running.add(clients.submit(() -> {
                    consume(isolation, ids, discarded);
                    return null;
                }));
            }
            for (Future<Void> client : running) {
                client.get(1, TimeUnit.MINUTES);
            }
        } finally {
            clients.shutdownNow();
        }

        Map<String, List<Long>> applied = appliedInOrder();
        // The load is not vacuous: every aggregate was hit, and both outcomes occurred.
        assertThat(applied).hasSize(AGGREGATES);
        assertThat(discarded.get()).isPositive();
        for (Map.Entry<String, List<Long>> aggregate : applied.entrySet()) {
            List<Long> effects = aggregate.getValue();
            assertThat(new HashSet<>(effects)).as("no effect twice").hasSameSizeAs(effects);
            assertThat(effects).as("effects in id order").isSorted();

            Mark mark = mark(aggregate.getKey());
            long highest = effects.get(effects.size() - 1);
            assertThat(mark.mark()).as("the mark is the highest id applied").isEqualTo(highest);
            assertThat(mark.position()).as("the position is the last record applied").isEqualTo(new Position(0, highest));
            List<Long> window = new ArrayList<>(effects.subList(Math.max(0, effects.size() - WINDOW), effects.size()));
            Collections.reverse(window);
            assertThat(mark.recentIds()).as("the window is the last ids applied, newest first").isEqualTo(window);
        }
    }

    private static void consume(int isolation, AtomicLong ids, AtomicLong discarded) throws Exception {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try (Connection connection = MySqlTestDatabase.begin(isolation)) {
            JdbcMarkStore store = store(connection);
            for (int i = 0; i < EVENTS_PER_CLIENT; i++) {
                String aggregate = "order-" + random.nextInt(AGGREGATES);
                long id = ids.incrementAndGet();
                Thread.sleep(0, random.nextInt(500_000));
                int deliveries = random.nextInt(10) == 0 ? 2 : 1;
                while (deliveries > 0) {
                    try {
                        if (store.advance("c", event(aggregate, id), WINDOW).advanced()) {
                            effect(connection, aggregate, id);
                        } else {
                            discarded.incrementAndGet();
                        }
                        if (random.nextInt(20) == 0) {
                            connection.rollback();
                        } else {
                            connection.commit();
                        }
                        deliveries--;
                    } catch (MarkStoreException e) {
                        assertThat(e).cause().isInstanceOfSatisfying(SQLException.class,
                                cause -> assertThat(cause.getErrorCode()).isEqualTo(DEADLOCK));
                        connection.rollback();
                    }
                }
            }
        }
    }

    private static Map<String, List<Long>> appliedInOrder() throws SQLException {
        Map<String, List<Long>> applied = new TreeMap<>();
        try (Connection connection = MySqlTestDatabase.connect(); Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT aggregate_id, id FROM effect ORDER BY seq")) {
            while (rs.next()) {
                applied.computeIfAbsent(rs.getString(1), aggregate -> new ArrayList<>()).add(rs.getLong(2));
            }
        }
        return applied;
    }

    private static void effect(Connection connection, String aggregate, long id) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate("INSERT INTO effect (aggregate_id, id) VALUES ('" + aggregate + "', " + id + ")");
        }
    }

    /** Applies the event on the second consumer's thread and returns once its connection waits on a lock. */
    private static Future<Advance> whileBlocked(Connection connection, long id) throws Exception {
        long connectionId = MySqlTestDatabase.connectionId(connection);
        // The statement above took no snapshot: it reads no table.
        Future<Advance> future = SECOND_CONSUMER.submit(() -> advance(connection, id));
        MySqlTestDatabase.awaitBlockedOnALock(connectionId);
        return future;
    }

    private static Advance advance(Connection connection, long id) {
        return store(connection).advance("c", event("order-1", id), WINDOW);
    }

    private static InboxEvent event(String aggregate, long id) {
        return InboxEvent.of("s", id, aggregate, "t", new Position(0, id));
    }

    private static Mark mark(String aggregate) throws SQLException {
        try (Connection connection = MySqlTestDatabase.connect()) {
            return store(connection).find("c", new MarkKey("s", "t", aggregate)).orElseThrow();
        }
    }

    private static JdbcMarkStore store(Connection connection) {
        return new JdbcMarkStore(new FixedConnection(connection), new MySqlEngine());
    }
}
