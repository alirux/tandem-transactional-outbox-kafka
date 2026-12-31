package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** How the write tells the first event of an aggregate from a duplicate, and what it costs (LLD-mysql §4.1). */
@Tag("integration")
@Tag("mysql")
class MySqlFirstEventIT {

    @BeforeEach
    void emptyTheTables() throws SQLException {
        MySqlTestDatabase.emptyTheTables();
    }

    @ParameterizedTest
    @ValueSource(strings = {"useAffectedRows=false", "useAffectedRows=true", "useServerPrepStmts=true",
        "useServerPrepStmts=true&cachePrepStmts=true", "useServerPrepStmts=true&cachePrepStmts=true&useAffectedRows=true",
        "rewriteBatchedStatements=true"})
    void GIVEN_any_driver_setting_WHEN_events_arrive_THEN_only_one_that_is_not_new_costs_a_read(String driverSettings)
            throws Exception {
        try (Connection connection = MySqlTestDatabase.connect(driverSettings)) {
            connection.setAutoCommit(false);
            JdbcMarkStore store = usedOnce(connection);

            assertThat(readsOf(connection, () -> assertAdvanced(store, 5))).as("the first event").isZero();
            assertThat(readsOf(connection, () -> assertAdvanced(store, 6))).as("a later event").isZero();
            assertThat(readsOf(connection, () -> assertNotAdvanced(store, 6))).as("a duplicate").isEqualTo(1);
            assertThat(readsOf(connection, () -> assertNotAdvanced(store, 4))).as("a late event").isEqualTo(1);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ})
    void GIVEN_a_skipped_event_WHEN_it_arrives_THEN_it_is_not_taken_for_new(int isolation) throws Exception {
        try (Connection connection = MySqlTestDatabase.begin(isolation)) {
            JdbcMarkStore store = usedOnce(connection);
            JdbcMarkAdminStore admin = new JdbcMarkAdminStore(new FixedConnection(connection));
            // The skip creates the row: no event of this aggregate was ever applied.
            admin.skip("billing", event(7).key(), 7, 8, new Audit("test", "a skip"));

            assertNotAdvanced(store, 7);
            assertThat(readsOf(connection, () -> assertAdvanced(store, 6))).as("the first event applied").isZero();
            assertNotAdvanced(store, 7);
            assertAdvanced(store, 8);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {Long.MIN_VALUE, -1, 0, Long.MAX_VALUE})
    void GIVEN_any_id_WHEN_it_is_the_first_event_THEN_the_mark_holds_that_id(long id) throws Exception {
        for (String driverSettings : List.of("useServerPrepStmts=false", "useServerPrepStmts=true&cachePrepStmts=true")) {
            MySqlTestDatabase.emptyTheTables();
            try (Connection connection = MySqlTestDatabase.connect(driverSettings)) {
                connection.setAutoCommit(false);
                JdbcMarkStore store = usedOnce(connection);
                assertAdvanced(store, id);

                Mark mark = store.find("billing", event(id).key()).orElseThrow();
                assertThat(mark.mark()).isEqualTo(id);
                assertThat(mark.recentIds()).containsExactly(id);
                assertNotAdvanced(store, id);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ})
    void GIVEN_a_first_event_in_progress_WHEN_it_rolls_back_THEN_the_consumer_waiting_applies_it(int isolation)
            throws Exception {
        assertOutcomeOfTheConsumerThatWaits(isolation, false, 5, true);
    }

    @ParameterizedTest
    @ValueSource(ints = {Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ})
    void GIVEN_a_first_event_in_progress_WHEN_it_commits_THEN_only_a_higher_id_waiting_is_applied(int isolation)
            throws Exception {
        assertOutcomeOfTheConsumerThatWaits(isolation, true, 5, false);
        assertOutcomeOfTheConsumerThatWaits(isolation, true, 3, false);
        assertOutcomeOfTheConsumerThatWaits(isolation, true, 6, true);
    }

    /** One consumer holds event 5, the first of the aggregate, while another tries {@code id}. */
    private static void assertOutcomeOfTheConsumerThatWaits(int isolation, boolean commit, long id, boolean advanced)
            throws Exception {
        MySqlTestDatabase.emptyTheTables();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Connection first = MySqlTestDatabase.begin(isolation); Connection second = MySqlTestDatabase.begin(isolation)) {
            JdbcMarkStore waiting = new JdbcMarkStore(new FixedConnection(second));
            long waitingId = MySqlTestDatabase.connectionId(second);
            assertAdvanced(new JdbcMarkStore(new FixedConnection(first)), 5);
            Future<Advance> attempt = executor.submit(() -> advance(waiting, id));
            MySqlTestDatabase.awaitBlockedOnALock(waitingId);
            if (commit) {
                first.commit();
            } else {
                first.rollback();
            }
            assertThat(attempt.get(10, TimeUnit.SECONDS).advanced()).as("event %d advances", id).isEqualTo(advanced);
        } finally {
            executor.shutdownNow();
        }
    }

    /** A proxy between the application and the database may not pass the signal on: the token still decides. */
    @Test
    void GIVEN_a_connection_that_loses_the_signal_WHEN_events_arrive_THEN_the_outcomes_are_the_same() throws Exception {
        try (Connection connection = MySqlTestDatabase.connect()) {
            connection.setAutoCommit(false);
            JdbcMarkStore store = usedOnce(withoutGeneratedKeys(connection));

            assertThat(readsOf(connection, () -> assertAdvanced(store, 5))).as("the first event").isEqualTo(1);
            assertNotAdvanced(store, 5);
            assertAdvanced(store, 6);
            assertNotAdvanced(store, 6);
            assertNotAdvanced(store, 4);
        }
    }

    /** The value stays in the session: one left by an earlier statement must not be taken for this write's. */
    @Test
    void GIVEN_a_first_event_just_applied_WHEN_its_duplicate_arrives_on_the_same_connection_THEN_it_is_a_duplicate()
            throws Exception {
        try (Connection connection = MySqlTestDatabase.connect(); Statement statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            JdbcMarkStore store = usedOnce(connection);
            assertAdvanced(store, 5);
            connection.commit();
            statement.executeQuery("SELECT LAST_INSERT_ID(1)").close();

            assertNotAdvanced(store, 5);
        }
    }

    @Test
    void GIVEN_consumers_racing_on_the_first_event_WHEN_all_try_THEN_one_advances() throws Exception {
        int consumers = 4;
        JdbcTransactions transactions = new JdbcTransactions(MySqlTestDatabase.dataSource());
        JdbcMarkStore store = new JdbcMarkStore(transactions);
        ExecutorService executor = Executors.newFixedThreadPool(consumers);
        try {
            for (int round = 0; round < 50; round++) {
                InboxEvent event = InboxEvent.of("/orders", 1, "race-" + round, "orders", null);
                CyclicBarrier together = new CyclicBarrier(consumers);
                List<Future<Advance>> attempts = new ArrayList<>();
                for (int i = 0; i < consumers; i++) {
                    attempts.add(executor.submit(() -> {
                        together.await(10, TimeUnit.SECONDS);
                        return transactions.call(connection -> store.advance("billing", event, 8));
                    }));
                }
                int advanced = 0;
                for (Future<Advance> attempt : attempts) {
                    advanced += attempt.get(30, TimeUnit.SECONDS).advanced() ? 1 : 0;
                }
                assertThat(advanced).as("round %d", round).isEqualTo(1);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /** A store past its schema check, whose reads would count. */
    private static JdbcMarkStore usedOnce(Connection connection) {
        JdbcMarkStore store = new JdbcMarkStore(new FixedConnection(connection));
        store.advance("billing", InboxEvent.of("/orders", 1, "another", "orders", null), 8);
        return store;
    }

    private static void assertAdvanced(JdbcMarkStore store, long id) {
        assertThat(advance(store, id).advanced()).as("event %d advances", id).isTrue();
    }

    private static void assertNotAdvanced(JdbcMarkStore store, long id) {
        assertThat(advance(store, id).advanced()).as("event %d advances", id).isFalse();
    }

    private static Advance advance(JdbcMarkStore store, long id) {
        return store.advance("billing", event(id), 8);
    }

    private static InboxEvent event(long id) {
        return InboxEvent.of("/orders", id, "order-1", "orders", null);
    }

    /** How many {@code SELECT} the session ran during {@code work}, as the server counts them. */
    private static long readsOf(Connection connection, Runnable work) throws SQLException {
        long before = selects(connection);
        work.run();
        return selects(connection) - before;
    }

    private static long selects(Connection connection) throws SQLException {
        // SHOW is not counted as a SELECT.
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SHOW SESSION STATUS LIKE 'Com_select'")) {
            rs.next();
            return rs.getLong(2);
        }
    }

    /** The connection, with statements that never report a generated key. */
    private static Connection withoutGeneratedKeys(Connection connection) {
        return proxy(Connection.class, connection, (method, result) ->
                method.equals("prepareStatement")
                        ? proxy(PreparedStatement.class, (PreparedStatement) result, (name, value) -> {
                            if (name.equals("getGeneratedKeys")) {
                                ((ResultSet) value).afterLast();
                            }
                            return value;
                        })
                        : result);
    }

    @FunctionalInterface
    private interface Change {
        Object of(String method, Object result) throws SQLException;
    }

    private static <T> T proxy(Class<T> type, T target, Change change) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            try {
                return change.of(method.getName(), method.invoke(target, args));
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
    }
}
