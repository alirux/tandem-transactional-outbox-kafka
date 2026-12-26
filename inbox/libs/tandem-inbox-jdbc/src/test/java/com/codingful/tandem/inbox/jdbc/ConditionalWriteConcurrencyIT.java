package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkStoreException;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The conditional write of the mark under concurrency, against a real PostgreSQL: the interleavings
 * that docs/HLD-data-model.md §2 states, each driven step by step on two connections.
 */
class ConditionalWriteConcurrencyIT extends AbstractPostgresIT {

    private static final String AGGREGATE = "order-1";
    private static final String LOCK_NOT_AVAILABLE = "55P03";
    private static final String SERIALIZATION_FAILURE = "40001";
    private static final String CONSUMER = "c";
    private static final String SOURCE = "s";
    private static final String STREAM = "t";
    private static final int WINDOW = 8;
    private static final MarkKey KEY = new MarkKey(SOURCE, STREAM, AGGREGATE);
    private static final Audit AUDIT = new Audit("test", "ConditionalWriteConcurrencyIT");

    // The statements below are the counterexamples, kept as SQL; the skip and the reset go through
    // JdbcMarkAdminStore. They bind consumer 'c', source 's' and stream 't'.
    private static final String BARE_UPDATE = """
            UPDATE tandem_inbox_mark SET mark = ?
             WHERE consumer = 'c' AND source = 's' AND stream = 't' AND aggregate_id = ? AND mark < ?""";

    private static final String INSERT_OR_NOTHING = """
            INSERT INTO tandem_inbox_mark
              (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
            VALUES ('c', 's', 't', ?, ?, ARRAY[?]::bigint[], 0, 0, now())
            ON CONFLICT DO NOTHING""";

    private static final ExecutorService SECOND_CONSUMER = Executors.newSingleThreadExecutor();

    @AfterAll
    static void stopTheSecondConsumer() {
        SECOND_CONSUMER.shutdownNow();
    }

    @Test
    void aDuplicateLocksTheRowItDidNotChange() throws Exception {
        seed(9);
        try (Connection a = begin(); Connection b = begin()) {
            Advance duplicate = advance(a, 5);
            assertThat(duplicate.advanced()).isFalse();

            assertThatThrownBy(() -> lockNoWait(b))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(LOCK_NOT_AVAILABLE));
            // The row the store reports is the row the upsert locked.
            assertThat(duplicate.found().mark()).isEqualTo(9);
        }
    }

    @Test
    void aBareUpdateThatMatchesNoRowLocksNothing() throws Exception {
        seed(9);
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(bareUpdate(a, 5)).isFalse();

            assertThat(lockNoWait(b)).isEqualTo(9);
        }
    }

    @Test
    void onTheFirstEventTheHigherIdWaitsThenAdvancesTheMark() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 6));
            a.commit();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark().mark()).isEqualTo(6);
        assertThat(mark().recentIds()).containsExactly(6L, 5L);
    }

    @Test
    void onTheFirstEventTheLowerIdWaitsThenIsADuplicate() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 4));
            a.commit();

            Advance duplicate = second.get(10, TimeUnit.SECONDS);
            assertThat(duplicate.advanced()).isFalse();
            assertThat(duplicate.found().mark()).isEqualTo(5);
        }
    }

    @Test
    void onTheFirstEventTheWaiterInsertsItsOwnRowWhenTheFirstRollsBack() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 4));
            a.rollback();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark().mark()).isEqualTo(4);
        assertThat(mark().recentIds()).containsExactly(4L);
    }

    /** Why the conditional write is not an update followed by an insert: id 6 is lost above mark 5. */
    @Test
    void anUpdateFollowedByAnInsertReadsAHigherIdAsADuplicate() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            assertThat(bareUpdate(b, 6)).isFalse();
            Future<Boolean> insert = whileBlocked(b, () -> insertOrNothing(b, 6));
            a.commit();

            assertThat(insert.get(10, TimeUnit.SECONDS)).isFalse();
            // Both statements changed nothing, yet 6 is above the committed mark: only a second
            // update applies it.
            assertThat(find(b).mark()).isEqualTo(5);
            assertThat(bareUpdate(b, 6)).isTrue();
        }
    }

    @Test
    void theSameRecordOnTwoConsumersIsADuplicateForTheSecond() throws Exception {
        seed(4);
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 5));
            a.commit();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isFalse();
        }
    }

    @Test
    void theSameRecordOnTwoConsumersIsAppliedByTheSecondWhenTheFirstRollsBack() throws Exception {
        seed(4);
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 5));
            a.rollback();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark().mark()).isEqualTo(5);
    }

    @ParameterizedTest
    @ValueSource(ints = {Connection.TRANSACTION_REPEATABLE_READ, Connection.TRANSACTION_SERIALIZABLE})
    void aboveReadCommittedTheLoserOnAnExistingRowGetsASerializationFailure(int isolation) throws Exception {
        seed(4);
        assertTheLoserFailsToSerialize(isolation, 5, 5);
        assertThat(mark().mark()).isEqualTo(5);
    }

    @ParameterizedTest
    @ValueSource(ints = {Connection.TRANSACTION_REPEATABLE_READ, Connection.TRANSACTION_SERIALIZABLE})
    void aboveReadCommittedTheLoserOnTheFirstEventGetsASerializationFailure(int isolation) throws Exception {
        assertTheLoserFailsToSerialize(isolation, 5, 6);
        assertThat(mark().mark()).isEqualTo(5);
    }

    @Test
    void theWindowKeepsTheLastIdsNewestFirst() throws Exception {
        try (Connection connection = connect()) {
            for (long id = 1; id <= 12; id++) {
                advance(connection, id, 100 + id);
            }
        }
        assertMark(mark(), 12, List.of(12L, 11L, 10L, 9L, 8L, 7L, 6L, 5L), 0, 112L);
    }

    @Test
    void GIVEN_a_skipped_record_WHEN_it_is_retried_THEN_it_is_a_duplicate_and_the_mark_stays() throws Exception {
        try (Connection connection = connect()) {
            for (long id = 1; id <= 12; id++) {
                advance(connection, id, 100 + id);
            }
            skip(connection, 15);

            // The window and the skipped ids take the id; the mark and the position stay on the last applied record.
            assertThat(mark().skippedIds()).containsExactly(15L);
            assertMark(mark(), 12, List.of(15L, 12L, 11L, 10L, 9L, 8L, 7L, 6L), 0, 112L);
            assertThat(advance(connection, 15, 113).advanced()).isFalse();
        }
    }

    @Test
    void aSkipBelowTheMarkEntersTheWindowAndLeavesTheMark() throws Exception {
        seed(9);
        try (Connection connection = connect()) {
            skip(connection, 7);
        }
        assertThat(mark().mark()).isEqualTo(9);
        assertThat(mark().recentIds()).containsExactly(7L, 9L);
    }

    @Test
    void aSkipWaitsForAnAdvanceHoldingTheRowAndAppliesToTheRowItLeft() throws Exception {
        seed(9);
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 10).advanced()).isTrue();
            Future<Mark> skipped = whileBlocked(b, () -> skip(b, 10));
            a.commit();
            Mark after = skipped.get(10, TimeUnit.SECONDS);
            b.commit();

            // The skip saw the committed advance: id 10 is already in the window and is not repeated.
            assertMark(after, 10, List.of(10L, 9L), 0, 0L);
        }
        assertMark(mark(), 10, List.of(10L, 9L), 0, 0L);
    }

    @ParameterizedTest
    @EnumSource(JdbcMarkStore.Form.class)
    void GIVEN_a_skip_in_progress_WHEN_the_same_event_is_applied_THEN_it_waits_and_is_a_duplicate(
            JdbcMarkStore.Form form) throws Exception {
        seed(9);
        try (Connection a = begin(); Connection b = begin()) {
            skip(a, 10);
            Future<Advance> retried = whileBlocked(b, () -> advance(b, 10, 0, form));
            a.commit();

            assertThat(retried.get(10, TimeUnit.SECONDS).advanced()).isFalse();
        }
        assertThat(mark().mark()).isEqualTo(9);
        assertThat(mark().skippedIds()).containsExactly(10L);
    }

    @ParameterizedTest
    @EnumSource(JdbcMarkStore.Form.class)
    void GIVEN_an_event_already_skipped_WHEN_it_is_applied_THEN_it_is_a_duplicate_and_the_others_are_applied(
            JdbcMarkStore.Form form) throws Exception {
        seed(9);
        try (Connection connection = connect()) {
            skip(connection, 11);

            assertThat(advance(connection, 11, 1, form).advanced()).isFalse();
            assertThat(advance(connection, 10, 2, form).advanced()).isTrue();
            assertThat(advance(connection, 12, 3, form).advanced()).isTrue();
        }
    }

    @Test
    void GIVEN_the_first_skip_of_an_aggregate_in_progress_WHEN_a_lower_event_is_applied_THEN_it_waits_and_advances() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            skip(a, 5);
            Future<Advance> lower = whileBlocked(b, () -> advance(b, 4));
            a.commit();

            assertThat(lower.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertMark(mark(), 4, List.of(4L, 5L), 0, 0L);
        assertThat(mark().skippedIds()).containsExactly(5L);
    }

    @Test
    void GIVEN_the_first_skip_of_an_aggregate_in_progress_WHEN_it_rolls_back_THEN_the_waiting_event_is_applied() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            skip(a, 5);
            Future<Advance> same = whileBlocked(b, () -> advance(b, 5));
            a.rollback();

            assertThat(same.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertMark(mark(), 5, List.of(5L), 0, 0L);
        assertThat(mark().skippedIds()).isEmpty();
    }

    @Test
    void GIVEN_the_first_event_of_an_aggregate_in_progress_WHEN_a_later_one_is_skipped_THEN_it_waits_and_leaves_its_mark() throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            assertThat(advance(a, 4).advanced()).isTrue();
            Future<Mark> skipped = whileBlocked(b, () -> skip(b, 7));
            a.commit();
            Mark after = skipped.get(10, TimeUnit.SECONDS);
            b.commit();

            assertMark(after, 4, List.of(7L, 4L), 0, 0L);
            assertThat(after.skippedIds()).containsExactly(7L);
        }
        // The skip found no row to lock before it waited: no mark before, the event's mark after.
        try (Connection connection = connect()) {
            assertThat(new JdbcMarkAdminStore(new FixedConnection(connection)).operations(CONSUMER, Long.MAX_VALUE, 10))
                    .singleElement().satisfies(operation -> {
                        assertThat(operation.markBefore()).isNull();
                        assertThat(operation.markAfter()).isEqualTo(4L);
                    });
        }
    }

    @Test
    void aResetToBelowEveryRecentIdEmptiesTheWindow() throws Exception {
        try (Connection connection = connect()) {
            for (long id = 5; id <= 7; id++) {
                advance(connection, id, 100 + id);
            }
            reset(connection, 2);
        }
        assertMark(mark(), 2, List.of(), null, null);
    }

    @Test
    void aResetTrimsTheWindowAndClearsThePosition() throws Exception {
        try (Connection connection = connect()) {
            for (long id = 1; id <= 12; id++) {
                advance(connection, id, 100 + id);
            }
            reset(connection, 8);

            assertMark(mark(), 8, List.of(8L, 7L, 6L, 5L), null, null);
            // The events above the new mark are new again.
            assertThat(advance(connection, 9, 200).advanced()).isTrue();
        }
    }

    /**
     * The first consumer writes {@code firstId} at {@code READ COMMITTED}; the second, at
     * {@code isolation} and with its snapshot already taken, writes {@code secondId}, waits for the
     * first to commit and must then fail with a serialization failure.
     */
    private static void assertTheLoserFailsToSerialize(int isolation, long firstId, long secondId)
            throws Exception {
        try (Connection a = begin(); Connection b = begin()) {
            b.setTransactionIsolation(isolation);
            // Takes the snapshot of b; the row may not exist yet.
            new JdbcMarkStore(new FixedConnection(b)).find(CONSUMER, KEY);
            assertThat(advance(a, firstId).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, secondId));
            a.commit();

            assertThatThrownBy(() -> second.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(MarkStoreException.class)
                    .cause()
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(e.getSQLState()).isEqualTo(SERIALIZATION_FAILURE));
        }
    }

    /** A statement of the test, which may fail as JDBC does. */
    private interface SqlCall<T> {
        T run() throws SQLException;
    }

    /** Starts {@code call} on the second consumer's thread and returns once its backend waits on a lock. */
    private static <T> Future<T> whileBlocked(Connection connection, SqlCall<T> call) throws Exception {
        int pid = backendPid(connection);
        Future<T> future = SECOND_CONSUMER.submit(call::run);
        awaitBlockedOnALock(pid);
        return future;
    }

    /** Locks the aggregate's row without waiting and returns its mark; fails when it is locked. */
    private static long lockNoWait(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT mark FROM tandem_inbox_mark"
                     + " WHERE aggregate_id = '" + AGGREGATE + "' FOR UPDATE NOWAIT")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void seed(long id) throws SQLException {
        try (Connection connection = connect()) {
            advance(connection, id);
        }
    }

    private static Mark mark() throws SQLException {
        try (Connection connection = connect()) {
            return find(connection);
        }
    }

    private static void assertMark(Mark mark, long expected, List<Long> window, Integer partition, Long offset) {
        assertThat(mark.mark()).isEqualTo(expected);
        assertThat(mark.recentIds()).containsExactlyElementsOf(window);
        if (partition == null) {
            assertThat(mark.position()).isNull();
        } else {
            assertThat(mark.position()).isEqualTo(new Position(partition, offset));
        }
    }

    private static Advance advance(Connection connection, long id) {
        return advance(connection, id, 0);
    }

    private static Advance advance(Connection connection, long id, long offset) {
        return advance(connection, id, offset, JdbcMarkStore.Form.PLAIN);
    }

    private static Advance advance(Connection connection, long id, long offset, JdbcMarkStore.Form form) {
        return new JdbcMarkStore(new FixedConnection(connection), form).advance(CONSUMER,
                InboxEvent.of(SOURCE, id, AGGREGATE, STREAM, new Position(0, offset)), WINDOW);
    }

    private static Mark find(Connection connection) {
        return new JdbcMarkStore(new FixedConnection(connection)).find(CONSUMER, KEY).orElseThrow();
    }

    /** True when the bare update changed the row. */
    private static boolean bareUpdate(Connection connection, long id) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(BARE_UPDATE)) {
            statement.setLong(1, id);
            statement.setString(2, AGGREGATE);
            statement.setLong(3, id);
            return statement.executeUpdate() == 1;
        }
    }

    /** True when the insert added the row; false when it met a conflict and did nothing. */
    private static boolean insertOrNothing(Connection connection, long id) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_OR_NOTHING)) {
            statement.setString(1, AGGREGATE);
            statement.setLong(2, id);
            statement.setLong(3, id);
            return statement.executeUpdate() == 1;
        }
    }

    private static Mark skip(Connection connection, long id) {
        return new JdbcMarkAdminStore(new FixedConnection(connection)).skip(CONSUMER, KEY, id, WINDOW, AUDIT);
    }

    private static void reset(Connection connection, long mark) {
        new JdbcMarkAdminStore(new FixedConnection(connection)).reset(MarkSelector.aggregate(CONSUMER, KEY), mark, AUDIT);
    }
}
