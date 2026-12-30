package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.Position;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The conditional write and the operations under concurrency, on every database: the interleavings that
 * docs/HLD-data-model.md §2 states, each driven step by step on two connections.
 */
@Tag("integration")
abstract class AbstractConditionalWriteConcurrencyIT {

    static final String AGGREGATE = "order-1";
    static final String CONSUMER = "c";
    static final String SOURCE = "s";
    static final String STREAM = "t";
    static final int WINDOW = 8;
    static final MarkKey KEY = new MarkKey(SOURCE, STREAM, AGGREGATE);
    private static final Audit AUDIT = new Audit("test", "ConditionalWriteConcurrencyIT");

    final InboxDatabase database;
    private final ExecutorService secondConsumer = Executors.newSingleThreadExecutor();

    AbstractConditionalWriteConcurrencyIT(InboxDatabase database) {
        this.database = database;
    }

    @BeforeEach
    void emptyTheTables() throws Exception {
        database.emptyTheTables();
    }

    @AfterEach
    void stopTheSecondConsumer() {
        secondConsumer.shutdownNow();
    }

    @Test
    void aDuplicateLocksTheRowItDidNotChange() throws Exception {
        seed(9);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            Advance duplicate = advance(a, 5);
            assertThat(duplicate.advanced()).isFalse();

            assertThatThrownBy(() -> lockNoWait(b))
                    .isInstanceOfSatisfying(SQLException.class,
                            e -> assertThat(database.isLockNotAvailable(e)).isTrue());
            // The row the store reports is the row the upsert locked.
            assertThat(duplicate.found().mark()).isEqualTo(9);
        }
    }

    @Test
    void onTheFirstEventTheHigherIdWaitsThenAdvancesTheMark() throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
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
        try (Connection a = database.begin(); Connection b = database.begin()) {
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
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 4));
            a.rollback();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark().mark()).isEqualTo(4);
        assertThat(mark().recentIds()).containsExactly(4L);
    }

    @Test
    void theSameRecordOnTwoConsumersIsADuplicateForTheSecond() throws Exception {
        seed(4);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 5));
            a.commit();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isFalse();
        }
    }

    @Test
    void theSameRecordOnTwoConsumersIsAppliedByTheSecondWhenTheFirstRollsBack() throws Exception {
        seed(4);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            Future<Advance> second = whileBlocked(b, () -> advance(b, 5));
            a.rollback();

            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();
            b.commit();
        }
        assertThat(mark().mark()).isEqualTo(5);
    }

    @Test
    void theWindowKeepsTheLastIdsNewestFirst() throws Exception {
        try (Connection connection = database.connect()) {
            for (long id = 1; id <= 12; id++) {
                advance(connection, id, 100 + id);
            }
        }
        assertMark(mark(), 12, List.of(12L, 11L, 10L, 9L, 8L, 7L, 6L, 5L), 0, 112L);
    }

    @Test
    void GIVEN_a_skipped_record_WHEN_it_is_retried_THEN_it_is_a_duplicate_and_the_mark_stays() throws Exception {
        try (Connection connection = database.connect()) {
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
        try (Connection connection = database.connect()) {
            skip(connection, 7);
        }
        assertThat(mark().mark()).isEqualTo(9);
        assertThat(mark().recentIds()).containsExactly(7L, 9L);
    }

    @Test
    void aSkipWaitsForAnAdvanceHoldingTheRowAndAppliesToTheRowItLeft() throws Exception {
        seed(9);
        try (Connection a = database.begin(); Connection b = database.begin()) {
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

    @Test
    void GIVEN_a_skip_in_progress_WHEN_the_same_event_is_applied_THEN_it_waits_and_is_a_duplicate()
            throws Exception {
        assertAnEventBeingSkippedIsADuplicate(AbstractConditionalWriteConcurrencyIT::store);
    }

    void assertAnEventBeingSkippedIsADuplicate(Function<Connection, JdbcMarkStore> stores) throws Exception {
        seed(9);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            skip(a, 10);
            Future<Advance> retried = whileBlocked(b, () -> advance(b, 10, 0, stores));
            a.commit();

            assertThat(retried.get(10, TimeUnit.SECONDS).advanced()).isFalse();
        }
        assertThat(mark().mark()).isEqualTo(9);
        assertThat(mark().skippedIds()).containsExactly(10L);
    }

    @Test
    void GIVEN_an_event_already_skipped_WHEN_it_is_applied_THEN_it_is_a_duplicate_and_the_others_are_applied()
            throws Exception {
        assertASkippedEventIsADuplicate(AbstractConditionalWriteConcurrencyIT::store);
    }

    void assertASkippedEventIsADuplicate(Function<Connection, JdbcMarkStore> stores) throws Exception {
        seed(9);
        try (Connection connection = database.connect()) {
            skip(connection, 11);

            assertThat(advance(connection, 11, 1, stores).advanced()).isFalse();
            assertThat(advance(connection, 10, 2, stores).advanced()).isTrue();
            assertThat(advance(connection, 12, 3, stores).advanced()).isTrue();
        }
    }

    @Test
    void GIVEN_the_first_skip_of_an_aggregate_in_progress_WHEN_a_lower_event_is_applied_THEN_it_waits_and_advances()
            throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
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
    void GIVEN_the_first_skip_of_an_aggregate_in_progress_WHEN_it_rolls_back_THEN_the_waiting_event_is_applied()
            throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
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
    void GIVEN_the_first_event_of_an_aggregate_in_progress_WHEN_a_later_one_is_skipped_THEN_it_waits_and_leaves_its_mark()
            throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 4).advanced()).isTrue();
            Future<Mark> skipped = whileBlocked(b, () -> skip(b, 7));
            a.commit();
            Mark after = skipped.get(10, TimeUnit.SECONDS);
            b.commit();

            assertMark(after, 4, List.of(7L, 4L), 0, 0L);
            assertThat(after.skippedIds()).containsExactly(7L);
        }
        try (Connection connection = database.connect()) {
            assertThat(new JdbcMarkAdminStore(new FixedConnection(connection))
                    .operations(CONSUMER, Long.MAX_VALUE, 10))
                    .singleElement().satisfies(operation -> {
                        assertThat(operation.markBefore()).isEqualTo(database.markBeforeOfASkipThatWaited());
                        assertThat(operation.markAfter()).isEqualTo(4L);
                    });
        }
    }

    @Test
    void GIVEN_the_first_skip_of_an_aggregate_in_progress_WHEN_another_event_is_skipped_THEN_it_waits_and_both_are_kept()
            throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
            skip(a, 7);
            Future<Mark> second = whileBlocked(b, () -> skip(b, 5));
            a.commit();
            assertThat(second.get(10, TimeUnit.SECONDS).skippedIds()).containsExactly(5L, 7L);
            b.commit();
        }
        assertMark(mark(), 0, List.of(5L, 7L), null, null);
        assertThat(mark().skippedIds()).containsExactly(5L, 7L);
    }

    @Test
    void GIVEN_an_event_in_progress_WHEN_the_mark_is_reset_below_it_THEN_the_reset_waits_and_the_event_is_new_again()
            throws Exception {
        seed(9);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 10).advanced()).isTrue();
            Future<Long> reset = whileBlocked(b, () -> reset(b, 9));
            a.commit();
            assertThat(reset.get(10, TimeUnit.SECONDS)).isEqualTo(1);
            b.commit();
            assertThat(advance(a, 10).advanced()).isTrue();
        }
    }

    @Test
    void aResetToBelowEveryRecentIdEmptiesTheWindow() throws Exception {
        try (Connection connection = database.connect()) {
            for (long id = 5; id <= 7; id++) {
                advance(connection, id, 100 + id);
            }
            reset(connection, 2);
        }
        assertMark(mark(), 2, List.of(), null, null);
    }

    @Test
    void aResetTrimsTheWindowAndClearsThePosition() throws Exception {
        try (Connection connection = database.connect()) {
            for (long id = 1; id <= 12; id++) {
                advance(connection, id, 100 + id);
            }
            reset(connection, 8);

            assertMark(mark(), 8, List.of(8L, 7L, 6L, 5L), null, null);
            // The events above the new mark are new again.
            assertThat(advance(connection, 9, 200).advanced()).isTrue();
        }
    }

    /** A statement of the test, which may fail as JDBC does. */
    interface SqlCall<T> {
        T run() throws SQLException;
    }

    /** Starts {@code call} on the second consumer's thread and returns once its connection waits on a lock. */
    <T> Future<T> whileBlocked(Connection connection, SqlCall<T> call) throws Exception {
        long id = database.connectionId(connection);
        Future<T> future = secondConsumer.submit(call::run);
        database.awaitBlockedOnALock(id);
        return future;
    }

    /** Locks the aggregate's row without waiting and returns its mark; fails when it is locked. */
    long lockNoWait(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT mark FROM tandem_inbox_mark"
                     + " WHERE aggregate_id = '" + AGGREGATE + "' FOR UPDATE NOWAIT")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    void seed(long id) throws SQLException {
        try (Connection connection = database.connect()) {
            advance(connection, id);
        }
    }

    Mark mark() throws SQLException {
        try (Connection connection = database.connect()) {
            return find(connection);
        }
    }

    void assertMark(Mark mark, long expected, List<Long> window, Integer partition, Long offset) {
        assertThat(mark.mark()).isEqualTo(expected);
        assertThat(mark.recentIds()).containsExactlyElementsOf(window);
        if (partition == null) {
            assertThat(mark.position()).isNull();
        } else {
            assertThat(mark.position()).isEqualTo(new Position(partition, offset));
        }
    }

    static JdbcMarkStore store(Connection connection) {
        return new JdbcMarkStore(new FixedConnection(connection));
    }

    Advance advance(Connection connection, long id) {
        return advance(connection, id, 0);
    }

    Advance advance(Connection connection, long id, long offset) {
        return advance(connection, id, offset, AbstractConditionalWriteConcurrencyIT::store);
    }

    Advance advance(Connection connection, long id, long offset, Function<Connection, JdbcMarkStore> stores) {
        return stores.apply(connection).advance(CONSUMER,
                InboxEvent.of(SOURCE, id, AGGREGATE, STREAM, new Position(0, offset)), WINDOW);
    }

    Mark find(Connection connection) {
        return new JdbcMarkStore(new FixedConnection(connection)).find(CONSUMER, KEY).orElseThrow();
    }

    Mark skip(Connection connection, long id) {
        return new JdbcMarkAdminStore(new FixedConnection(connection))
                .skip(CONSUMER, KEY, id, WINDOW, AUDIT);
    }

    long reset(Connection connection, long mark) {
        return new JdbcMarkAdminStore(new FixedConnection(connection))
                .reset(MarkSelector.aggregate(CONSUMER, KEY), mark, AUDIT);
    }
}
