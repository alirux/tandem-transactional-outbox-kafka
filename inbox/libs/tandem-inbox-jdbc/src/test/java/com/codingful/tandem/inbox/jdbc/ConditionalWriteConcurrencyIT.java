package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.MarkStoreException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link AbstractConditionalWriteConcurrencyIT} on PostgreSQL, with what only PostgreSQL does: the guarded form, the
 * serialization failures, and the counterexamples of docs/HLD-data-model.md §2.
 */
class ConditionalWriteConcurrencyIT extends AbstractConditionalWriteConcurrencyIT {

    private static final String SERIALIZATION_FAILURE = "40001";

    // The statements below are the counterexamples, kept as SQL. They bind consumer 'c', source 's' and stream 't'.
    private static final String BARE_UPDATE = """
            UPDATE tandem_inbox_mark SET mark = ?
             WHERE consumer = 'c' AND source = 's' AND stream = 't' AND aggregate_id = ? AND mark < ?""";

    private static final String INSERT_OR_NOTHING = """
            INSERT INTO tandem_inbox_mark
              (consumer, source, stream, aggregate_id, mark, recent_ids, last_partition, last_offset, updated_at)
            VALUES ('c', 's', 't', ?, ?, ARRAY[?]::bigint[], 0, 0, now())
            ON CONFLICT DO NOTHING""";

    ConditionalWriteConcurrencyIT() {
        super(new PostgresDatabase());
    }

    @Test
    void GIVEN_the_guarded_form_WHEN_an_event_is_being_skipped_or_was_skipped_THEN_it_is_a_duplicate()
            throws Exception {
        Function<Connection, JdbcMarkStore> guarded =
                connection -> new JdbcMarkStore(new FixedConnection(connection), JdbcMarkStore.Form.GUARDED);
        assertAnEventBeingSkippedIsADuplicate(guarded);
        database.emptyTheTables();
        assertASkippedEventIsADuplicate(guarded);
    }

    @Test
    void aBareUpdateThatMatchesNoRowLocksNothing() throws Exception {
        seed(9);
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(bareUpdate(a, 5)).isFalse();

            assertThat(lockNoWait(b)).isEqualTo(9);
        }
    }

    /** Why the conditional write is not an update followed by an insert: id 6 is lost above mark 5. */
    @Test
    void anUpdateFollowedByAnInsertReadsAHigherIdAsADuplicate() throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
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

    /**
     * The first consumer writes {@code firstId} at {@code READ COMMITTED}; the second, at
     * {@code isolation} and with its snapshot already taken, writes {@code secondId}, waits for the
     * first to commit and must then fail with a serialization failure.
     */
    private void assertTheLoserFailsToSerialize(int isolation, long firstId, long secondId)
            throws Exception {
        try (Connection a = database.begin(); Connection b = database.begin()) {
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
}
