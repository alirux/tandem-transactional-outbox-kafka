package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Each step of LLD-jdbc §5, against a real PostgreSQL. */
class JdbcTransactionsIT extends AbstractPostgresIT {

    private final JdbcTransactions transactions = new JdbcTransactions(TandemInboxTestContainer.dataSource());

    @BeforeEach
    void createTheTables() {
        execute("DROP TABLE IF EXISTS thing",
                "CREATE TABLE thing (v INTEGER NOT NULL)",
                "DROP TABLE IF EXISTS deferred",
                "CREATE TABLE deferred (v INTEGER NOT NULL, CONSTRAINT deferred_unique UNIQUE (v)"
                        + " DEFERRABLE INITIALLY DEFERRED)");
    }

    @Test
    void theWorkCommitsWhenItReturns() throws Exception {
        String result = transactions.call(connection -> {
            insert(connection, "thing", 1);
            return "done";
        });

        assertThat(result).isEqualTo("done");
        assertThat(count("thing")).isEqualTo(1);
    }

    @Test
    void runCommitsToo() throws Exception {
        transactions.run(connection -> insert(connection, "thing", 1));

        assertThat(count("thing")).isEqualTo(1);
    }

    @Test
    void anUncheckedExceptionRollsBackAndIsRethrownUnchanged() {
        IllegalArgumentException boom = new IllegalArgumentException("boom");

        assertThatThrownBy(() -> transactions.run(connection -> {
            insert(connection, "thing", 1);
            throw boom;
        })).isSameAs(boom);
        assertThat(count("thing")).isZero();
    }

    @Test
    void aSqlExceptionRollsBackAndIsRethrownUnchanged() {
        SQLException boom = new SQLException("boom", "XX000");

        assertThatThrownBy(() -> transactions.run(connection -> {
            insert(connection, "thing", 1);
            throw boom;
        })).isSameAs(boom);
        assertThat(count("thing")).isZero();
    }

    @Test
    void rollbackOnlyRollsBackAndThrows() {
        assertThatThrownBy(() -> transactions.run(connection -> {
            insert(connection, "thing", 1);
            transactions.setRollbackOnly();
        })).isInstanceOf(TransactionRolledBackException.class);
        assertThat(count("thing")).isZero();
    }

    @Test
    void aCommitThatFailsIsTheSqlExceptionAndTheCallbacksGetFalse() {
        List<Boolean> outcomes = new ArrayList<>();

        assertThatThrownBy(() -> transactions.run(connection -> {
            transactions.afterCompletion(outcomes::add);
            insert(connection, "deferred", 1);
            insert(connection, "deferred", 1);
        })).isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("23505"));

        assertThat(outcomes).containsExactly(false);
        assertThat(count("deferred")).isZero();
    }

    @Test
    void callbacksGetTrueAfterACommitInRegistrationOrder() throws Exception {
        List<String> seen = new ArrayList<>();

        transactions.run(connection -> {
            transactions.afterCompletion(committed -> seen.add("first " + committed));
            transactions.afterCompletion(committed -> seen.add("second " + committed));
            // The callbacks run after the commit, not while the work runs.
            assertThat(seen).isEmpty();
        });

        assertThat(seen).containsExactly("first true", "second true");
    }

    @Test
    void callbacksGetFalseAfterARollback() {
        List<Boolean> outcomes = new ArrayList<>();

        assertThatThrownBy(() -> transactions.run(connection -> {
            transactions.afterCompletion(outcomes::add);
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(outcomes).containsExactly(false);
    }

    @Test
    void callbacksGetFalseAfterARollbackOnly() {
        List<Boolean> outcomes = new ArrayList<>();

        assertThatThrownBy(() -> transactions.run(connection -> {
            transactions.afterCompletion(outcomes::add);
            transactions.setRollbackOnly();
        })).isInstanceOf(TransactionRolledBackException.class);

        assertThat(outcomes).containsExactly(false);
    }

    @Test
    void aCallbackThatThrowsDoesNotStopTheNext() throws Exception {
        List<Boolean> outcomes = new ArrayList<>();

        transactions.run(connection -> {
            transactions.afterCompletion(committed -> {
                throw new IllegalStateException("callback failed");
            });
            transactions.afterCompletion(outcomes::add);
        });

        assertThat(outcomes).containsExactly(true);
    }

    @Test
    void aTransactionInsideATransactionIsRefused() throws Exception {
        transactions.run(connection -> {
            insert(connection, "thing", 1);
            assertThatThrownBy(() -> transactions.run(inner -> { }))
                    .isInstanceOf(IllegalStateException.class);
        });

        assertThat(count("thing")).isEqualTo(1);
    }

    @Test
    void outsideAUnitOfWorkNothingIsActive() {
        assertThatThrownBy(transactions::requireActive).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> transactions.withConnection(connection -> null))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(transactions::setRollbackOnly).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> transactions.afterCompletion(committed -> { }))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void withConnectionInsideRunsOnTheConnectionOfTheTransaction() throws Exception {
        transactions.run(connection -> {
            Connection same = transactions.withConnection(c -> c);
            assertThat(same).isSameAs(connection);
            transactions.requireActive();
        });
    }

    @Test
    void nothingIsBoundAfterTheUnitOfWorkWhateverHappened() throws Exception {
        transactions.run(connection -> { });
        assertThatThrownBy(transactions::requireActive).isInstanceOf(IllegalStateException.class);

        assertThatThrownBy(() -> transactions.run(connection -> {
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(transactions::requireActive).isInstanceOf(IllegalStateException.class);

        assertThatThrownBy(() -> transactions.run(connection -> transactions.setRollbackOnly()))
                .isInstanceOf(TransactionRolledBackException.class);
        assertThatThrownBy(transactions::requireActive).isInstanceOf(IllegalStateException.class);

        // A new unit of work starts fine afterwards.
        transactions.run(connection -> insert(connection, "thing", 2));
        assertThat(count("thing")).isEqualTo(1);
    }

    private static void insert(Connection connection, String table, int value) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO " + table + " (v) VALUES (" + value + ")");
        }
    }

    private static int count(String table) {
        try (Connection connection = connect();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException("count failed", e);
        }
    }
}
