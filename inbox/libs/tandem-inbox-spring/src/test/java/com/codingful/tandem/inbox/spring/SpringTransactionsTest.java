package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.jdbc.TransactionRolledBackException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Each row of LLD-spring §2.1, on a {@code DataSourceTransactionManager} over a stub {@code DataSource}. */
class SpringTransactionsTest {

    private final StubDataSource dataSource = new StubDataSource();
    private final TransactionTemplate template = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    private final SpringTransactions transactions = new SpringTransactions(dataSource);

    @Test
    void outsideATransactionEveryMethodRefuses() {
        assertThatThrownBy(transactions::requireActive).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(transactions::setRollbackOnly).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> transactions.afterCompletion(committed -> { }))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> transactions.withConnection(connection -> null))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void insideATransactionRequireActiveReturns() {
        template.executeWithoutResult(status -> transactions.requireActive());
    }

    @Test
    void aTransactionMarkedRollbackOnlyRollsBackAndItsCommitThrows() {
        assertThatThrownBy(() -> template.executeWithoutResult(status -> {
            transactions.setRollbackOnly();
            // the work returns normally, as when a caller swallowed the inbox's exception
        })).isInstanceOf(TransactionRolledBackException.class);

        assertThat(dataSource.log()).contains("rollback").doesNotContain("commit");
    }

    @Test
    void settingRollbackOnlyTwiceRegistersOneSynchronization() {
        template.executeWithoutResult(status -> {
            int before = TransactionSynchronizationManager.getSynchronizations().size();
            transactions.setRollbackOnly();
            transactions.setRollbackOnly();
            assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(before + 1);
            status.setRollbackOnly();   // keeps this test's own transaction from throwing
        });
    }

    @Test
    void theCallbackSeesTrueAfterACommitAndFalseAfterARollback() {
        List<Boolean> seen = new ArrayList<>();

        template.executeWithoutResult(status -> transactions.afterCompletion(seen::add));
        assertThatThrownBy(() -> template.executeWithoutResult(status -> {
            transactions.afterCompletion(seen::add);
            throw new IllegalArgumentException("fails");
        })).isInstanceOf(IllegalArgumentException.class);

        assertThat(seen).containsExactly(true, false);
    }

    @Test
    void aCallbackThatThrowsChangesNothing() {
        List<Boolean> seen = new ArrayList<>();

        template.executeWithoutResult(status -> {
            transactions.afterCompletion(committed -> {
                throw new IllegalStateException("callback failed");
            });
            transactions.afterCompletion(seen::add);
        });

        assertThat(seen).containsExactly(true);
        assertThat(dataSource.log()).contains("commit");
    }

    @Test
    void theWorkRunsOnTheConnectionOfTheTransaction() {
        template.executeWithoutResult(status -> {
            try {
                transactions.withConnection(connection -> {
                    assertThat(connection.getAutoCommit()).isFalse();
                    return transactions.withConnection(same -> {
                        assertThat(same).isSameAs(connection);
                        return null;
                    });
                });
            } catch (java.sql.SQLException e) {
                throw new AssertionError(e);
            }
        });
    }

    @Test
    void aConnectionInAutoCommitIsRefusedBecauseTheTransactionBelongsToAnotherDataSource() {
        SpringTransactions other = new SpringTransactions(new StubDataSource());

        template.executeWithoutResult(status -> assertThatThrownBy(() -> other.withConnection(connection -> null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not bound to this DataSource"));
    }

    @Test
    void aTransactionOfAnotherDataSourceIsRefusedAlsoWhenThePoolTurnsAutoCommitOff() {
        StubDataSource unbound = StubDataSource.withAutoCommitOff();
        SpringTransactions other = new SpringTransactions(unbound);

        template.executeWithoutResult(status -> assertThatThrownBy(() -> other.withConnection(connection -> null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not bound to this DataSource"));

        assertThat(unbound.log()).as("no connection was taken from the wrong pool").isEmpty();
    }

    @Test
    void aTransactionOfAnotherDataSourceIsRefusedAlsoWhenThisOneWasReadInItBefore() {
        StubDataSource unbound = new StubDataSource();
        SpringTransactions other = new SpringTransactions(unbound);

        template.executeWithoutResult(status -> {
            DataSourceUtils.releaseConnection(DataSourceUtils.getConnection(unbound), unbound);
            assertThatThrownBy(() -> other.withConnection(connection -> null))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not bound to this DataSource");
        });
    }

    @Test
    void theWorkRunsInItsTransactionWhenThePoolTurnsAutoCommitOff() {
        StubDataSource pool = StubDataSource.withAutoCommitOff();
        SpringTransactions own = new SpringTransactions(pool);

        String result = new TransactionTemplate(new DataSourceTransactionManager(pool)).execute(status -> {
            try {
                return own.withConnection(connection -> "done");
            } catch (java.sql.SQLException e) {
                throw new AssertionError(e);
            }
        });

        assertThat(result).isEqualTo("done");
        assertThat(pool.log()).contains("commit");
    }

    @Test
    void aTransactionAwareProxyOfTheDataSourceIsTheSameDataSource() {
        SpringTransactions proxied = new SpringTransactions(new TransactionAwareDataSourceProxy(dataSource));

        String result = template.execute(status -> {
            try {
                return proxied.withConnection(connection -> "done");
            } catch (java.sql.SQLException e) {
                throw new AssertionError(e);
            }
        });

        assertThat(result).isEqualTo("done");
    }
}
