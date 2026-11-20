package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.TransactionRolledBackException;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The join with Spring's transaction on PostgreSQL (LLD-spring §2.1): the mark and the effect end together. */
@Tag("integration")
class SpringTransactionsIT {

    private static DataSource dataSource;
    private static JdbcTemplate jdbc;
    private static TransactionTemplate transaction;

    private final String consumer = "consumer-" + UUID.randomUUID();
    private final String aggregate = "aggregate-" + UUID.randomUUID();
    private final SpringTransactions transactions = new SpringTransactions(dataSource);
    private final JdbcMarkStore store = new JdbcMarkStore(transactions);
    private final Inbox inbox = MarkInbox.builder(consumer, store, transactions).build();

    @BeforeAll
    static void infrastructure() {
        dataSource = TandemInboxTestContainer.dataSource();
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE IF NOT EXISTS spring_effect (id BIGSERIAL PRIMARY KEY, aggregate_id VARCHAR)");
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    private InboxEvent event(long id) {
        return InboxEvent.of("/test", id, aggregate, "orders", new Position(0, id));
    }

    private void effect() {
        jdbc.update("INSERT INTO spring_effect (aggregate_id) VALUES (?)", aggregate);
    }

    private int effects() {
        return jdbc.queryForObject("SELECT count(*) FROM spring_effect WHERE aggregate_id = ?", Integer.class, aggregate);
    }

    private int marks() {
        return jdbc.queryForObject("SELECT count(*) FROM tandem_inbox_mark WHERE consumer = ?", Integer.class, consumer);
    }

    @Test
    void theMarkAndTheEffectCommitTogether() {
        Outcome outcome = transaction.execute(status -> inbox.apply(event(1), this::effect));

        assertThat(outcome).isEqualTo(Outcome.APPLIED);
        assertThat(effects()).isEqualTo(1);
        assertThat(marks()).isEqualTo(1);
        Outcome again = transaction.execute(status -> inbox.apply(event(1), this::effect));
        assertThat(again).isEqualTo(Outcome.DUPLICATE);
        assertThat(effects()).isEqualTo(1);
    }

    @Test
    void theMarkAndTheEffectRollBackTogether() {
        assertThatThrownBy(() -> transaction.executeWithoutResult(status -> inbox.apply(event(1), () -> {
            effect();
            throw new IllegalStateException("the handler fails after its write");
        }))).isInstanceOf(IllegalStateException.class);

        assertThat(effects()).isZero();
        assertThat(marks()).isZero();
    }

    @Test
    void aCallerThatSwallowsTheExceptionGetsARollbackAndNoTrace() {
        assertThatThrownBy(() -> transaction.executeWithoutResult(status -> {
            try {
                inbox.apply(event(1), () -> {
                    effect();
                    throw new IllegalStateException("the handler fails after its write");
                });
            } catch (IllegalStateException swallowed) {
                // the caller carries on as if nothing happened
            }
        })).isInstanceOf(TransactionRolledBackException.class);

        assertThat(effects()).isZero();
        assertThat(marks()).isZero();
    }

    @Test
    void aTransactionOnAnotherDataSourceIsRefused() {
        TransactionTemplate elsewhere = new TransactionTemplate(
                new DataSourceTransactionManager(TandemInboxTestContainer.dataSource()));

        assertThatThrownBy(() -> elsewhere.executeWithoutResult(status -> inbox.apply(event(1), this::effect)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not bound to this DataSource");

        assertThat(effects()).isZero();
        assertThat(marks()).isZero();
    }

    @Test
    void theSchemaCheckRunsInTheTransactionAndPasses() {
        transaction.executeWithoutResult(status -> store.checkSchema());
    }
}
