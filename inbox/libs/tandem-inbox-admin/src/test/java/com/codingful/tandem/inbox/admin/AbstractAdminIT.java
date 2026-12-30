package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static com.codingful.tandem.inbox.admin.Req.get;
import static com.codingful.tandem.inbox.admin.Req.post;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.spring.SpringTransactions;
import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The operations on a real database, through the inbox's own autoconfiguration, the application's transaction
 * manager and the real {@code JdbcMarkAdminStore}; the audit rows written with the operator (LLD-admin §6).
 */
abstract class AbstractAdminIT {

    static final String API = "/tandem-inbox/admin/v1";

    final DataSource dataSource;
    final String consumer = "admin-it-" + UUID.randomUUID();

    AbstractAdminIT(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Makes the connection give up soon on a lock another one holds. */
    abstract String impatience();

    /** Locks the table of the schema's version, as a migration does. */
    abstract void lockTheSchemaTable(Statement migration) throws SQLException;

    /** Ends what {@link #lockTheSchemaTable} began. */
    abstract void unlock(Statement migration) throws SQLException;

    WebApplicationContextRunner runner() {
        return runner(dataSource);
    }

    static WebApplicationContextRunner runner(DataSource dataSource) {
        return new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class,
                        TandemInboxAdminAutoConfiguration.class))
                .withUserConfiguration(AdminWeb.Mvc.class)
                .withBean(DataSource.class, () -> dataSource)
                .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(dataSource))
                .withPropertyValues("tandem.inbox.admin.enabled=true");
    }

    private void apply(long... ids) {
        SpringTransactions transactions = new SpringTransactions(dataSource);
        JdbcMarkStore store = new JdbcMarkStore(transactions);
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        for (long id : ids) {
            tx.executeWithoutResult(s -> store.advance(consumer,
                    InboxEvent.of("/orders", id, "order-7", "orders", new Position(0, id)), 8));
        }
    }

    private String body(String json) {
        return json.replace("$CONSUMER", consumer);
    }

    @Test
    void theOperationsRunOnTheDatabaseAndLeaveTheirAuditTrail() {
        apply(1, 2, 3);
        runner().run(AdminWeb.mvc(mvc -> {
            mvc.perform(get(API + "/marks/aggregate").param("consumer", consumer).param("source", "/orders")
                            .param("stream", "orders").param("aggregateId", "order-7"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.mark").value(3))
                    .andExpect(conformsToTheContract());
            mvc.perform(get(API + "/marks/summary").param("consumer", consumer))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(1))
                    .andExpect(jsonPath("$.writtenLastMinute").value(1))
                    .andExpect(jsonPath("$.streams[0].partitions[0].highestOffset").value(3))
                    .andExpect(jsonPath("$.streams[0].partitions[0].lastWriteAt").exists())
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/skip").contentType(MediaType.APPLICATION_JSON).content(body("""
                            {"consumer":"$CONSUMER","source":"/orders","stream":"orders","aggregateId":"order-7",
                             "eventId":4,"reason":"INC-7 poison"}""")).principal(() -> "alice"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.mark").value(3))
                    .andExpect(jsonPath("$.skippedIds[0]").value(4))
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/reset").contentType(MediaType.APPLICATION_JSON).content(body("""
                            {"consumer":"$CONSUMER","source":"/orders","fromId":2,"reason":"bug 42","dryRun":true}""")))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(1))
                    .andExpect(jsonPath("$.lastWriteAt").exists())
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/reset").contentType(MediaType.APPLICATION_JSON).content(body("""
                            {"consumer":"$CONSUMER","source":"/orders","stream":"orders","fromId":2,"reason":"bug 42",
                             "acknowledgeConsumerStopped":true}""")).principal(() -> "bob"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(1))
                    .andExpect(conformsToTheContract());
            mvc.perform(post(API + "/marks/delete").contentType(MediaType.APPLICATION_JSON).content(body("""
                            {"consumer":"$CONSUMER","reason":"rebuilt","acknowledgeConsumerStopped":true}""")))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.marks").value(1))
                    .andExpect(conformsToTheContract());
            mvc.perform(get(API + "/operations").param("consumer", consumer).param("limit", "2"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].kind").value("DELETE"))
                    .andExpect(jsonPath("$.items[0].operator").value("unauthenticated"))
                    .andExpect(jsonPath("$.items[1].kind").value("RESET"))
                    .andExpect(jsonPath("$.items[1].operator").value("bob"))
                    .andExpect(jsonPath("$.nextCursor").exists())
                    .andExpect(conformsToTheContract());
        }));
        List<Map<String, Object>> rows = new JdbcTemplate(dataSource).queryForList(
                "SELECT kind, operator, reason FROM tandem_inbox_operation WHERE consumer = ? ORDER BY id", consumer);
        assertThat(rows).extracting(row -> row.get("kind") + " " + row.get("operator"))
                .containsExactly("SKIP alice", "RESET bob", "DELETE unauthenticated");
    }

    @Test
    void GIVEN_a_migration_holding_the_schema_table_WHEN_the_first_request_times_out_THEN_the_store_is_unavailable_until_it_ends() {
        DataSource impatient = new DelegatingDataSource(dataSource) {
            @Override
            public Connection getConnection() throws SQLException {
                Connection connection = super.getConnection();
                try (Statement statement = connection.createStatement()) {
                    statement.execute(impatience());
                }
                return connection;
            }
        };
        runner(impatient).run(AdminWeb.mvc(mvc -> {
            try (Connection migration = dataSource.getConnection(); Statement statement = migration.createStatement()) {
                lockTheSchemaTable(statement);

                mvc.perform(get(API + "/operations").param("consumer", consumer))
                        .andExpect(status().isServiceUnavailable())
                        .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/store-unavailable"))
                        .andExpect(conformsToTheContract());
                unlock(statement);
            }
            mvc.perform(get(API + "/operations").param("consumer", consumer))
                    .andExpect(status().isOk());
        }));
    }
}
