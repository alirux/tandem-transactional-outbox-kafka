package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static com.codingful.tandem.inbox.admin.Req.get;
import static com.codingful.tandem.inbox.admin.Req.post;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.admin.internal.Problems;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.servlet.ResultActions;

/** {@link AbstractAdminIT} on MySQL, and the names only MySQL refuses (LLD-mysql §3). */
@Tag("integration")
@Tag("mysql")
class MySqlAdminIT extends AbstractAdminIT {

    private static final String OUTSIDE_LATIN1 = "/\u0142\u00f3d\u017a";
    private static final String TRAILING_SPACE = "orders ";

    MySqlAdminIT() {
        super(mysql());
    }

    private static DataSource mysql() {
        var mysql = TandemInboxTestContainer.mysql();
        return new DriverManagerDataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    @Override
    String impatience() {
        return "SET SESSION lock_wait_timeout = 1";
    }

    @Override
    void lockTheSchemaTable(Statement migration) throws SQLException {
        migration.execute("LOCK TABLES tandem_inbox_meta WRITE");
    }

    @Override
    void unlock(Statement migration) throws SQLException {
        migration.execute("UNLOCK TABLES");
    }

    @Test
    void GIVEN_a_name_mysql_cannot_store_WHEN_a_mark_is_read_THEN_the_request_is_refused_naming_the_field() {
        runner().run(AdminWeb.mvc(mvc -> {
            refused("source", mvc.perform(get(API + "/marks/aggregate").param("consumer", consumer)
                    .param("source", OUTSIDE_LATIN1).param("stream", "orders").param("aggregateId", "order-7")));
            refused("stream", mvc.perform(get(API + "/marks/aggregate").param("consumer", consumer)
                    .param("source", "/orders").param("stream", TRAILING_SPACE).param("aggregateId", "order-7")));
        }));
    }

    @Test
    void GIVEN_a_name_mysql_cannot_store_WHEN_an_operation_is_requested_THEN_it_is_refused_and_not_recorded() {
        String skip = """
                {"consumer":"%s","source":"%s","stream":"orders","aggregateId":"order-7","eventId":4,"reason":"r"}"""
                .formatted(consumer, OUTSIDE_LATIN1);
        String dryRun = """
                {"consumer":"%s","source":"/orders","stream":"%s","fromId":2,"reason":"r","dryRun":true}"""
                .formatted(consumer, TRAILING_SPACE);
        String reset = """
                {"consumer":"%s","source":"%s","fromId":2,"reason":"r","acknowledgeConsumerStopped":true}"""
                .formatted(consumer, OUTSIDE_LATIN1);
        runner().run(AdminWeb.mvc(mvc -> {
            refused("source", mvc.perform(post(API + "/marks/skip").contentType(MediaType.APPLICATION_JSON).content(skip)));
            refused("stream",
                    mvc.perform(post(API + "/marks/reset").contentType(MediaType.APPLICATION_JSON).content(dryRun)));
            refused("source",
                    mvc.perform(post(API + "/marks/reset").contentType(MediaType.APPLICATION_JSON).content(reset)));
        }));

        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM tandem_inbox_mark WHERE consumer = ?", Integer.class,
                consumer)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM tandem_inbox_operation WHERE consumer = ?", Integer.class,
                consumer)).isZero();
    }

    private static void refused(String field, ResultActions response) throws Exception {
        response.andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value(Problems.BASE + Problems.INVALID_PARAMETER.slug()))
                .andExpect(jsonPath("$.detail").value(startsWith(field + " ")))
                .andExpect(conformsToTheContract());
    }
}
