package com.codingful.tandem.inbox.admin;

import static com.codingful.tandem.inbox.admin.OpenApiConformance.conformsToTheContract;
import static com.codingful.tandem.inbox.admin.Req.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** {@link AbstractAdminIT} on PostgreSQL. */
@Tag("integration")
class AdminIT extends AbstractAdminIT {

    AdminIT() {
        super(TandemInboxTestContainer.dataSource());
    }

    @Override
    String impatience() {
        return "SET lock_timeout = '200ms'";
    }

    @Override
    void lockTheSchemaTable(Statement migration) throws SQLException {
        migration.getConnection().setAutoCommit(false);
        migration.execute("LOCK TABLE tandem_inbox_meta IN ACCESS EXCLUSIVE MODE");
    }

    @Override
    void unlock(Statement migration) throws SQLException {
        migration.getConnection().rollback();
    }

    @Test
    void aDatabaseThatCannotBeReachedIsAStoreUnavailableProblem() {
        DriverManagerDataSource down =
                new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/none", "x", "y");
        runner(down)
                .run(AdminWeb.mvc(mvc -> mvc.perform(get(API + "/operations").param("consumer", consumer))
                        .andExpect(status().isServiceUnavailable())
                        .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/store-unavailable"))
                        .andExpect(conformsToTheContract())));
    }
}
