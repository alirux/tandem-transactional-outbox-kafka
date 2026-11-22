package com.codingful.tandem.inbox.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static com.codingful.tandem.inbox.admin.Req.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.inbox.admin.internal.AdminExceptionHandler;
import com.codingful.tandem.inbox.admin.internal.AdminPathExceptionResolver;
import com.codingful.tandem.inbox.admin.internal.MarksController;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;

/** When the API is served, and where (LLD-admin §2.3). */
class AutoConfigurationTest {

    private final AdminWeb web = new AdminWeb();

    @Test
    void offByDefault() {
        web.runner().withPropertyValues("tandem.inbox.admin.enabled=")
                .run(context -> assertThat(context).doesNotHaveBean(MarksController.class));
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAdminAutoConfiguration.class))
                .withBean(InboxAdmin.class, () -> web.admin)
                .run(context -> assertThat(context).doesNotHaveBean(MarksController.class));
    }

    @Test
    void onlyTheValueTrueServesIt() {
        for (String off : new String[] {"false", "yes", "on", "1", "enabled"}) {
            web.runner().withPropertyValues("tandem.inbox.admin.enabled=" + off)
                    .run(context -> assertThat(context).as(off).doesNotHaveBean(MarksController.class));
        }
        for (String on : new String[] {"true", "TRUE", " true "}) {
            web.runner().withPropertyValues("tandem.inbox.admin.enabled=" + on)
                    .run(context -> {
                        assertThat(context).as(on).hasSingleBean(MarksController.class);
                        assertThat(context).hasSingleBean(AdminExceptionHandler.class);
                        assertThat(context).hasSingleBean(AdminPathExceptionResolver.class);
                    });
        }
    }

    @Test
    void notServedWithoutAnInboxAdmin() {
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAdminAutoConfiguration.class))
                .withUserConfiguration(AdminWeb.Mvc.class)
                .withPropertyValues("tandem.inbox.admin.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(MarksController.class);
                });
    }

    @Test
    void notServedOutsideAServletWebApplication() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAdminAutoConfiguration.class))
                .withBean(InboxAdmin.class, () -> web.admin)
                .withPropertyValues("tandem.inbox.admin.enabled=true")
                .run(context -> assertThat(context).doesNotHaveBean(MarksController.class));
    }

    @Test
    void theBasePathMovesTheWholeApi() {
        web.runner().withPropertyValues("tandem.inbox.admin.base-path=/ops/inbox")
                .run(AdminWeb.mvc(mvc -> {
                    mvc.perform(get("/ops/inbox/v1/operations").param("consumer", "billing"))
                            .andExpect(status().isOk());
                    mvc.perform(get("/ops/inbox/v1/unknown")).andExpect(status().isNotFound())
                            .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers
                                    .jsonPath("$.type").value("https://tandem.codingful.com/inbox/problems/not-found"));
                    mvc.perform(get("/tandem-inbox/admin/v1/operations").param("consumer", "billing"))
                            .andExpect(status().isNotFound());
                }));
    }

    @Test
    void aMalformedBasePathStopsTheContextNamingTheProperty() {
        for (String bad : new String[] {"ops/inbox", "/ops/inbox/"}) {
            web.runner().withPropertyValues("tandem.inbox.admin.base-path=" + bad)
                    .run(context -> assertThat(context).hasFailed().getFailure()
                            .hasStackTraceContaining("tandem.inbox.admin.base-path"));
        }
    }
}
