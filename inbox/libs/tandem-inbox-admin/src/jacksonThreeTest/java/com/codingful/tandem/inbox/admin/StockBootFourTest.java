package com.codingful.tandem.inbox.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.admin.internal.AdminTransactions;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkAdmin;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * Each operation served on a stock Spring Boot 4 classpath: Jackson 3 and no Jackson 2 databind, the classpath
 * on which a databind type in a signature stopped Tandem's Admin API (LLD-admin §2.1).
 */
class StockBootFourTest {

    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final InMemoryMarkStore store = new InMemoryMarkStore(transactions);
    private final InboxAdmin admin = MarkAdmin.builder(store, transactions).build();

    @Configuration(proxyBeanMethods = false)
    @EnableWebMvc
    static class Mvc {
    }

    record Transactions(InMemoryTransactions transactions) implements AdminTransactions {
        @Override
        public <T> T read(Supplier<T> work) {
            return transactions.call(work);
        }

        @Override
        public <T> T write(Supplier<T> work) {
            return transactions.call(work);
        }
    }

    @Test
    void theClasspathHasJacksonThreeAndNoJacksonTwoDatabind() {
        assertThatThrownBy(() -> Class.forName("com.fasterxml.jackson.databind.ObjectMapper"))
                .isInstanceOf(ClassNotFoundException.class);
        assertThat(org.springframework.util.ClassUtils.isPresent("tools.jackson.databind.ObjectMapper", null)).isTrue();
    }

    @Test
    void everyOperationIsServed() {
        transactions.run(() -> store.advance("billing",
                InboxEvent.of("/orders", 4, "order-7", "orders", new Position(1, 40)), 8));
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAdminAutoConfiguration.class))
                .withUserConfiguration(Mvc.class)
                .withBean(InboxAdmin.class, () -> admin)
                .withBean(AdminTransactions.class, () -> new Transactions(transactions))
                .withPropertyValues("tandem.inbox.admin.enabled=true")
                .run(context -> {
                    MockMvc mvc = MockMvcBuilders.webAppContextSetup(
                            (WebApplicationContext) context.getSourceApplicationContext()).build();
                    String base = "/tandem-inbox/admin/v1";
                    assertThat(get(mvc, base + "/marks/aggregate?consumer=billing&source=/orders&stream=orders"
                            + "&aggregateId=order-7")).startsWith("200 ").contains("\"mark\":4")
                            .contains("\"updatedAt\":\"").contains("\"position\":{\"partition\":1,\"offset\":40}");
                    assertThat(get(mvc, base + "/marks/summary?consumer=billing")).startsWith("200 ")
                            .contains("\"marks\":1")
                            .contains("\"partitions\":[{\"partition\":1,\"highestOffset\":40,\"lastWriteAt\":\"");
                    assertThat(post(mvc, base + "/marks/skip", "{\"consumer\":\"billing\",\"source\":\"/orders\","
                            + "\"stream\":\"orders\",\"aggregateId\":\"order-7\",\"eventId\":5,\"reason\":\"poison\"}"))
                            .startsWith("200 ").contains("\"mark\":4").contains("\"skippedIds\":[5]");
                    assertThat(post(mvc, base + "/marks/reset", "{\"consumer\":\"billing\",\"source\":\"/orders\","
                            + "\"fromId\":2,\"reason\":\"bug\",\"dryRun\":true}"))
                            .startsWith("200 ").contains("\"marks\":1").contains("\"lastWriteAt\":\"");
                    assertThat(post(mvc, base + "/marks/delete", "{\"consumer\":\"billing\",\"reason\":\"rebuilt\","
                            + "\"dryRun\":true}")).startsWith("200 ").contains("\"marks\":1");
                    assertThat(get(mvc, base + "/operations?consumer=billing"))
                            .startsWith("200 ").contains("\"kind\":\"SKIP\"").doesNotContain("nextCursor");
                    assertThat(post(mvc, base + "/marks/skip", "{not json")).startsWith("400 ")
                            .contains("inbox/problems/invalid-parameter");
                    assertThat(get(mvc, base + "/marks/aggregate?consumer=billing&source=/orders&stream=orders"
                            + "&aggregateId=none")).startsWith("404 ").contains("inbox/problems/not-found");
                });
    }

    private static String get(MockMvc mvc, String uri) throws Exception {
        String[] parts = uri.split("\\?", 2);
        return answer(mvc.perform(ctx -> {
            MockHttpServletRequest request = new MockHttpServletRequest(ctx, "GET", parts[0]);
            if (parts.length > 1) {
                for (String pair : parts[1].split("&")) {
                    String[] kv = pair.split("=", 2);
                    request.addParameter(kv[0], kv[1]);
                }
            }
            return request;
        }).andReturn().getResponse());
    }

    private static String post(MockMvc mvc, String uri, String body) throws Exception {
        return answer(mvc.perform(ctx -> {
            MockHttpServletRequest request = new MockHttpServletRequest(ctx, "POST", uri);
            request.setContentType("application/json");
            request.addHeader("Content-Type", "application/json");
            request.setContent(body.getBytes(StandardCharsets.UTF_8));
            return request;
        }).andReturn().getResponse());
    }

    private static String answer(MockHttpServletResponse response) throws Exception {
        return response.getStatus() + " " + response.getContentAsString(StandardCharsets.UTF_8);
    }
}
