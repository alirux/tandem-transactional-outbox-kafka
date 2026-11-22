package com.codingful.tandem.inbox.admin;

import com.codingful.tandem.inbox.admin.internal.AdminTransactions;
import com.codingful.tandem.inbox.core.MarkAdmin;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import java.util.function.Supplier;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableWebApplicationContext;
import org.springframework.boot.test.context.runner.ContextConsumer;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

/**
 * The one web setup of the Admin API's tests (LLD-admin §6): a servlet application context with plain Spring MVC,
 * the autoconfiguration under test, and an {@link InboxAdmin} over {@link InMemoryMarkStore}, so that the
 * controllers, the advice and the path resolver run as they do in an application, with their order.
 */
public final class AdminWeb {

    /** The marks, shared by the context and the test. */
    public final InMemoryTransactions transactions = new InMemoryTransactions();

    /** The store behind the context's {@link InboxAdmin}. */
    public final InMemoryMarkStore store = new InMemoryMarkStore(transactions);

    /** The operations, as the context sees them. */
    public final InboxAdmin admin = MarkAdmin.builder(store, transactions).window(3).build();

    /** @return the runner with the API switched on, over {@link #admin} */
    public WebApplicationContextRunner runner() {
        return runner(admin);
    }

    /**
     * @param inboxAdmin the operations the context serves
     * @return the runner with the API switched on
     */
    public WebApplicationContextRunner runner(InboxAdmin inboxAdmin) {
        return new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAdminAutoConfiguration.class))
                .withUserConfiguration(Mvc.class)
                .withBean(InboxAdmin.class, () -> inboxAdmin)
                .withBean(AdminTransactions.class, () -> new InMemoryAdminTransactions(transactions))
                .withPropertyValues("tandem.inbox.admin.enabled=true");
    }

    /**
     * Runs {@code test} with a MockMvc on the context of {@link #runner()}.
     *
     * @param test what to do with it
     */
    public void run(MvcTest test) {
        runner().run(mvc(test));
    }

    /**
     * @param test what to do with the MockMvc
     * @return a consumer of the context that builds the MockMvc and runs the test
     */
    public static ContextConsumer<AssertableWebApplicationContext> mvc(MvcTest test) {
        return context -> {
            WebApplicationContext source = (WebApplicationContext) context.getSourceApplicationContext();
            test.run(MockMvcBuilders.webAppContextSetup(source).build());
        };
    }

    /** A test on a MockMvc. */
    @FunctionalInterface
    public interface MvcTest {
        /**
         * @param mvc the MockMvc
         * @throws Exception anything the test throws
         */
        void run(MockMvc mvc) throws Exception;
    }

    /** Plain Spring MVC, as a host application has it. */
    @Configuration(proxyBeanMethods = false)
    @EnableWebMvc
    public static class Mvc {
    }

    /** {@link AdminTransactions} over {@link InMemoryTransactions}. */
    public record InMemoryAdminTransactions(InMemoryTransactions transactions) implements AdminTransactions {

        @Override
        public <T> T read(Supplier<T> work) {
            return transactions.call(work);
        }

        @Override
        public <T> T write(Supplier<T> work) {
            return transactions.call(work);
        }
    }

    /** A host controller beside the API, to show the API leaves its errors alone. */
    @org.springframework.web.bind.annotation.RestController
    public static class HostController {

        /** @return never */
        @org.springframework.web.bind.annotation.GetMapping("/host/fail")
        public String fail() {
            throw new IllegalArgumentException("the host's own failure");
        }
    }
}
