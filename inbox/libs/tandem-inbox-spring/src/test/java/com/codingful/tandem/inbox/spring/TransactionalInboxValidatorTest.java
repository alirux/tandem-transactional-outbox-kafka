package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.spring.FakeTransport.Listens;
import com.codingful.tandem.inbox.spring.FakeTransport.Msg;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.aop.Advisor;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.autoproxy.InfrastructureAdvisorAutoProxyCreator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Role;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.transaction.interceptor.TransactionInterceptor;

/** Each refusal of LLD-spring §2.8, with a fake transport, and the place of the advisor in the chain. */
class TransactionalInboxValidatorTest {

    public static class Fine {
        @Listens
        @TransactionalInbox
        public void on(Msg msg) {
        }
    }

    public static class Private {
        @Listens
        @TransactionalInbox
        private void on(Msg msg) {
        }
    }

    public static class Static {
        @Listens
        @TransactionalInbox
        public static void on(Msg msg) {
        }
    }

    public static class Final {
        @Listens
        @TransactionalInbox
        public final void on(Msg msg) {
        }
    }

    public static class Primitive {
        @Listens
        @TransactionalInbox
        public int on(Msg msg) {
            return 1;
        }
    }

    public static class Unbound {
        @TransactionalInbox
        public void on(Msg msg) {
        }
    }

    public static class Refused {
        @Listens
        @TransactionalInbox
        public void refusedOn(Msg msg) {
        }
    }

    private static void refuses(ApplicationContextRunner runner, Class<?> bean, String... fragments) {
        runner.withBean("badBean", bean).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).isInstanceOf(IllegalStateException.class)
                    .hasMessageContainingAll("bean 'badBean'", bean.getName() + ".")
                    .hasMessageContainingAll(fragments);
        });
    }

    @Test
    void aCorrectMethodStarts() {
        Contexts.annotationTier().withBean("fine", Fine.class).run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void aPrivateStaticOrFinalMethodIsRefused() {
        refuses(Contexts.annotationTier(), Private.class, "private, static or final");
        refuses(Contexts.annotationTier(), Static.class, "private, static or final");
        refuses(Contexts.annotationTier(), Final.class, "private, static or final");
    }

    @Test
    void aPrimitiveReturnTypeIsRefused() {
        refuses(Contexts.annotationTier(), Primitive.class, "returns void or a reference type");
    }

    @Test
    void aMethodNoTransportRecognisesIsRefused() {
        refuses(Contexts.annotationTier(), Unbound.class, "no ListenerBinder recognises");
    }

    @Test
    void aMethodTheTransportRefusesIsRefusedWithItsReason() {
        refuses(Contexts.annotationTier(), Refused.class, "the fake transport refuses this listener");
    }

    @Test
    void aBeanSpringDoesNotProxyIsRefused() {
        // no transaction management, so nothing creates the proxies
        new ApplicationContextRunner()
                .withBean(StubDataSource.class)
                .withBean(FakeTransport.class)
                .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class))
                .withBean("badBean", Fine.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasMessageContainingAll("bean 'badBean'",
                            "not proxied with the @TransactionalInbox advisor");
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class ProxiesWithoutTransactions {
        @Bean
        @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
        static InfrastructureAdvisorAutoProxyCreator proxyCreator() {
            InfrastructureAdvisorAutoProxyCreator creator = new InfrastructureAdvisorAutoProxyCreator();
            creator.setProxyTargetClass(true);
            return creator;
        }
    }

    @Test
    void aProxiedBeanWithoutTheTransactionAdvisorIsRefused() {
        new ApplicationContextRunner()
                .withUserConfiguration(ProxiesWithoutTransactions.class)
                .withBean(StubDataSource.class)
                .withBean(FakeTransport.class)
                .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class))
                .withBean("badBean", Fine.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasMessageContainingAll("bean 'badBean'",
                            "transaction advisor is not before");
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class InboxAdvisorFirst {
        @Bean
        @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
        static TransactionalInboxAdvisor tandemInboxAdvisor(ObjectProvider<Inboxes> inboxes,
                ObjectProvider<com.codingful.tandem.inbox.core.port.EnvelopeReader> reader,
                ObjectProvider<ListenerBinder> binders, Environment environment,
                ObjectProvider<SpringTransactions> transactions) {
            TransactionalInboxAdvisor advisor = new TransactionalInboxAdvisor(
                    new TransactionalInboxInterceptor(inboxes, reader, binders, environment, transactions));
            advisor.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return advisor;
        }
    }

    @Test
    void anAdvisorOutsideTheTransactionAdvisorIsRefused() {
        Contexts.annotationTier().withUserConfiguration(InboxAdvisorFirst.class).withBean("badBean", Fine.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasMessageContainingAll("bean 'badBean'",
                            "transaction advisor is not before");
                });
    }

    @Test
    void theAdvisorIsInsideTheTransactionAdvisor() {
        Contexts.annotationTier().withBean("fine", Fine.class).run(context -> assertInside(context));
    }

    /** The same through the transaction autoconfiguration of the line under test, named, as Boot 3 and 4 differ. */
    @Test
    void theAdvisorIsInsideTheTransactionAdvisorOfSpringBootsOwnAutoconfiguration() {
        Class<?> autoConfiguration = firstPresent(
                "org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration",
                "org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration");
        new ApplicationContextRunner()
                .withUserConfiguration(Contexts.DataAccess.class)
                .withConfiguration(AutoConfigurations.of(autoConfiguration, TandemInboxAutoConfiguration.class))
                .withBean("fine", Fine.class)
                .run(context -> assertInside(context));
    }

    private static Class<?> firstPresent(String... names) {
        for (String name : names) {
            try {
                return Class.forName(name);
            } catch (ClassNotFoundException e) {
                // the other line's name
            }
        }
        throw new AssertionError("none of " + List.of(names) + " is on the classpath");
    }

    private static void assertInside(AssertableApplicationContext context) {
        assertThat(context).hasNotFailed();
        Advisor[] chain = ((Advised) context.getBean("fine")).getAdvisors();
        int transaction = -1;
        int inbox = -1;
        for (int i = 0; i < chain.length; i++) {
            if (chain[i].getAdvice() instanceof TransactionInterceptor) {
                transaction = i;
            }
            if (chain[i] instanceof TransactionalInboxAdvisor) {
                inbox = i;
            }
        }
        assertThat(transaction).isGreaterThanOrEqualTo(0).isLessThan(inbox);
    }
}
