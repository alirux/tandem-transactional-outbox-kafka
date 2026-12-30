package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.MarkAdmin;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import com.codingful.tandem.inbox.core.port.MarkAdminStore;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcMarkAdminStore;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Role;
import org.springframework.core.env.Environment;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * The beans of Tandem Inbox on Spring (LLD-spring §2.7), when the application has a single
 * {@code DataSource}, and the {@link InboxAdmin} of the operations (LLD-spring §8.1). Every bean backs off
 * for a bean of its own; an application with several {@code DataSource}s defines its own
 * {@link SpringTransactions}, {@link MarkStore} and {@link MarkAdminStore}.
 *
 * <p>The ordering after the {@code DataSource} and transaction autoconfigurations is declared by name,
 * with the coordinates of Spring Boot 3 and of Spring Boot 4 (which moved them to other packages), so one
 * artifact serves both (LLD-spring §1).
 */
@AutoConfiguration(afterName = {
        // Spring Boot 3.x
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",
        "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration",
        "org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration",
        // Spring Boot 4.x, relocated into spring-boot-jdbc, spring-boot-hibernate and spring-boot-transaction
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration",
        "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration",
        "org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration"})
@ConditionalOnSingleCandidate(DataSource.class)
@EnableConfigurationProperties(TandemInboxProperties.class)
public final class TandemInboxAutoConfiguration {

    /** Creates the autoconfiguration; Spring does. */
    public TandemInboxAutoConfiguration() {
    }

    @Bean
    @ConditionalOnMissingBean
    SpringTransactions tandemInboxSpringTransactions(DataSource dataSource) {
        return new SpringTransactions(dataSource);
    }

    @Bean
    @ConditionalOnMissingBean
    MarkStore tandemInboxMarkStore(SpringTransactions transactions) {
        return new JdbcMarkStore(transactions);
    }

    @Bean
    @ConditionalOnMissingBean
    MarkAdminStore tandemInboxMarkAdminStore(SpringTransactions transactions) {
        return new JdbcMarkAdminStore(transactions);
    }

    /** The operations on the marks (LLD-spring §8.1), in the caller's Spring transaction. */
    @Bean
    @ConditionalOnMissingBean
    InboxAdmin tandemInboxAdmin(MarkAdminStore store, SpringTransactions transactions,
            TandemInboxProperties properties, ObjectProvider<InboxMetrics> metrics) {
        return MarkAdmin.builder(store, transactions)
                .window(properties.getWindow())
                .metrics(metrics.getIfAvailable(() -> InboxMetrics.NOOP))
                .build();
    }

    @Bean
    @ConditionalOnMissingBean
    EnvelopeReader tandemInboxEnvelopeReader() {
        return new CloudEventsReader();
    }

    @Bean
    @ConditionalOnMissingBean
    Inboxes tandemInboxes(MarkStore store, SpringTransactions transactions, TandemInboxProperties properties,
            ObjectProvider<InboxMetrics> metrics, ObjectProvider<InboxSpanRecorder> spans) {
        return new MarkInboxes(store, transactions, properties, metrics.getIfAvailable(() -> InboxMetrics.NOOP),
                InboxSpanRecorder.composite(spans.orderedStream().toArray(InboxSpanRecorder[]::new)));
    }

    @Bean
    @ConditionalOnMissingBean(Inbox.class)
    @ConditionalOnProperty(prefix = "tandem.inbox", name = "consumer")
    Inbox tandemInbox(Inboxes inboxes, TandemInboxProperties properties) {
        return inboxes.named(properties.getConsumer());
    }

    /**
     * Static and with role infrastructure, so that Spring's proxy creator finds it early without
     * creating the beans it uses, which it resolves on the first call.
     */
    @Bean
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    @ConditionalOnMissingBean
    static TransactionalInboxAdvisor tandemInboxAdvisor(ObjectProvider<Inboxes> inboxes,
            ObjectProvider<EnvelopeReader> reader, ObjectProvider<ListenerBinder> binders, Environment environment,
            ObjectProvider<SpringTransactions> transactions) {
        return new TransactionalInboxAdvisor(
                new TransactionalInboxInterceptor(inboxes, reader, binders, environment, transactions));
    }

    @Bean
    @ConditionalOnMissingBean
    static TransactionalInboxValidator tandemInboxValidator(ConfigurableListableBeanFactory beanFactory,
            TransactionalInboxAdvisor advisor, ObjectProvider<MarkStore> store, ObjectProvider<DataSource> dataSource,
            ObjectProvider<PlatformTransactionManager> transactionManagers) {
        return new TransactionalInboxValidator(beanFactory, advisor, store, dataSource, transactionManagers);
    }
}
