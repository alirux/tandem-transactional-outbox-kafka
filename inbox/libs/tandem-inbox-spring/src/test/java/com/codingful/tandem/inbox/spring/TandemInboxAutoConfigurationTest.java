package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.envelope.CloudEventsReader;
import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.Inbox;
import com.codingful.tandem.inbox.core.port.InboxHandler;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.core.port.MarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The beans of LLD-spring §2.7 on a real application context, on each Boot line of the matrix. */
class TandemInboxAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class));

    private final ApplicationContextRunner withDataSource = runner
            .withBean(DataSource.class, () -> new StubDataSource(false));

    @Test
    void withoutADataSourceThereIsNothing() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(SpringTransactions.class);
            assertThat(context).doesNotHaveBean(MarkStore.class);
            assertThat(context).doesNotHaveBean(Inboxes.class);
            assertThat(context).doesNotHaveBean(TransactionalInboxAdvisor.class);
            assertThat(context).doesNotHaveBean(TransactionalInboxValidator.class);
        });
    }

    @Test
    void withSeveralDataSourcesThereIsNothing() {
        runner.withBean("one", DataSource.class, StubDataSource::new)
                .withBean("two", DataSource.class, StubDataSource::new)
                .run(context -> assertThat(context).doesNotHaveBean(SpringTransactions.class));
    }

    @Test
    void withASingleDataSourceEveryBeanExistsButTheInbox() {
        withDataSource.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(SpringTransactions.class);
            assertThat(context.getBean(MarkStore.class)).isInstanceOf(JdbcMarkStore.class);
            assertThat(context.getBean(EnvelopeReader.class)).isInstanceOf(CloudEventsReader.class);
            assertThat(context).hasSingleBean(Inboxes.class);
            assertThat(context).hasSingleBean(TransactionalInboxAdvisor.class);
            assertThat(context).hasSingleBean(TransactionalInboxValidator.class);
            assertThat(context).doesNotHaveBean(Inbox.class);
            assertThat(context.getBean(com.codingful.tandem.inbox.core.port.MarkAdminStore.class))
                    .isInstanceOf(com.codingful.tandem.inbox.jdbc.JdbcMarkAdminStore.class);
            assertThat(context.getBean(com.codingful.tandem.inbox.core.port.InboxAdmin.class))
                    .isInstanceOf(com.codingful.tandem.inbox.core.MarkAdmin.class);
        });
    }

    @Test
    void theInboxBeanExistsWhenTheConsumerIsSet() {
        withDataSource.withPropertyValues("tandem.inbox.consumer=billing").run(context -> {
            assertThat(context).hasSingleBean(Inbox.class);
            assertThat(context.getBean(Inboxes.class).named("billing")).isSameAs(context.getBean(Inbox.class));
        });
    }

    @Test
    void theInboxesKeepOneInboxPerConsumerAndPolicy() {
        withDataSource.run(context -> {
            Inboxes inboxes = context.getBean(Inboxes.class);
            assertThat(inboxes.named("a")).isSameAs(inboxes.named("a"));
            assertThat(inboxes.named("a")).isNotSameAs(inboxes.named("b"));
            assertThat(inboxes.named("a", OrderViolationPolicy.FAIL)).isNotSameAs(inboxes.named("a"));
            assertThat(inboxes.named("a")).isSameAs(inboxes.named("a", OrderViolationPolicy.DISCARD));
        });
    }

    @Test
    void everyBeanIsReplaceable() {
        MarkStore store = new MapMarkStore();
        EnvelopeReader reader = delivery -> InboxEvent.of("s", 1, "a", delivery.stream(), null);
        Inbox inbox = new Inbox() {
            @Override
            public Outcome apply(InboxEvent event, InboxHandler handler) {
                return Outcome.DUPLICATE;
            }

            @Override
            public void released(String stream, int partition) {
            }
        };
        Inboxes inboxes = new Inboxes() {
            @Override
            public Inbox named(String consumer) {
                return inbox;
            }

            @Override
            public Inbox named(String consumer, OrderViolationPolicy policy) {
                return inbox;
            }

            @Override
            public void released(String stream, int partition) {
            }
        };
        SpringTransactions transactions = new SpringTransactions(new StubDataSource());
        com.codingful.tandem.inbox.core.port.MarkAdminStore adminStore =
                new com.codingful.tandem.inbox.jdbc.JdbcMarkAdminStore(transactions);
        com.codingful.tandem.inbox.core.port.InboxAdmin admin =
                com.codingful.tandem.inbox.core.MarkAdmin.builder(adminStore, transactions).build();

        withDataSource.withPropertyValues("tandem.inbox.consumer=billing")
                .withBean("myTransactions", SpringTransactions.class, () -> transactions)
                .withBean("myStore", MarkStore.class, () -> store)
                .withBean("myReader", EnvelopeReader.class, () -> reader)
                .withBean("myInboxes", Inboxes.class, () -> inboxes)
                .withBean("myInbox", Inbox.class, () -> inbox)
                .withBean("myAdminStore", com.codingful.tandem.inbox.core.port.MarkAdminStore.class, () -> adminStore)
                .withBean("myAdmin", com.codingful.tandem.inbox.core.port.InboxAdmin.class, () -> admin)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBeansOfType(SpringTransactions.class)).containsOnlyKeys("myTransactions");
                    assertThat(context.getBeansOfType(MarkStore.class)).containsOnlyKeys("myStore");
                    assertThat(context.getBeansOfType(EnvelopeReader.class)).containsOnlyKeys("myReader");
                    assertThat(context.getBeansOfType(Inboxes.class)).containsOnlyKeys("myInboxes");
                    assertThat(context.getBeansOfType(Inbox.class)).containsOnlyKeys("myInbox");
                    assertThat(context.getBeansOfType(com.codingful.tandem.inbox.core.port.MarkAdminStore.class))
                            .containsOnlyKeys("myAdminStore");
                    assertThat(context.getBeansOfType(com.codingful.tandem.inbox.core.port.InboxAdmin.class))
                            .containsOnlyKeys("myAdmin");
                });
    }

    @Test
    void GIVEN_a_partition_stuck_for_several_consumers_WHEN_the_instance_loses_it_THEN_it_is_stuck_for_none() {
        StubDataSource dataSource = new StubDataSource();
        RecordingMetrics metrics = new RecordingMetrics();
        runner.withBean(DataSource.class, () -> dataSource)
                .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(dataSource))
                .withBean(MarkStore.class, MapMarkStore::new)
                .withBean(InboxMetrics.class, () -> metrics)
                .run(context -> {
                    Inboxes inboxes = context.getBean(Inboxes.class);
                    TransactionTemplate transaction =
                            new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
                    InboxEvent event = InboxEvent.of("s", 1, "a", "t", new Position(0, 1));
                    for (Inbox inbox : java.util.List.of(inboxes.named("billing"),
                            inboxes.named("shipping", OrderViolationPolicy.FAIL))) {
                        assertThatThrownBy(() -> transaction.executeWithoutResult(status -> inbox.apply(event, () -> {
                            throw new IllegalStateException("boom");
                        }))).isInstanceOf(IllegalStateException.class);
                    }
                    assertThat(metrics.stuck()).containsOnlyKeys("billing/t/0", "shipping/t/0");

                    inboxes.released("t", 0);

                    assertThat(metrics.stuck()).isEmpty();
                });
    }

    @Test
    void theApplicationsMetricsAndWindowReachTheInboxes() {
        StubDataSource dataSource = new StubDataSource();
        RecordingMetrics metrics = new RecordingMetrics();
        runner.withBean(DataSource.class, () -> dataSource)
                .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(dataSource))
                .withBean(MarkStore.class, MapMarkStore::new)
                .withBean(InboxMetrics.class, () -> metrics)
                .run(context -> {
                    Inbox inbox = context.getBean(Inboxes.class).named("billing");
                    InboxEvent event = InboxEvent.of("s", 1, "a", "t", new Position(0, 1));

                    Outcome outcome = new TransactionTemplate(context.getBean(PlatformTransactionManager.class))
                            .execute(status -> inbox.apply(event, () -> { }));

                    assertThat(outcome).isEqualTo(Outcome.APPLIED);
                    assertThat(metrics.applied()).isEqualTo(1);
                });
    }

    @Test
    void thePropertiesHaveTheirDefaults() {
        withDataSource.run(context -> {
            TandemInboxProperties properties = context.getBean(TandemInboxProperties.class);
            assertThat(properties.getConsumer()).isNull();
            assertThat(properties.getWindow()).isEqualTo(8);
            assertThat(properties.getOrderViolationPolicy()).isEqualTo(OrderViolationPolicy.DISCARD);
            assertThat(properties.getRetry().getInitialInterval()).isEqualTo(Duration.ofSeconds(1));
            assertThat(properties.getRetry().getMultiplier()).isEqualTo(2.0);
            assertThat(properties.getRetry().getMaxInterval()).isEqualTo(Duration.ofMinutes(1));
        });
    }

    @Test
    void thePropertiesAreBound() {
        withDataSource.withPropertyValues("tandem.inbox.consumer=billing", "tandem.inbox.window=3",
                "tandem.inbox.order-violation-policy=fail", "tandem.inbox.retry.initial-interval=250ms",
                "tandem.inbox.retry.multiplier=1.5", "tandem.inbox.retry.max-interval=10s").run(context -> {
            TandemInboxProperties properties = context.getBean(TandemInboxProperties.class);
            assertThat(properties.getConsumer()).isEqualTo("billing");
            assertThat(properties.getWindow()).isEqualTo(3);
            assertThat(properties.getOrderViolationPolicy()).isEqualTo(OrderViolationPolicy.FAIL);
            assertThat(properties.getRetry().getInitialInterval()).isEqualTo(Duration.ofMillis(250));
            assertThat(properties.getRetry().getMultiplier()).isEqualTo(1.5);
            assertThat(properties.getRetry().getMaxInterval()).isEqualTo(Duration.ofSeconds(10));
        });
    }

    @Test
    void aDatabaseOutOfReachDoesNotFailTheStartup() {
        withDataSource
                .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(new StubDataSource(false)))
                .run(context -> assertThat(context).hasNotFailed());
    }
}
