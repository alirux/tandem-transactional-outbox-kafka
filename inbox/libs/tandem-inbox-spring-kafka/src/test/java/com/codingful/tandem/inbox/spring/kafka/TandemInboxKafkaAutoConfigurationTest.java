package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.spring.Inboxes;
import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.spring.TandemInboxProperties;
import com.codingful.tandem.inbox.test.RecordingMetrics;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

/** The beans of LLD-spring §3.3, with Spring Boot's own Kafka autoconfiguration of the line under test. */
class TandemInboxKafkaAutoConfigurationTest {

    /** A {@code DataSource} that is never used: the autoconfiguration only needs one to exist. */
    private static final class UnusedDataSource extends AbstractDataSource {
        @Override
        public Connection getConnection() throws SQLException {
            throw new SQLException("unused");
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            throw new SQLException("unused");
        }
    }

    static Class<?> bootKafka() {
        for (String name : List.of("org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
                "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration")) {
            try {
                return Class.forName(name);
            } catch (ClassNotFoundException e) {
                // the other line's name
            }
        }
        throw new AssertionError("Spring Boot's Kafka autoconfiguration is on neither line's coordinates");
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class,
                    TandemInboxKafkaAutoConfiguration.class, bootKafka()))
            .withBean(DataSource.class, UnusedDataSource::new);

    private static List<Long> pauses(BackOff backOff, int count) {
        BackOffExecution execution = backOff.start();
        List<Long> pauses = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            pauses.add(execution.nextBackOff());
        }
        return pauses;
    }

    @Test
    void theBinderAndTheErrorHandlerExist() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(KafkaListenerBinder.class);
            assertThat(context.getBean(CommonErrorHandler.class)).isInstanceOf(DefaultErrorHandler.class);
        });
    }

    @Test
    void springBootSetsTheHandlerOnItsContainerFactory() {
        runner.run(context -> {
            ConcurrentKafkaListenerContainerFactory<?, ?> factory = context.getBean(
                    "kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);

            assertThat(factory.createContainer("orders").getCommonErrorHandler())
                    .isSameAs(context.getBean(CommonErrorHandler.class));
        });
    }

    private static void revoke(ConcurrentKafkaListenerContainerFactory<?, ?> factory) {
        ConsumerRebalanceListener listener = factory.createContainer("orders").getContainerProperties()
                .getConsumerRebalanceListener();
        assertThat(listener).isInstanceOf(ConsumerAwareRebalanceListener.class);
        ((ConsumerAwareRebalanceListener) listener)
                .onPartitionsRevokedBeforeCommit(null, List.of(new TopicPartition("orders", 2)));
    }

    /** A partition stuck for the consumer {@code billing}, through the application's own beans. */
    private static void stick(ApplicationContext context) {
        InboxEvent event = InboxEvent.of("s", 1, "a", "orders", new Position(2, 1));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.initSynchronization();
        try {
            // The unused DataSource fails the attempt, as any database failure does.
            context.getBean(Inboxes.class).named("billing").apply(event, () -> { });
        } catch (RuntimeException expected) {
            // the failed attempt
        } finally {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    void GIVEN_a_stuck_partition_WHEN_a_container_of_spring_boots_factory_loses_it_THEN_it_is_no_longer_stuck() {
        RecordingMetrics metrics = new RecordingMetrics();
        runner.withBean(InboxMetrics.class, () -> metrics).run(context -> {
            stick(context);
            assertThat(metrics.stuck()).containsOnlyKeys("billing/orders/2");

            revoke(context.getBean("kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class));

            assertThat(metrics.stuck()).isEmpty();
        });
    }

    @Test
    void GIVEN_rebalance_listeners_of_the_application_WHEN_partitions_are_revoked_THEN_they_are_called_and_the_partition_released() {
        RecordingMetrics metrics = new RecordingMetrics();
        List<String> called = new ArrayList<>();
        runner.withBean(InboxMetrics.class, () -> metrics)
                .withBean(ConsumerAwareRebalanceListener.class, () -> new ConsumerAwareRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        called.add("bean");   // Spring Boot sets it on its own factory
                    }
                })
                .withBean("ownFactory", ConcurrentKafkaListenerContainerFactory.class, () -> {
                    ConcurrentKafkaListenerContainerFactory<Object, Object> own = new ConcurrentKafkaListenerContainerFactory<>();
                    own.setConsumerFactory(new DefaultKafkaConsumerFactory<>(Map.of()));
                    own.getContainerProperties().setConsumerRebalanceListener(new ConsumerRebalanceListener() {
                        @Override
                        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                            called.add("own factory");
                        }

                        @Override
                        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        }
                    });
                    return own;
                })
                .run(context -> {
                    for (String factory : List.of("kafkaListenerContainerFactory", "ownFactory")) {
                        stick(context);
                        assertThat(metrics.stuck()).as(factory).isNotEmpty();
                        revoke(context.getBean(factory, ConcurrentKafkaListenerContainerFactory.class));
                        assertThat(metrics.stuck()).as(factory).isEmpty();
                    }
                    assertThat(called).containsExactly("bean", "own factory");
                });
    }

    @Test
    void theMdcRecorderIsThereUnlessTurnedOff() {
        runner.run(context -> assertThat(context)
                .hasSingleBean(com.codingful.tandem.inbox.kafka.MdcInboxSpanRecorder.class));
        runner.withPropertyValues("tandem.inbox.logging.mdc=false").run(context -> assertThat(context)
                .doesNotHaveBean(com.codingful.tandem.inbox.kafka.MdcInboxSpanRecorder.class));
    }

    @Test
    void anApplicationsOwnHandlerIsKept() {
        DefaultErrorHandler own = new DefaultErrorHandler(new FixedBackOff(0, 0));

        runner.withBean("ownErrorHandler", CommonErrorHandler.class, () -> own).run(context -> {
            assertThat(context.getBeansOfType(CommonErrorHandler.class)).containsOnlyKeys("ownErrorHandler");
            ConcurrentKafkaListenerContainerFactory<?, ?> factory = context.getBean(
                    "kafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class);
            assertThat(factory.createContainer("orders").getCommonErrorHandler()).isSameAs(own);
        });
    }

    @Test
    void anApplicationsOwnBinderIsKept() {
        KafkaListenerBinder own = new KafkaListenerBinder(new DefaultListableBeanFactory());

        runner.withBean("ownBinder", KafkaListenerBinder.class, () -> own)
                .run(context -> assertThat(context.getBeansOfType(KafkaListenerBinder.class)).containsOnlyKeys("ownBinder"));
    }

    @Test
    void withoutADataSourceTheInboxHasNoBeansHere() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class,
                        TandemInboxKafkaAutoConfiguration.class))
                .run(context -> {
                    assertThat(context).doesNotHaveBean(KafkaListenerBinder.class);
                    assertThat(context).doesNotHaveBean(CommonErrorHandler.class);
                });
    }

    @Test
    void theDefaultBackOffGrowsFromOneSecondToOneMinuteWithoutEnding() {
        BackOff backOff = TandemInboxKafkaAutoConfiguration.backOff(new TandemInboxProperties.Retry());

        assertThat(pauses(backOff, 9)).containsExactly(1000L, 2000L, 4000L, 8000L, 16000L, 32000L, 60000L, 60000L, 60000L);
        assertThat(pauses(backOff, 10_000)).doesNotContain(BackOffExecution.STOP);   // no limit of attempts
    }

    @Test
    void skipAfterAttemptsLimitsTheBackOffToTheAttemptsInAll() {
        TandemInboxProperties.Retry retry = new TandemInboxProperties.Retry();
        retry.setSkipAfterAttempts(3);

        assertThat(pauses(TandemInboxKafkaAutoConfiguration.backOff(retry), 3))
                .containsExactly(1000L, 2000L, BackOffExecution.STOP);
    }

    @Test
    void skipAfterAttemptsBuildsTheHandlerOnTheApplicationsTransactionManager() {
        runner.withPropertyValues("tandem.inbox.retry.skip-after-attempts=3")
                .withBean(org.springframework.transaction.PlatformTransactionManager.class,
                        () -> new org.springframework.jdbc.datasource.DataSourceTransactionManager(new UnusedDataSource()))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CommonErrorHandler.class)).isInstanceOf(DefaultErrorHandler.class);
                });
    }

    @Test
    void skipAfterAttemptsWithoutATransactionManagerOrBelowOneFailsTheStartup() {
        runner.withPropertyValues("tandem.inbox.retry.skip-after-attempts=3")
                .run(context -> assertThat(context).getFailure().hasStackTraceContaining("PlatformTransactionManager"));
        runner.withPropertyValues("tandem.inbox.retry.skip-after-attempts=0")
                .withBean(org.springframework.transaction.PlatformTransactionManager.class,
                        () -> new org.springframework.jdbc.datasource.DataSourceTransactionManager(new UnusedDataSource()))
                .run(context -> assertThat(context).getFailure().hasStackTraceContaining("at least 1"));
    }

    /** A recoverer that only says it was given the record. */
    private static InboxSkipRecoverer recoverer(List<String> given, String name) {
        InboxAdmin unused = (InboxAdmin) Proxy.newProxyInstance(InboxAdmin.class.getClassLoader(),
                new Class<?>[] {InboxAdmin.class}, (proxy, method, arguments) -> null);
        return InboxSkipRecoverer.builder(unused, TransactionOperations.withoutTransaction())
                .delegate((record, failure) -> given.add(name + ":" + record.value()))
                .build();
    }

    /** The handler of the context gets a record whose only attempt failed. */
    private static void fail(ApplicationContext context, String value) {
        MockConsumer<Object, Object> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(new TopicPartition("orders", 0)));
        context.getBean(CommonErrorHandler.class).handleRemaining(
                new ListenerExecutionFailedException("failed", new IllegalStateException("poison")),
                List.of(new ConsumerRecord<>("orders", 0, 5, "key", value)), consumer, null);
    }

    @Test
    void GIVEN_a_recoverer_of_the_application_WHEN_the_attempts_are_over_THEN_the_default_handler_gives_it_the_event() {
        List<String> given = new ArrayList<>();
        // No transaction manager: the application's recoverer has its own, so none is looked for.
        runner.withPropertyValues("tandem.inbox.retry.skip-after-attempts=1")
                .withBean(InboxSkipRecoverer.class, () -> recoverer(given, "own"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CommonErrorHandler.class)).isInstanceOf(PartitionRetryErrorHandler.class);

                    fail(context, "event");

                    assertThat(given).containsExactly("own:event");
                });
    }

    @Test
    void GIVEN_a_recoverer_of_the_application_WHEN_the_attempts_have_no_limit_THEN_the_startup_fails() {
        runner.withBean(InboxSkipRecoverer.class, () -> recoverer(new ArrayList<>(), "own"))
                .run(context -> assertThat(context).getFailure()
                        .hasStackTraceContaining("needs tandem.inbox.retry.skip-after-attempts"));
    }

    @Test
    void GIVEN_an_error_handler_of_the_application_WHEN_it_uses_a_recoverer_bean_THEN_the_property_is_not_needed() {
        DefaultErrorHandler own = new DefaultErrorHandler(new FixedBackOff(0, 0));

        runner.withBean(InboxSkipRecoverer.class, () -> recoverer(new ArrayList<>(), "own"))
                .withBean("ownErrorHandler", CommonErrorHandler.class, () -> own)
                .run(context -> assertThat(context.getBean(CommonErrorHandler.class)).isSameAs(own));
    }

    @Test
    void GIVEN_two_recoverers_WHEN_neither_is_primary_THEN_the_startup_fails_and_otherwise_the_primary_gets_the_event() {
        List<String> given = new ArrayList<>();
        ApplicationContextRunner two = runner.withPropertyValues("tandem.inbox.retry.skip-after-attempts=1")
                .withBean("first", InboxSkipRecoverer.class, () -> recoverer(given, "first"));

        two.withBean("second", InboxSkipRecoverer.class, () -> recoverer(given, "second"))
                .run(context -> assertThat(context).getFailure()
                        .hasRootCauseInstanceOf(NoUniqueBeanDefinitionException.class));
        two.withBean("second", InboxSkipRecoverer.class, () -> recoverer(given, "second"),
                        definition -> definition.setPrimary(true))
                .run(context -> {
                    fail(context, "event");
                    assertThat(given).containsExactly("second:event");
                });
    }

    @Test
    void theBackOffComesFromTheProperties() {
        runner.withPropertyValues("tandem.inbox.retry.initial-interval=100ms", "tandem.inbox.retry.multiplier=3",
                "tandem.inbox.retry.max-interval=500ms").run(context -> {
            BackOff backOff = TandemInboxKafkaAutoConfiguration.backOff(
                    context.getBean(TandemInboxProperties.class).getRetry());

            assertThat(pauses(backOff, 5)).containsExactly(100L, 300L, 500L, 500L, 500L);
        });
    }
}
