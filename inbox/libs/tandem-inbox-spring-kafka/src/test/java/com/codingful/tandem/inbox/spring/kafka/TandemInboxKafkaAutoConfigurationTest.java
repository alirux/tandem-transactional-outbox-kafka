package com.codingful.tandem.inbox.spring.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.spring.TandemInboxProperties;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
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

    private static Class<?> bootKafka() {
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
