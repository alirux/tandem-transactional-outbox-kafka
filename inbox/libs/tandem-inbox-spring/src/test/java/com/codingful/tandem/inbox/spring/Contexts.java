package com.codingful.tandem.inbox.spring;

import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/** The application contexts of the annotation tier's tests. */
final class Contexts {

    private Contexts() {
    }

    /** What an application brings: a {@code DataSource}, its transaction manager, the store, a transport. */
    @Configuration(proxyBeanMethods = false)
    static class DataAccess {

        @Bean
        StubDataSource dataSource() {
            return new StubDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        MapMarkStore markStore() {
            return new MapMarkStore();
        }

        @Bean
        FakeTransport fakeTransport() {
            return new FakeTransport();
        }
    }

    /** {@link DataAccess} and transaction management. */
    @Configuration(proxyBeanMethods = false)
    @Import(DataAccess.class)
    @EnableTransactionManagement(proxyTargetClass = true)
    static class Application {
    }

    /** The application and the autoconfiguration; the caller adds the beans with listener methods. */
    static ApplicationContextRunner annotationTier() {
        return new ApplicationContextRunner()
                .withUserConfiguration(Application.class)
                .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class));
    }

}
