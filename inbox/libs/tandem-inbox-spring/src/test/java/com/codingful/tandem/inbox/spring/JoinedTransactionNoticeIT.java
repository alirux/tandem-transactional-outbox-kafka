package com.codingful.tandem.inbox.spring;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.codingful.tandem.inbox.spring.FakeTransport.Listens;
import com.codingful.tandem.inbox.spring.FakeTransport.Msg;
import com.codingful.tandem.inbox.test.TandemInboxTestContainer;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

/** The hint for a listener that joins an open transaction on MySQL (LLD-spring §2.5), on real databases. */
@Tag("integration")
@Tag("mysql")
class JoinedTransactionNoticeIT {

    private static final String HINT = "joined a transaction already open";

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement(proxyTargetClass = true)
    static class Application {
    }

    static class Handlers {
        @Listens
        @TransactionalInbox
        public void first(Msg msg) {
        }

        @Listens
        @TransactionalInbox
        public void second(Msg msg) {
        }
    }

    /** What a scenario acts on: the listeners, a transaction around them, and the level of the logger. */
    private record Scene(Handlers handlers, TransactionTemplate around, Logger logger) {
        void joined(Consumer<Msg> listener) {
            around.executeWithoutResult(status -> listener.accept(message()));
        }
    }

    private static Msg message() {
        return new Msg(UUID.randomUUID().toString(), 1L);
    }

    private static DataSource mysql() {
        var mysql = TandemInboxTestContainer.mysql();
        return new DriverManagerDataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    /** Runs the scenario with {@code DEBUG} on and returns the hints it logged. */
    private static List<String> hints(DataSource dataSource, int isolation, Consumer<Scene> scenario) {
        return hints(dataSource, isolation, new Handlers(), scenario);
    }

    private static List<String> hints(DataSource dataSource, int isolation, Handlers handlers,
            Consumer<Scene> scenario) {
        Logger logger = (Logger) LoggerFactory.getLogger("com.codingful.tandem.inbox.spring");
        ListAppender<ILoggingEvent> lines = new ListAppender<>();
        lines.start();
        Level before = logger.getLevel();
        logger.addAppender(lines);
        logger.setLevel(Level.DEBUG);
        try {
            new ApplicationContextRunner()
                    .withUserConfiguration(Application.class)
                    .withConfiguration(AutoConfigurations.of(TandemInboxAutoConfiguration.class))
                    .withBean(DataSource.class, () -> dataSource)
                    .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(dataSource))
                    .withBean(FakeTransport.class)
                    .withBean(Handlers.class, () -> handlers)
                    .run(context -> {
                        TransactionTemplate around = new TransactionTemplate(
                                context.getBean(PlatformTransactionManager.class));
                        around.setIsolationLevel(isolation);
                        scenario.accept(new Scene(context.getBean(Handlers.class), around, logger));
                    });
        } finally {
            logger.detachAppender(lines);
            logger.setLevel(before);
        }
        return lines.list.stream().map(ILoggingEvent::getFormattedMessage).filter(line -> line.contains(HINT))
                .toList();
    }

    @Test
    void GIVEN_listeners_inside_an_open_transaction_WHEN_events_keep_coming_THEN_each_listener_is_named_once() {
        List<String> hints = hints(mysql(), TransactionDefinition.ISOLATION_DEFAULT, scene -> {
            scene.joined(scene.handlers()::first);
            scene.joined(scene.handlers()::first);
            scene.joined(scene.handlers()::second);
        });

        assertThat(hints).hasSize(2);
        assertThat(hints.get(0)).endsWith("Handlers.first");
        assertThat(hints.get(1)).endsWith("Handlers.second");
    }

    @Test
    void GIVEN_a_listener_that_opens_its_own_transaction_WHEN_an_event_comes_THEN_nothing_is_said() {
        assertThat(hints(mysql(), TransactionDefinition.ISOLATION_DEFAULT,
                scene -> scene.handlers().first(message()))).isEmpty();
    }

    @Test
    void GIVEN_an_open_transaction_that_sees_the_latest_commits_WHEN_a_listener_joins_it_THEN_nothing_is_said() {
        assertThat(hints(mysql(), TransactionDefinition.ISOLATION_READ_COMMITTED,
                scene -> scene.joined(scene.handlers()::first))).isEmpty();
    }

    @Test
    void GIVEN_the_same_isolation_on_postgresql_WHEN_a_listener_joins_the_transaction_THEN_nothing_is_said() {
        assertThat(hints(TandemInboxTestContainer.dataSource(), TransactionDefinition.ISOLATION_REPEATABLE_READ,
                scene -> scene.joined(scene.handlers()::first))).isEmpty();
    }

    @Test
    void GIVEN_debug_turned_on_after_the_first_event_WHEN_the_next_one_comes_THEN_the_listener_is_still_named() {
        List<String> hints = hints(mysql(), TransactionDefinition.ISOLATION_DEFAULT, scene -> {
            scene.logger().setLevel(Level.INFO);
            scene.joined(scene.handlers()::first);
            scene.logger().setLevel(Level.DEBUG);
            scene.joined(scene.handlers()::first);
        });

        assertThat(hints).hasSize(1);
    }

    @Test
    void GIVEN_a_connection_that_cannot_tell_its_isolation_WHEN_a_listener_joins_THEN_the_event_is_still_handled() {
        AtomicInteger refused = new AtomicInteger();
        AtomicInteger handled = new AtomicInteger();
        Handlers handlers = new Handlers() {
            @Override
            @Listens
            @TransactionalInbox
            public void first(Msg msg) {
                handled.incrementAndGet();
            }
        };

        List<String> hints = hints(withoutIsolation(mysql(), refused), TransactionDefinition.ISOLATION_DEFAULT,
                handlers, scene -> scene.joined(scene.handlers()::first));

        assertThat(refused).hasPositiveValue();
        assertThat(handled).hasValue(1);
        assertThat(hints).isEmpty();
    }

    /** The database behind connections that fail when asked for their isolation, and count it. */
    private static DataSource withoutIsolation(DataSource target, AtomicInteger refused) {
        return new DelegatingDataSource(target) {
            @Override
            public Connection getConnection() throws SQLException {
                Connection real = super.getConnection();
                return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                        new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                            if (method.getName().equals("getTransactionIsolation")) {
                                refused.incrementAndGet();
                                throw new SQLException("isolation not available");
                            }
                            try {
                                return method.invoke(real, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
    }
}
