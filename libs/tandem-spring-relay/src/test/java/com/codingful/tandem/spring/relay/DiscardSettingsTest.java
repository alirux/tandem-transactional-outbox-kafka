package com.codingful.tandem.spring.relay;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.OutboxStore;
import com.codingful.tandem.jdbc.FailureDecision;
import com.codingful.tandem.jdbc.FailureHandler;
import com.codingful.tandem.jdbc.RelayConfig;
import com.codingful.tandem.jdbc.RelayControlSource;
import com.codingful.tandem.jdbc.WorkerPool;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.RecordingDispatcher;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.io.ByteArrayResource;

/**
 * Who decides about an undeliverable event in a Spring application (LLD-failure-handler §9): each test runs the
 * autoconfigured pool on an in-memory outbox and looks at what became of the event, so it needs no Docker and runs on
 * every Spring generation. The configuration is real YAML, because what a key set to {@code null} binds to depends on
 * the loader of the Boot line.
 */
class DiscardSettingsTest {

    private static final String LISTED = "ActivityNote";
    private static final String BASE = """
            tandem:
              relay:
                discard:
                  aggregate-types: [ActivityNote]
            """;

    private final InMemoryOutbox outbox = new InMemoryOutbox();
    private final RecordingDispatcher broker = new RecordingDispatcher();

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemRelayAutoConfiguration.class))
            .withBean(DataSource.class, NoopDataSource::new)
            .withBean(OutboxStore.class, () -> outbox)
            .withBean(OutboxDispatcher.class, () -> broker)
            .withBean(RelayControlSource.class, () -> RelayControlSource.NOOP)
            .withUserConfiguration(TandemRelayAutoConfigurationTest.UnstartedLifecycle.class);

    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger(TandemRelayAutoConfiguration.class);

    @BeforeEach
    void captureLogs() {
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void releaseLogs() {
        logger.detachAppender(logs);
    }

    @Test
    void GIVEN_an_application_that_configures_nothing_WHEN_an_event_cannot_be_delivered_THEN_it_blocks_its_aggregate() {
        runner.run(context -> {
            assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.FAILED);
            assertThat(logs.list).isEmpty();
        });
    }

    @Test
    void GIVEN_a_listed_type_WHEN_its_event_cannot_be_delivered_THEN_it_is_discarded_and_the_next_one_goes_out() {
        runner.withInitializer(yaml(BASE)).run(context -> {
            assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.DISCARDED);
            assertThat(outbox.byId(2).status()).isEqualTo(OutboxStatus.DONE);
            assertThat(logs.list).isEmpty();
        });
    }

    @Test
    void GIVEN_a_listed_type_WHEN_an_event_of_another_type_cannot_be_delivered_THEN_it_blocks_its_aggregate() {
        runner.withInitializer(yaml(BASE)).run(context ->
                assertThat(outcomeOfAnUndeliverable("Order", context).status()).isEqualTo(OutboxStatus.FAILED));
    }

    @Test
    void GIVEN_a_handler_of_the_application_WHEN_an_event_cannot_be_delivered_THEN_the_handler_decides_without_a_warning() {
        runner.withBean(FailureHandler.class, () -> failure -> FailureDecision.discard("not worth waiting for"))
                .run(context -> {
                    OutboxRecord row = outcomeOfAnUndeliverable("Order", context);

                    assertThat(row.status()).isEqualTo(OutboxStatus.DISCARDED);
                    assertThat(row.discardReason()).endsWith("not worth waiting for");
                    assertThat(logs.list).isEmpty();
                });
    }

    @Test
    void GIVEN_a_handler_of_the_application_and_a_listed_type_WHEN_the_relay_starts_THEN_the_handler_decides_alone_and_a_warning_says_so() {
        FailureHandler blockEverything = failure -> FailureDecision.block();

        runner.withInitializer(yaml(BASE)).withBean(FailureHandler.class, () -> blockEverything).run(context -> {
            assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.FAILED);
            assertThat(logs.list).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage()).contains("tandem.relay.discard.aggregate-types",
                        "handler:" + blockEverything.getClass().getName(), "aggregateTypes:[" + LISTED + "]");
            });
        });
    }

    @Test
    void GIVEN_two_handlers_of_the_application_WHEN_neither_is_primary_THEN_the_start_fails_naming_both() {
        runner.withUserConfiguration(TwoHandlers.class).run(context -> assertThat(context).getFailure().rootCause()
                .hasMessageContaining("notesHandler").hasMessageContaining("ordersHandler"));
    }

    @Test
    void GIVEN_a_blank_type_in_the_list_WHEN_the_relay_starts_THEN_the_start_fails() {
        runner.withInitializer(yaml("tandem.relay.discard.aggregate-types: [ActivityNote, ' ']")).run(context ->
                assertThat(context).getFailure().rootCause().isInstanceOf(IllegalArgumentException.class));
    }

    @Test
    void GIVEN_a_listed_type_WHEN_a_profile_clears_the_list_with_null_THEN_nothing_is_discarded() {
        runner.withInitializer(yaml(BASE, "tandem.relay.discard.aggregate-types: null")).run(context ->
                assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.FAILED));
    }

    @Test
    void GIVEN_a_listed_type_WHEN_a_profile_empties_the_list_THEN_nothing_is_discarded() {
        runner.withInitializer(yaml(BASE, "tandem.relay.discard.aggregate-types: []")).run(context ->
                assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.FAILED));
    }

    @Test
    void GIVEN_only_the_limits_of_the_guard_WHEN_an_event_cannot_be_delivered_THEN_they_reach_the_engine_and_nothing_is_discarded() {
        runner.withInitializer(yaml("""
                tandem.relay.discard:
                  guard-limit: 3
                  guard-window: 20s
                """)).run(context -> {
                    RelayConfig config = context.getBean(RelayConfig.class);
                    assertThat(config.discardGuardLimit()).isEqualTo(3);
                    assertThat(config.discardGuardWindow()).isEqualTo(Duration.ofSeconds(20));
                    assertThat(outcomeOfAnUndeliverable(LISTED, context).status()).isEqualTo(OutboxStatus.FAILED);
                });
    }

    /** Runs the wired pool on an event the broker refuses for what it is, followed by a good one of its aggregate. */
    private OutboxRecord outcomeOfAnUndeliverable(String aggregateType, ConfigurableApplicationContext context)
            throws InterruptedException {
        outbox.insertAll(List.of(event(aggregateType, 1), event(aggregateType, 2)));
        broker.failRecord(1, OutboxDispatchException.messageFault("too large"));
        WorkerPool pool = context.getBean(WorkerPool.class);
        pool.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!settled() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
        } finally {
            pool.stop();
        }
        assertThat(settled()).as("the event was judged").isTrue();
        return outbox.byId(1);
    }

    private boolean settled() {
        return switch (outbox.byId(1).status()) {
            case FAILED -> true;
            case DISCARDED -> outbox.byId(2).status() == OutboxStatus.DONE;
            default -> false;
        };
    }

    private static OutboxMessage event(String aggregateType, long seq) {
        return OutboxMessage.builder().aggregateType(aggregateType).aggregateId("a-1").seq(seq)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
    }

    /** Loads each document as Spring Boot loads a file, a later one taking precedence as a profile's does. */
    private static ApplicationContextInitializer<ConfigurableApplicationContext> yaml(String... documents) {
        return context -> {
            MutablePropertySources sources = context.getEnvironment().getPropertySources();
            for (int i = 0; i < documents.length; i++) {
                try {
                    new YamlPropertySourceLoader().load("application-" + i + ".yml",
                            new ByteArrayResource(documents[i].getBytes(StandardCharsets.UTF_8))).forEach(sources::addFirst);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoHandlers {

        @Bean
        FailureHandler notesHandler() {
            return failure -> FailureDecision.block();
        }

        @Bean
        FailureHandler ordersHandler() {
            return failure -> FailureDecision.block();
        }
    }
}
