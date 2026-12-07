package com.codingful.tandem.spring.modulith;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.PayloadSerializer;
import com.codingful.tandem.spring.producer.OutboxEventMapper;
import com.codingful.tandem.spring.producer.TandemProducerAutoConfiguration;
import com.codingful.tandem.test.InMemoryOutbox;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.ContextConsumer;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.modulith.events.EventExternalizationConfiguration;
import org.springframework.modulith.events.RoutingTarget;
import org.springframework.modulith.events.config.EventExternalizationAutoConfiguration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The recorder in a real Spring context, with Spring Modulith's own externalization autoconfiguration
 * deciding what is selected and where it goes, and an {@link InMemoryOutbox} as the outbox
 * (HLD-spring-modulith §5). That rows roll back with the business change, and that the relay publishes
 * them to the topic Modulith names, is the integration test's to show.
 */
class TandemModulithRecorderTest {

    private static final String ORDER_ID = "order-1";
    private static final String OTHER_ORDER_ID = "order-2";
    private static final String KEYS_BEAN = "keys";

    /** Modulith selects externalized events in the application's packages, which a Boot application registers. */
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(context -> AutoConfigurationPackages.register(
                    (BeanDefinitionRegistry) context.getBeanFactory(), getClass().getPackageName()))
            .withConfiguration(AutoConfigurations.of(EventExternalizationAutoConfiguration.class,
                    TandemProducerAutoConfiguration.class, TandemModulithAutoConfiguration.class))
            .withBean(DataSource.class, NoopDataSource::new)
            .withBean(OutboxRepository.class, InMemoryOutbox::new)
            .withBean(PlatformTransactionManager.class, StubTransactionManager::new)
            .withBean(PayloadSerializer.class, JsonStringPayloadSerializer::new);

    private final ApplicationContextRunner outboxMode =
            runner.withPropertyValues(TandemModulithAutoConfiguration.MODE + "=outbox");

    private final ListAppender<ILoggingEvent> logs = new ListAppender<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger(TandemModulithAutoConfiguration.class);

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
    void GIVEN_an_event_with_a_target_and_a_key_WHEN_it_is_published_in_a_transaction_THEN_one_row_carries_the_topic_the_key_and_the_event() {
        OrderCompleted event = new OrderCompleted(ORDER_ID);

        outboxMode.run(context -> {
            publishInTransaction(context, event);

            assertThat(rows(context)).singleElement().satisfies(row -> {
                assertThat(row.aggregateType()).isEqualTo("orders");
                assertThat(row.headers()).containsEntry(TandemHeaders.DESTINATION, row.aggregateType());
                assertThat(row.aggregateId().value()).isEqualTo(event.id());
                assertThat(row.type()).isEqualTo(OrderCompleted.class.getName());
                assertThat(row.hasSeq()).isFalse();
                assertThat(row.message().lockedWrite()).isFalse();
                assertThat(row.message().payload()).isEqualTo(JsonStringPayloadSerializer.bytesOf(event));
                assertThat(row.contentType()).isEqualTo(JsonStringPayloadSerializer.CONTENT_TYPE);
            });
        });
    }

    @Test
    void GIVEN_events_of_two_keys_WHEN_they_are_published_THEN_each_row_is_the_aggregate_of_its_key() {
        outboxMode.run(context -> {
            publishInTransaction(context, new OrderCompleted(ORDER_ID), new OrderCompleted(OTHER_ORDER_ID),
                    new OrderCompleted(ORDER_ID));

            assertThat(rows(context)).extracting(row -> row.aggregateId().value())
                    .containsExactly(ORDER_ID, OTHER_ORDER_ID, ORDER_ID);
        });
    }

    @Test
    void GIVEN_events_externalized_with_the_defaults_WHEN_they_are_published_THEN_each_is_an_aggregate_of_its_own_on_the_type_name() {
        outboxMode.run(context -> {
            publishInTransaction(context, new ShipmentScheduled(ORDER_ID), new ShipmentScheduled(ORDER_ID));

            List<OutboxRecord> rows = rows(context);
            assertThat(rows).extracting(OutboxRecord::aggregateType).containsOnly("ShipmentScheduled");
            assertThat(rows).extracting(row -> row.aggregateId().value()).doesNotHaveDuplicates()
                    .doesNotContain(ORDER_ID);
        });
    }

    @Test
    void GIVEN_an_event_modulith_does_not_select_WHEN_it_is_published_THEN_nothing_is_written() {
        outboxMode.run(context -> {
            publishInTransaction(context, new InternalNote(ORDER_ID));

            assertThat(rows(context)).isEmpty();
        });
    }

    @Test
    void GIVEN_a_selected_event_WHEN_it_is_published_outside_a_transaction_THEN_it_is_refused_and_nothing_is_written() {
        outboxMode.run(context -> {
            assertThatThrownBy(() -> context.publishEvent(new OrderCompleted(ORDER_ID)))
                    .isInstanceOf(OutboxInsertException.class);

            assertThat(rows(context)).isEmpty();
        });
    }

    @Test
    void GIVEN_an_event_both_modulith_and_a_tandem_mapper_select_WHEN_it_is_published_THEN_it_is_refused_rather_than_written_twice() {
        outboxMode.withBean(OrderCompletedMapper.class).run(context -> {
            assertThatThrownBy(() -> publishInTransaction(context, new OrderCompleted(ORDER_ID)))
                    .isInstanceOf(OutboxInsertException.class)
                    .hasMessageContaining(OrderCompleted.class.getName());

            assertThat(rows(context)).isEmpty();
        });
    }

    /** The application events tier writes an outbox message published as it is; Modulith's selection has no say. */
    @Test
    void GIVEN_a_configuration_selecting_every_event_WHEN_an_outbox_message_is_published_THEN_it_is_written_once_as_it_is() {
        OutboxMessage message = OutboxMessage.builder().aggregateType("Order").aggregateId(ORDER_ID).unsequenced()
                .payload(JsonStringPayloadSerializer.bytesOf(ORDER_ID)).build();

        outboxMode.withBean(EventExternalizationConfiguration.class, () -> EventExternalizationConfiguration
                        .externalizing().select(event -> true)
                        .routeAll(event -> RoutingTarget.forTarget("everything").withoutKey())
                        .build())
                .run(context -> {
                    publishInTransaction(context, message);

                    assertThat(rows(context)).singleElement()
                            .satisfies(row -> assertThat(row.message()).isEqualTo(message));
                });
    }

    @Test
    void GIVEN_a_configuration_with_a_mapping_and_headers_WHEN_an_event_is_published_THEN_the_row_holds_the_mapped_payload_and_the_present_headers() {
        Map<String, Object> headers = new HashMap<>();
        headers.put("tenant", 42);
        headers.put("absent", null);
        headers.put(TandemHeaders.DESTINATION, "elsewhere");
        String mapped = "mapped";

        outboxMode.withBean(EventExternalizationConfiguration.class, () -> EventExternalizationConfiguration
                        .externalizing().select(OrderCompleted.class::isInstance)
                        .mapping(OrderCompleted.class, event -> mapped)
                        .headers(OrderCompleted.class, event -> headers)
                        .route(OrderCompleted.class, event -> RoutingTarget.forTarget("orders").andKey(event.id()))
                        .build())
                .run(context -> {
                    publishInTransaction(context, new OrderCompleted(ORDER_ID));

                    assertThat(rows(context)).singleElement().satisfies(row -> {
                        assertThat(row.message().payload()).isEqualTo(JsonStringPayloadSerializer.bytesOf(mapped));
                        assertThat(row.headers()).containsEntry("tenant", String.valueOf(headers.get("tenant")))
                                .doesNotContainKey("absent")
                                .containsEntry(TandemHeaders.DESTINATION, row.aggregateType());
                    });
                });
    }

    @Test
    void GIVEN_a_configuration_mapping_an_event_to_a_spring_message_WHEN_it_is_published_THEN_it_is_refused() {
        outboxMode.withBean(EventExternalizationConfiguration.class, () -> EventExternalizationConfiguration
                        .externalizing().select(OrderCompleted.class::isInstance)
                        .mapping(OrderCompleted.class, event -> MessageBuilder.withPayload(event.id()).build())
                        .routeAll(event -> RoutingTarget.forTarget("orders").withoutKey())
                        .build())
                .run(context -> {
                    assertThatThrownBy(() -> publishInTransaction(context, new OrderCompleted(ORDER_ID)))
                            .isInstanceOf(OutboxInsertException.class)
                            .hasMessageContaining(OrderCompleted.class.getName());

                    assertThat(rows(context)).isEmpty();
                });
    }

    @Test
    void GIVEN_a_configuration_mapping_an_event_to_nothing_WHEN_it_is_published_THEN_it_is_refused() {
        outboxMode.withBean(EventExternalizationConfiguration.class, () -> EventExternalizationConfiguration
                        .externalizing().select(OrderCompleted.class::isInstance)
                        // The untyped mapping: the one taking a type falls back to the event on null.
                        .mapping(event -> null)
                        .routeAll(event -> RoutingTarget.forTarget("orders").withoutKey())
                        .build())
                .run(context -> {
                    assertThatThrownBy(() -> publishInTransaction(context, new OrderCompleted(ORDER_ID)))
                            .isInstanceOf(OutboxInsertException.class)
                            .hasMessageContaining(OrderCompleted.class.getName());

                    assertThat(rows(context)).isEmpty();
                });
    }

    /** A key expression may call a bean, as it may in Modulith's own transports (HLD-spring-modulith §5.2). */
    @Test
    void GIVEN_a_key_expression_that_calls_a_bean_WHEN_an_event_is_published_THEN_the_key_is_what_the_bean_returns() {
        Keys keys = new Keys();

        outboxMode.withBean(KEYS_BEAN, Keys.class, () -> keys)
                .withBean(EventExternalizationConfiguration.class, () -> EventExternalizationConfiguration
                        .externalizing().select(OrderCompleted.class::isInstance)
                        .routeAll(event -> RoutingTarget.forTarget("orders").andKey("#{@" + KEYS_BEAN + ".of(#this)}"))
                        .build())
                .run(context -> {
                    OrderCompleted event = new OrderCompleted(ORDER_ID);
                    publishInTransaction(context, event);

                    assertThat(rows(context)).singleElement()
                            .satisfies(row -> assertThat(row.aggregateId().value()).isEqualTo(keys.of(event)));
                });
    }

    @Test
    void GIVEN_locked_writes_turned_on_WHEN_an_event_is_published_THEN_its_row_asks_for_the_advisory_lock() {
        outboxMode.withPropertyValues("tandem.modulith.locked-write=true").run(context -> {
            publishInTransaction(context, new OrderCompleted(ORDER_ID));

            assertThat(rows(context)).singleElement().satisfies(row -> assertThat(row.message().lockedWrite()).isTrue());
        });
    }

    @Test
    void GIVEN_the_mode_left_at_modulith_default_WHEN_a_selected_event_is_published_THEN_tandem_writes_nothing() {
        runner.run(context -> {
            assertThat(context).doesNotHaveBean(TandemModulithEventRecorder.class);

            publishInTransaction(context, new OrderCompleted(ORDER_ID));

            assertThat(rows(context)).isEmpty();
        });
    }

    @Test
    void GIVEN_the_mode_left_at_modulith_default_WHEN_the_context_starts_THEN_one_warning_names_the_setting_that_turns_tandem_on() {
        runner.run(context -> assertThat(logs.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains(TandemModulithAutoConfiguration.MODE + "=outbox");
        }));
    }

    @Test
    void GIVEN_outbox_mode_WHEN_the_context_starts_THEN_nothing_is_warned() {
        outboxMode.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(logs.list).isEmpty();
        });
    }

    @Test
    void GIVEN_modulith_externalization_switched_off_WHEN_the_context_starts_THEN_there_is_no_recorder() {
        outboxMode.withPropertyValues("spring.modulith.events.externalization.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(TandemModulithEventRecorder.class));
    }

    /** Modulith's externalization autoconfiguration is absent or excluded, so nothing says which events to write. */
    @Test
    void GIVEN_outbox_mode_without_modulith_externalization_configured_WHEN_the_context_starts_THEN_it_fails_naming_what_is_missing() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TandemProducerAutoConfiguration.class,
                        TandemModulithAutoConfiguration.class))
                .withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(PayloadSerializer.class, JsonStringPayloadSerializer::new)
                .withPropertyValues(TandemModulithAutoConfiguration.MODE + "=outbox")
                .run(context -> assertThat(context).getFailure()
                        .rootCause().isInstanceOf(TandemConfigurationException.class)
                        .hasMessageContaining(EventExternalizationConfiguration.class.getSimpleName()));
    }

    @Test
    void GIVEN_outbox_mode_without_a_tandem_write_side_WHEN_the_context_starts_THEN_it_fails() {
        new ApplicationContextRunner()
                .withInitializer(context -> AutoConfigurationPackages.register(
                        (BeanDefinitionRegistry) context.getBeanFactory(), getClass().getPackageName()))
                .withConfiguration(AutoConfigurations.of(EventExternalizationAutoConfiguration.class,
                        TandemProducerAutoConfiguration.class, TandemModulithAutoConfiguration.class))
                .withBean(PayloadSerializer.class, JsonStringPayloadSerializer::new)
                .withPropertyValues(TandemModulithAutoConfiguration.MODE + "=outbox")
                .run(failsWith(TandemConfigurationException.class));
    }

    /** Without Jackson the write side contributes no serializer, and the application declared none. */
    @Test
    void GIVEN_outbox_mode_without_a_payload_serializer_WHEN_the_context_starts_THEN_it_fails() {
        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader("tools.jackson", "com.fasterxml.jackson.databind"))
                .withInitializer(context -> AutoConfigurationPackages.register(
                        (BeanDefinitionRegistry) context.getBeanFactory(), getClass().getPackageName()))
                .withConfiguration(AutoConfigurations.of(EventExternalizationAutoConfiguration.class,
                        TandemProducerAutoConfiguration.class, TandemModulithAutoConfiguration.class))
                .withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withPropertyValues(TandemModulithAutoConfiguration.MODE + "=outbox")
                .run(failsWith(TandemConfigurationException.class));
    }

    @Test
    void GIVEN_another_outbox_provider_for_modulith_WHEN_the_context_starts_THEN_it_fails_naming_it() {
        outboxMode.withBean(org.springframework.modulith.events.namastack.NamastackOutboxEventRecorder.class)
                .run(context -> assertThat(context).getFailure()
                        .rootCause().isInstanceOf(TandemConfigurationException.class)
                        .hasMessageContaining(
                                org.springframework.modulith.events.namastack.NamastackOutboxEventRecorder.class.getName()));
    }

    @Test
    void GIVEN_another_outbox_provider_listening_through_an_annotated_method_WHEN_the_context_starts_THEN_it_fails_naming_it() {
        outboxMode.withBean(org.springframework.modulith.events.jobrunr.JobRunrEventExternalizer.class)
                .run(context -> assertThat(context).getFailure()
                        .rootCause().isInstanceOf(TandemConfigurationException.class)
                        .hasMessageContaining(
                                org.springframework.modulith.events.jobrunr.JobRunrEventExternalizer.class.getName()));
    }

    private static ContextConsumer<AssertableApplicationContext> failsWith(Class<? extends Throwable> type) {
        return context -> assertThat(context).getFailure().rootCause().isInstanceOf(type);
    }

    private static void publishInTransaction(AssertableApplicationContext context, Object... events) {
        ApplicationEventPublisher publisher = context;
        new TransactionTemplate(context.getBean(PlatformTransactionManager.class)).executeWithoutResult(status -> {
            for (Object event : events) {
                publisher.publishEvent(event);
            }
        });
    }

    private static List<OutboxRecord> rows(AssertableApplicationContext context) {
        return ((InMemoryOutbox) context.getBean(OutboxRepository.class)).all();
    }

    /** The application events tier's mapper for an event Modulith also selects. */
    static final class OrderCompletedMapper implements OutboxEventMapper<OrderCompleted> {
        @Override
        public List<OutboxMessage> map(OrderCompleted event) {
            return List.of(OutboxMessage.builder().aggregateType("Order").aggregateId(event.id()).unsequenced()
                    .payload(JsonStringPayloadSerializer.bytesOf(event)).build());
        }
    }

    /** A bean a key expression calls. */
    public static final class Keys {
        public String of(OrderCompleted event) {
            return "key-of-" + event.id();
        }
    }
}
