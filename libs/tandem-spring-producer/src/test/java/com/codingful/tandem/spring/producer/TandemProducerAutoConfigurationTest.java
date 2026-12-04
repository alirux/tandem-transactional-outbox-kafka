package com.codingful.tandem.spring.producer;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.PayloadSerializer;
import com.codingful.tandem.core.port.TracePropagator;
import com.codingful.tandem.test.InMemoryOutbox;
import com.codingful.tandem.test.spring.OptionalLibraryConditions;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Wiring tests for the write-side autoconfiguration (LLD-spring-config §4.3): no database is touched —
 * a {@link NoopDataSource} satisfies the presence condition and an {@link InMemoryOutbox} stands in as
 * the real write-side, so the JDBC bean (and its bucket-count guard) never runs. The real JDBC path is
 * covered by the integration tests.
 */
class TandemProducerAutoConfigurationTest {

    private record OrderPlaced(String orderId) {
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TandemProducerAutoConfiguration.class));

    /**
     * The write side is imported by applications that have none of the libraries its optional beans are
     * about, and there it must start without a word: a condition naming one of their types by class
     * literal is evaluated correctly, yet cannot be read reflectively, and Spring logs a warning for each
     * one at every start.
     */
    @Test
    void GIVEN_an_application_without_tracing_jackson_or_aspectj_WHEN_the_write_sides_bean_conditions_are_read_THEN_every_one_is_readable() {
        assertThat(OptionalLibraryConditions.unreadableWithout(TandemProducerAutoConfiguration.class,
                "io.micrometer.tracing.", "com.fasterxml.jackson.databind.", "tools.jackson.", "org.aspectj."))
                .isEmpty();
    }

    @Test
    void GIVEN_no_datasource_WHEN_the_context_starts_THEN_no_write_side_is_contributed() {
        runner.run(context -> assertThat(context).doesNotHaveBean(OutboxRepository.class));
    }

    @Test
    void GIVEN_a_user_supplied_repository_WHEN_the_context_starts_THEN_it_replaces_the_autoconfigured_one() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context.getBean(OutboxRepository.class)).isInstanceOf(InMemoryOutbox.class));
    }

    @Test
    void GIVEN_a_configured_bucket_count_WHEN_the_context_starts_THEN_it_is_bound() {
        int buckets = 512;
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withPropertyValues("tandem.outbox.bucket-count=" + buckets)
                .run(context -> assertThat(context.getBean(TandemOutboxProperties.class).bucketCount())
                        .isEqualTo(buckets));
    }

    @Test
    void GIVEN_no_bucket_count_property_WHEN_the_context_starts_THEN_the_contract_default_applies() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context.getBean(TandemOutboxProperties.class).bucketCount())
                        .isEqualTo(256));
    }

    @Test
    void GIVEN_jackson_on_the_classpath_WHEN_the_context_starts_THEN_a_jackson_serializer_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context.getBean(PayloadSerializer.class))
                        .isInstanceOf(JacksonPayloadSerializer.class));
    }

    @Test
    void GIVEN_the_applications_own_object_mapper_WHEN_an_object_payload_is_serialized_THEN_that_mapper_writes_it() {
        ObjectMapper applicationMapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(ObjectMapper.class, () -> applicationMapper)
                .run(context -> assertThat(new String(context.getBean(PayloadSerializer.class)
                        .serialize(new OrderPlaced("order-42")), StandardCharsets.UTF_8))
                        .isEqualTo("{\"order_id\":\"order-42\"}"));
    }

    @Test
    void GIVEN_two_object_mappers_and_none_primary_WHEN_the_context_starts_THEN_it_starts_and_a_plain_mapper_writes_payloads() {
        // An application with a JSON and an XML mapper is an ordinary one, and one that only ever writes
        // byte[] payloads must not fail to start over a mapper it never uses.
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        Logger logger = (Logger) LoggerFactory.getLogger(JacksonPayloadSerializers.class);
        logs.start();
        logger.addAppender(logs);
        try {
            runner.withBean(DataSource.class, NoopDataSource::new)
                    .withBean(OutboxRepository.class, InMemoryOutbox::new)
                    .withBean("jsonMapper", ObjectMapper.class,
                            () -> new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE))
                    .withBean("xmlMapper", ObjectMapper.class, ObjectMapper::new)
                    .run(context -> {
                        assertThat(new String(context.getBean(PayloadSerializer.class)
                                .serialize(new OrderPlaced("order-42")), StandardCharsets.UTF_8))
                                .isEqualTo("{\"orderId\":\"order-42\"}");
                        assertThat(logs.list).singleElement().satisfies(event -> {
                            assertThat(event.getLevel()).isEqualTo(Level.WARN);
                            assertThat(event.getFormattedMessage()).contains("jsonMapper", "xmlMapper");
                        });
                    });
        } finally {
            logger.detachAppender(logs);
        }
    }

    @Test
    void GIVEN_no_jackson_of_either_generation_WHEN_the_context_starts_THEN_no_serializer_is_contributed() {
        runner.withClassLoader(new FilteredClassLoader("com.fasterxml.jackson.databind.", "tools.jackson.databind."))
                .withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context).doesNotHaveBean(PayloadSerializer.class));
    }

    @Test
    void GIVEN_a_user_supplied_serializer_WHEN_the_context_starts_THEN_it_replaces_the_autoconfigured_one() {
        PayloadSerializer custom = new PayloadSerializer() {
            @Override
            public byte[] serialize(Object payload) {
                return new byte[0];
            }

            @Override
            public String contentType() {
                return "application/x-custom";
            }
        };
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(PayloadSerializer.class, () -> custom)
                .run(context -> assertThat(context.getBean(PayloadSerializer.class)).isSameAs(custom));
    }

    @Test
    void GIVEN_a_transaction_manager_WHEN_the_context_starts_THEN_the_template_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(PlatformTransactionManager.class, () -> new DataSourceTransactionManager(new NoopDataSource()))
                .run(context -> assertThat(context).hasSingleBean(TransactionalOutboxTemplate.class));
    }

    @Test
    void GIVEN_two_transaction_managers_and_no_primary_WHEN_the_context_starts_THEN_it_starts_without_a_template() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean("domainTx", PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(new NoopDataSource()))
                .withBean("ordersTx", PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(new NoopDataSource()))
                .run(context -> assertThat(context).hasNotFailed()
                        .doesNotHaveBean(TransactionalOutboxTemplate.class));
    }

    @Test
    void GIVEN_two_transaction_managers_one_primary_WHEN_the_context_starts_THEN_the_template_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean("domainTx", PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(new NoopDataSource()), definition -> definition.setPrimary(true))
                .withBean("ordersTx", PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(new NoopDataSource()))
                .run(context -> assertThat(context).hasSingleBean(TransactionalOutboxTemplate.class));
    }

    @Test
    void GIVEN_no_transaction_manager_WHEN_the_context_starts_THEN_no_template_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context).doesNotHaveBean(TransactionalOutboxTemplate.class));
    }

    @Test
    void GIVEN_aspectj_on_the_classpath_WHEN_the_context_starts_THEN_the_annotation_aspect_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context).hasSingleBean(TransactionalOutboxAspect.class));
    }

    @Test
    void GIVEN_the_write_side_WHEN_the_context_starts_THEN_the_events_tier_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> {
                    assertThat(context).hasSingleBean(OutboxEventListener.class);
                    assertThat(context).hasSingleBean(OutboxEventMapperRegistry.class);
                });
    }

    @Test
    void GIVEN_tracing_not_enabled_WHEN_the_context_starts_THEN_no_trace_propagator_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context).doesNotHaveBean(TracePropagator.class));
    }

    @Test
    void GIVEN_an_application_running_a_tracer_WHEN_tracing_is_enabled_THEN_the_trace_context_and_the_correlation_id_are_both_captured() {
        TestTracing tracing = TestTracing.w3c();
        Tracer tracer = tracing.tracer();
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(Tracer.class, tracing::tracer)
                .withBean(Propagator.class, tracing::propagator)
                .withPropertyValues("tandem.tracing.enabled=true")
                .run(context -> {
                    Span span = tracer.nextSpan().name("business-operation").start();
                    Map<String, String> captured;
                    Tracer.SpanInScope scope = tracer.withSpan(span);
                    try {
                        MDC.put("correlationId", "corr-1");
                        captured = context.getBean(TracePropagator.class).capture();
                    } finally {
                        MDC.clear();
                        scope.close();
                        span.end();
                    }
                    // Both identifiers, from independent sources, on the one row (HLD-tracing.md §2).
                    // The traceparent's trailing flags byte is left unpinned — see
                    // MicrometerTracePropagatorTest for why it differs across the matrix's SDK versions.
                    assertThat(captured).containsEntry(TandemHeaders.CORRELATION_ID, "corr-1");
                    assertThat(captured.get(TandemHeaders.TRACEPARENT))
                            .startsWith("00-" + span.context().traceId() + "-" + span.context().spanId() + "-");
                });
    }

    @Test
    void GIVEN_an_application_running_a_tracer_WHEN_tracing_is_not_enabled_THEN_nothing_is_captured() {
        TestTracing tracing = TestTracing.w3c();
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(Tracer.class, tracing::tracer)
                .withBean(Propagator.class, tracing::propagator)
                .run(context -> assertThat(context).doesNotHaveBean(TracePropagator.class));
    }

    /**
     * With no tracing library available the write side must still work, falling back to correlation-id
     * capture. Note the limit of this test: {@link FilteredClassLoader} only makes the classpath
     * <i>checks</i> fail, while the configuration class itself is still loaded by the parent loader — so
     * it pins the conditional back-off, and does <b>not</b> catch an optional type leaking into a
     * {@code @Bean} method's erased signature, which breaks context creation before any condition is
     * evaluated. Only a classpath genuinely without the library catches that, which is what
     * {@code tandem-sample-spring}'s smoke integration test is (it has neither Micrometer Tracing nor a
     * reason to).
     */
    @Test
    void GIVEN_an_application_without_any_tracing_library_WHEN_the_context_starts_THEN_the_write_side_still_works() {
        runner.withClassLoader(new FilteredClassLoader(Tracer.class, Propagator.class))
                .withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withPropertyValues("tandem.tracing.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(TracePropagator.class))
                            .isInstanceOf(MdcCorrelationTracePropagator.class);
                });
    }

    @Test
    void GIVEN_a_tracer_with_no_propagator_WHEN_tracing_is_enabled_THEN_capture_falls_back_to_the_correlation_id() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(Tracer.class, () -> TestTracing.w3c().tracer())
                .withPropertyValues("tandem.tracing.enabled=true")
                .run(context -> assertThat(context.getBean(TracePropagator.class))
                        .isInstanceOf(MdcCorrelationTracePropagator.class));
    }

    @Test
    void GIVEN_tracing_enabled_WHEN_the_context_starts_THEN_an_mdc_correlation_propagator_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withPropertyValues("tandem.tracing.enabled=true")
                .run(context -> assertThat(context.getBean(TracePropagator.class))
                        .isInstanceOf(MdcCorrelationTracePropagator.class));
    }

    @Test
    void GIVEN_a_configured_mdc_key_WHEN_the_context_starts_THEN_it_is_bound() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withPropertyValues("tandem.tracing.enabled=true", "tandem.tracing.correlation-id-mdc-key=reqId")
                .run(context -> assertThat(context.getBean(TandemTracingProperties.class).correlationIdMdcKey())
                        .isEqualTo("reqId"));
    }

    @Test
    void GIVEN_a_user_supplied_trace_propagator_WHEN_tracing_is_enabled_THEN_it_replaces_the_autoconfigured_one() {
        TracePropagator custom = new TracePropagator() {
        };
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .withBean(TracePropagator.class, () -> custom)
                .withPropertyValues("tandem.tracing.enabled=true")
                .run(context -> assertThat(context.getBean(TracePropagator.class)).isSameAs(custom));
    }

    private static class ParentManager {
    }

    private static final class ChildManager extends ParentManager {
    }

    @Test
    void GIVEN_a_manager_extending_a_named_class_WHEN_recognised_by_that_name_THEN_subclasses_count_and_parents_of_it_do_not() {
        assertThat(TandemProducerAutoConfiguration.isOrExtends(new ChildManager(), ParentManager.class.getName()))
                .isTrue();
        assertThat(TandemProducerAutoConfiguration.isOrExtends(new ParentManager(), ChildManager.class.getName()))
                .isFalse();
    }

    @Test
    void GIVEN_a_user_supplied_repository_WHEN_the_context_starts_THEN_no_transaction_guard_is_contributed() {
        runner.withBean(DataSource.class, NoopDataSource::new)
                .withBean(OutboxRepository.class, InMemoryOutbox::new)
                .run(context -> assertThat(context).doesNotHaveBean(TransactionBindingGuard.class));
    }
}
