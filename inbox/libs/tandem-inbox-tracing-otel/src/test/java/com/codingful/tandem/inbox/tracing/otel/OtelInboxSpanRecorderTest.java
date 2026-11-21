package com.codingful.tandem.inbox.tracing.otel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** {@link OtelInboxSpanRecorder} on the OpenTelemetry SDK, through {@code MarkInbox} (LLD-observability §4). */
class OtelInboxSpanRecorderTest {

    private final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    private final SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
    private final OpenTelemetrySdk openTelemetry = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
            .build();
    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
            .spans(new OtelInboxSpanRecorder(openTelemetry))
            .build();

    @AfterEach
    void close() {
        tracerProvider.close();
    }

    /** The headers a producer's span propagates, as Tandem writes them on the record. */
    private Map<String, String> producerContext(Span producer) {
        Map<String, String> headers = new HashMap<>();
        openTelemetry.getPropagators().getTextMapPropagator()
                .inject(Context.root().with(producer), headers, (carrier, key, value) -> carrier.put(key, value));
        return headers;
    }

    private static InboxEvent event(long id, Map<String, String> traceHeaders) {
        return event(id, 40 + id, traceHeaders);
    }

    private static InboxEvent event(long id, long offset, Map<String, String> traceHeaders) {
        return new InboxEvent("orders-service", id, "order-1", "orders", new Position(2, offset),
                Instant.now(), traceHeaders);
    }

    private static String attribute(SpanData span, String key) {
        Object value = span.getAttributes().asMap().get(AttributeKey.stringKey(key));
        if (value == null) {
            value = span.getAttributes().asMap().get(AttributeKey.longKey(key));
        }
        return value == null ? null : value.toString();
    }

    @Test
    void theSpanIsAChildOfTheRecordsContextWithEveryAttribute() {
        Span producer = openTelemetry.getTracer("test").spanBuilder("producer").startSpan();
        Map<String, String> headers = producerContext(producer);
        headers.put("correlation-id", "corr-7");
        producer.end();

        transactions.run(() -> inbox.apply(event(5, headers), () -> { }));

        SpanData span = exporter.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals("tandem.inbox.apply")).findFirst().orElseThrow();
        assertThat(span.getKind()).isEqualTo(SpanKind.CONSUMER);
        assertThat(span.getParentSpanId()).isEqualTo(producer.getSpanContext().getSpanId());
        assertThat(span.getTraceId()).isEqualTo(producer.getSpanContext().getTraceId());
        assertThat(span.getInstrumentationScopeInfo().getName()).isEqualTo("com.codingful.tandem.inbox");
        assertThat(attribute(span, "tandem.inbox.consumer")).isEqualTo("billing");
        assertThat(attribute(span, "tandem.inbox.source")).isEqualTo("orders-service");
        assertThat(attribute(span, "tandem.inbox.event_id")).isEqualTo("5");
        assertThat(attribute(span, "tandem.inbox.subject")).isEqualTo("order-1");
        assertThat(attribute(span, "tandem.inbox.stream")).isEqualTo("orders");
        assertThat(attribute(span, "tandem.inbox.partition")).isEqualTo("2");
        assertThat(attribute(span, "tandem.inbox.offset")).isEqualTo("45");
        assertThat(attribute(span, "tandem.inbox.correlation_id")).isEqualTo("corr-7");
        assertThat(attribute(span, "tandem.inbox.outcome")).isEqualTo("applied");
    }

    @Test
    void eachOutcomeIsRecorded() {
        Span producer = openTelemetry.getTracer("test").spanBuilder("producer").startSpan();
        Map<String, String> headers = producerContext(producer);
        producer.end();
        transactions.run(() -> inbox.apply(event(5, headers), () -> { }));
        transactions.run(() -> inbox.apply(event(5, headers), () -> { }));
        transactions.run(() -> inbox.apply(event(3, 99, headers), () -> { }));   // late, at a new offset

        assertThat(exporter.getFinishedSpanItems()).filteredOn(s -> s.getName().equals("tandem.inbox.apply"))
                .extracting(s -> attribute(s, "tandem.inbox.outcome"))
                .containsExactly("applied", "duplicate", "order_violation");
    }

    @Test
    void aFailureRecordsItsTypeAndNeverItsMessage() {
        Span producer = openTelemetry.getTracer("test").spanBuilder("producer").startSpan();
        Map<String, String> headers = producerContext(producer);
        producer.end();

        assertThatThrownBy(() -> transactions.run(() -> inbox.apply(event(5, headers), () -> {
            throw new IllegalStateException("card 4111 1111 1111 1111 rejected");
        }))).isInstanceOf(IllegalStateException.class);

        SpanData span = exporter.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals("tandem.inbox.apply")).findFirst().orElseThrow();
        assertThat(attribute(span, "tandem.inbox.outcome")).isEqualTo("failed");
        assertThat(attribute(span, "exception.type")).isEqualTo("java.lang.IllegalStateException");
        assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(span.getStatus().getDescription()).isEmpty();
        assertThat(span.getEvents()).isEmpty();
        assertThat(span.getAttributes().toString()).doesNotContain("4111");
    }

    @Test
    void noSpanWithoutAReadableParent() {
        transactions.run(() -> inbox.apply(event(5, Map.of()), () -> { }));
        transactions.run(() -> inbox.apply(event(6, Map.of("traceparent", "not-a-traceparent")), () -> { }));

        assertThat(exporter.getFinishedSpanItems()).isEmpty();
    }

    @Test
    void aSpanTheHandlerOpensIsAChildOfTheInboxsSpan() {
        Span producer = openTelemetry.getTracer("test").spanBuilder("producer").startSpan();
        Map<String, String> headers = producerContext(producer);
        producer.end();

        transactions.run(() -> inbox.apply(event(5, headers), () ->
                openTelemetry.getTracer("handler").spanBuilder("write-own-outbox").startSpan().end()));

        List<SpanData> spans = exporter.getFinishedSpanItems();
        SpanData apply = spans.stream().filter(s -> s.getName().equals("tandem.inbox.apply")).findFirst().orElseThrow();
        SpanData own = spans.stream().filter(s -> s.getName().equals("write-own-outbox")).findFirst().orElseThrow();
        assertThat(own.getParentSpanId()).isEqualTo(apply.getSpanId());
        assertThat(Span.current().getSpanContext().isValid()).as("the scope was closed").isFalse();
    }
}
