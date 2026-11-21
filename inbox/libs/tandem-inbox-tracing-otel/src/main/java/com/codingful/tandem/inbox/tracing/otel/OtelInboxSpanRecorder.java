package com.codingful.tandem.inbox.tracing.otel;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.InboxSpanAttributes;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import java.util.Map;
import java.util.Objects;

/**
 * The {@link InboxSpanRecorder} on OpenTelemetry (HLD-observability §3, LLD-observability §4): one span
 * {@value InboxSpanAttributes#SPAN_NAME} of kind {@code CONSUMER} per {@code apply}, child of the trace
 * context in the record's headers, read with the application's own propagator. The handler runs inside
 * it, so a span the handler opens (an event it writes to its own outbox) continues the same trace.
 *
 * <pre>{@code
 * Inbox inbox = MarkInbox.builder("billing", store, transactions)
 *         .spans(new OtelInboxSpanRecorder(openTelemetry))
 *         .build();
 * }</pre>
 *
 * <p><b>An event with no trace context the propagator can read gets no span</b>, rather than a trace of
 * its own holding one consumer span, as Tandem's relay does. Attributes are the structural ids of
 * {@link InboxSpanAttributes} only: never the payload, another header value, or an exception's message.
 */
public final class OtelInboxSpanRecorder implements InboxSpanRecorder {

    /** The instrumentation scope of the tracer. */
    static final String INSTRUMENTATION_SCOPE = "com.codingful.tandem.inbox";

    /** Reads the trace headers of an event. */
    static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }

        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier == null ? null : carrier.get(key);
        }
    };

    private final Tracer tracer;
    private final TextMapPropagator propagator;

    /**
     * @param openTelemetry the application's OpenTelemetry: its tracer builds the span, its propagator
     *                      reads the parent in the format the application configured
     * @throws NullPointerException when {@code openTelemetry} is {@code null}
     */
    public OtelInboxSpanRecorder(OpenTelemetry openTelemetry) {
        Objects.requireNonNull(openTelemetry, "openTelemetry");
        this.tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE);
        this.propagator = openTelemetry.getPropagators().getTextMapPropagator();
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public InboxSpanRecorder.Span start(String consumer, InboxEvent event) {
        // From the root, not Context.current(): the parent is the record's, whatever the thread carries.
        Context parent = propagator.extract(Context.root(), event.traceHeaders(), GETTER);
        if (!io.opentelemetry.api.trace.Span.fromContext(parent).getSpanContext().isValid()) {
            return InboxSpanRecorder.Span.NOOP;
        }
        SpanBuilder builder = tracer.spanBuilder(InboxSpanAttributes.SPAN_NAME)
                .setParent(parent)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute(InboxSpanAttributes.CONSUMER, consumer)
                .setAttribute(InboxSpanAttributes.SOURCE, event.source())
                .setAttribute(InboxSpanAttributes.EVENT_ID, event.id())
                .setAttribute(InboxSpanAttributes.SUBJECT, event.aggregateId())
                .setAttribute(InboxSpanAttributes.STREAM, event.stream());
        Position position = event.position();
        if (position != null) {
            builder.setAttribute(InboxSpanAttributes.PARTITION, position.partition())
                    .setAttribute(InboxSpanAttributes.OFFSET, position.offset());
        }
        String correlationId = event.traceHeaders().get(InboxSpanAttributes.CORRELATION_ID_HEADER);
        if (correlationId != null) {
            builder.setAttribute(InboxSpanAttributes.CORRELATION_ID, correlationId);
        }
        // Fully qualified: the inherited InboxSpanRecorder.Span shadows OpenTelemetry's type of that name.
        io.opentelemetry.api.trace.Span span = builder.startSpan();
        return new InboxSpanRecorder.Span() {
            @Override
            public InboxSpanRecorder.Scope makeCurrent() {
                io.opentelemetry.context.Scope scope = span.makeCurrent();
                return scope::close;
            }

            @Override
            public void end(Outcome outcome) {
                span.setAttribute(InboxSpanAttributes.OUTCOME, InboxSpanAttributes.outcome(outcome));
                span.end();
            }

            @Override
            public void fail(Throwable failure) {
                span.setAttribute(InboxSpanAttributes.OUTCOME, InboxSpanAttributes.FAILED);
                span.setAttribute(InboxSpanAttributes.EXCEPTION_TYPE, failure.getClass().getName());
                span.setStatus(StatusCode.ERROR);
                span.end();
            }
        };
    }
}
