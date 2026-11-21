package com.codingful.tandem.inbox.benchmark.scenario;

import com.codingful.tandem.inbox.benchmark.EventSource;
import com.codingful.tandem.inbox.benchmark.Ledger;
import com.codingful.tandem.inbox.benchmark.Payloads;
import com.codingful.tandem.inbox.benchmark.Report;
import com.codingful.tandem.inbox.benchmark.Row;
import com.codingful.tandem.inbox.benchmark.Scenario;
import com.codingful.tandem.inbox.benchmark.ScenarioContext;
import com.codingful.tandem.inbox.benchmark.ScenarioResult;
import com.codingful.tandem.inbox.benchmark.producer.OrdersService;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code E4}: tracing on. Tandem's span on the producer (the trace context captured in the outbox row), the
 * relay's publish span, and {@code OtelInboxSpanRecorder} on the consumer, all on one SDK with an in memory
 * exporter. Every event must come out as one trace: the consumer's span has the producer's trace id and its
 * span as parent. The spans of the first event are written to {@code trace-example.json}.
 */
public final class E4Tracing implements Scenario {

    @Override
    public String id() {
        return "E4";
    }

    @Override
    public ScenarioResult run(ScenarioContext context) throws Exception {
        Report report = new Report(id());
        int events = context.config().smoke() ? 20 : 100;
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        try (OpenTelemetrySdk telemetry = OpenTelemetrySdk.builder().setTracerProvider(provider)
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance())).build();
             Chain chain = Chain.open(context, id(), telemetry, null)) {
            List<OrdersService.Written> written = new ArrayList<>();
            long sum = 0;
            for (int i = 0; i < events; i++) {
                String aggregate = "e4-order-" + (i / 4);
                long amount = EventSource.amountOf(i);
                written.add(chain.orders().write(aggregate, "bench.event",
                        Payloads.json(Payloads.customerOf(aggregate), amount, 0)));
                sum += amount;
            }
            long applied = chain.awaitApplied(events, Ledger.CATCH_UP);
            report.check(applied > 0, "tracing: " + chain.metrics().applied() + " applied, " + events + " expected");
            Thread.sleep(300);   // the span of the last event ends after its commit
            provider.forceFlush().join(10, java.util.concurrent.TimeUnit.SECONDS);
            chain.ledger().verify(report, "tracing", events, sum, chain.group().counts().failures.sum());

            List<SpanData> spans = exporter.getFinishedSpanItems();
            int connected = 0;
            int relayed = 0;
            SpanData example = null;
            for (OrdersService.Written event : written) {
                SpanData producer = find(spans, s -> s.getName().equals("orders.write")
                        && s.getTraceId().equals(event.traceId()));
                SpanData consumer = find(spans, s -> s.getName().equals("tandem.inbox.apply")
                        && Long.valueOf(event.id()).equals(s.getAttributes().get(AttributeKey.longKey(
                        "tandem.inbox.event_id"))));
                SpanData relay = find(spans, s -> s.getInstrumentationScopeInfo().getName().equals("com.codingful.tandem")
                        && s.getTraceId().equals(event.traceId()));
                if (producer != null && consumer != null && consumer.getTraceId().equals(producer.getTraceId())
                        && consumer.getParentSpanId().equals(producer.getSpanId())) {
                    connected++;
                    if (example == null) {
                        example = consumer;
                    }
                }
                if (relay != null) {
                    relayed++;
                }
            }
            report.check(connected == events, "tracing: " + connected + " of " + events
                    + " events form one trace from the producer's write to the consumer's span");
            report.check(relayed == events, "tracing: " + relayed + " of " + events + " events have a relay span in their trace");
            report.row(Row.of("tracing", "events", events, "events"));
            report.row(Row.of("tracing", "traces.connected", connected, "events"));
            report.row(Row.of("tracing", "spans.exported", spans.size(), "spans"));
            if (example != null) {
                String trace = example.getTraceId();
                List<SpanData> one = spans.stream().filter(s -> s.getTraceId().equals(trace))
                        .sorted(Comparator.comparingLong(SpanData::getStartEpochNanos)).toList();
                Path file = context.out().resolve("trace-example.json");
                write(file, one);
                report.note(events + " events, " + connected + " one trace each, " + one.size()
                        + " spans in the example " + file.getFileName());
            }
        }
        return report.finish();
    }

    private static SpanData find(List<SpanData> spans, java.util.function.Predicate<SpanData> test) {
        return spans.stream().filter(test).findFirst().orElse(null);
    }

    private static void write(Path file, List<SpanData> spans) throws IOException {
        Files.createDirectories(file.getParent());
        StringBuilder json = new StringBuilder("[\n");
        for (int i = 0; i < spans.size(); i++) {
            SpanData span = spans.get(i);
            Map<String, Object> fields = new LinkedHashMap<>();
            fields.put("name", span.getName());
            fields.put("kind", span.getKind().name());
            fields.put("scope", span.getInstrumentationScopeInfo().getName());
            fields.put("traceId", span.getTraceId());
            fields.put("spanId", span.getSpanId());
            fields.put("parentSpanId", span.getParentSpanId());
            fields.put("startEpochNanos", span.getStartEpochNanos());
            fields.put("endEpochNanos", span.getEndEpochNanos());
            Map<String, Object> attributes = new LinkedHashMap<>();
            span.getAttributes().forEach((key, value) -> attributes.put(key.getKey(), value));
            fields.put("attributes", attributes);
            json.append("  ").append(object(fields)).append(i + 1 < spans.size() ? ",\n" : "\n");
        }
        json.append("]\n");
        Files.writeString(file, json, StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private static String object(Map<String, Object> fields) {
        StringBuilder json = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Object> field : fields.entrySet()) {
            json.append(first ? "" : ", ").append(quote(field.getKey())).append(": ");
            Object value = field.getValue();
            if (value instanceof Map<?, ?> map) {
                json.append(object((Map<String, Object>) map));
            } else if (value instanceof Number) {
                json.append(value);
            } else {
                json.append(quote(String.valueOf(value)));
            }
            first = false;
        }
        return json.append('}').toString();
    }

    private static String quote(String text) {
        return '"' + text.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + '"';
    }
}
