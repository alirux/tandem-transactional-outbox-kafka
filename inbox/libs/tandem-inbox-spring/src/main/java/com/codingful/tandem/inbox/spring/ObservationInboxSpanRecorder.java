package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.InboxSpanAttributes;
import com.codingful.tandem.inbox.core.Outcome;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.Objects;

/**
 * Adds the outcome and the ids of an event to the observation current on the calling thread, Spring
 * Kafka's listener observation (LLD-observability §6.2). Opens nothing, and does nothing when no
 * observation is current. The consumer, source, stream and outcome are low cardinality; the ids high.
 */
final class ObservationInboxSpanRecorder implements InboxSpanRecorder {

    private final ObservationRegistry registry;

    ObservationInboxSpanRecorder(ObservationRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public Span start(String consumer, InboxEvent event) {
        Observation observation = registry.getCurrentObservation();
        if (observation == null || observation.isNoop()) {
            return Span.NOOP;
        }
        return new Span() {
            @Override
            public void end(Outcome outcome) {
                describe(observation, consumer, event, InboxSpanAttributes.outcome(outcome));
            }

            @Override
            public void fail(Throwable failure) {
                describe(observation, consumer, event, InboxSpanAttributes.FAILED);
                observation.lowCardinalityKeyValue(InboxSpanAttributes.EXCEPTION_TYPE, failure.getClass().getName());
            }
        };
    }

    private static void describe(Observation observation, String consumer, InboxEvent event, String outcome) {
        observation.lowCardinalityKeyValue(InboxSpanAttributes.OUTCOME, outcome);
        observation.lowCardinalityKeyValue(InboxSpanAttributes.CONSUMER, consumer);
        observation.lowCardinalityKeyValue(InboxSpanAttributes.SOURCE, event.source());
        observation.lowCardinalityKeyValue(InboxSpanAttributes.STREAM, event.stream());
        observation.highCardinalityKeyValue(InboxSpanAttributes.EVENT_ID, Long.toString(event.id()));
        observation.highCardinalityKeyValue(InboxSpanAttributes.SUBJECT, event.aggregateId());
        Position position = event.position();
        if (position != null) {
            observation.highCardinalityKeyValue(InboxSpanAttributes.PARTITION, Integer.toString(position.partition()));
            observation.highCardinalityKeyValue(InboxSpanAttributes.OFFSET, Long.toString(position.offset()));
        }
        String correlationId = event.traceHeaders().get(InboxSpanAttributes.CORRELATION_ID_HEADER);
        if (correlationId != null) {
            observation.highCardinalityKeyValue(InboxSpanAttributes.CORRELATION_ID, correlationId);
        }
    }
}
