package com.codingful.tandem.spring.modulith;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.core.port.PayloadSerializer;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.springframework.context.ApplicationListener;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.context.event.GenericApplicationListener;
import org.springframework.core.Ordered;
import org.springframework.core.ResolvableType;
import org.springframework.expression.EvaluationContext;
import org.springframework.modulith.events.EventExternalizationConfiguration;
import org.springframework.modulith.events.support.BrokerRouting;
import org.springframework.util.ClassUtils;

/**
 * Writes each event Spring Modulith selects for externalization as an outbox row, in the publisher's
 * thread and transaction (HLD-spring-modulith §5). Modulith decides what is written and where it goes;
 * the row is then Tandem's like any other, published by the relay.
 *
 * <p>The insert goes through the application events tier's listener of {@code tandem-spring-producer},
 * handed the built {@link OutboxMessage}: that listener already refuses an insert outside an active
 * transaction or on a connection the transaction does not own (LLD-spring-producer §5, §8), so the
 * recorder adds only what is specific to Modulith.
 *
 * <p>It runs before every other listener, so an event the events tier would also write is refused before
 * either insert happens, not only undone by the rollback the refusal causes.
 */
final class TandemModulithEventRecorder implements ApplicationListener<PayloadApplicationEvent<?>>, Ordered {

    private static final String SPRING_MESSAGE = "org.springframework.messaging.Message";

    private final EventExternalizationConfiguration configuration;
    private final EvaluationContext evaluationContext;
    private final GenericApplicationListener outboxEventListener;
    private final PayloadSerializer serializer;
    private final boolean lockedWrite;

    /**
     * @param configuration       Modulith's selection and routing
     * @param evaluationContext   the context routing expressions are evaluated in, resolving beans as
     *                            Modulith's own transports do
     * @param outboxEventListener the application events tier's listener, which performs the insert
     * @param serializer          turns the mapped event into the row's payload
     * @param lockedWrite         whether every row takes the advisory lock on its aggregate id
     */
    TandemModulithEventRecorder(EventExternalizationConfiguration configuration, EvaluationContext evaluationContext,
            GenericApplicationListener outboxEventListener, PayloadSerializer serializer, boolean lockedWrite) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.evaluationContext = Objects.requireNonNull(evaluationContext, "evaluationContext");
        this.outboxEventListener = Objects.requireNonNull(outboxEventListener, "outboxEventListener");
        this.serializer = Objects.requireNonNull(serializer, "serializer");
        this.lockedWrite = lockedWrite;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void onApplicationEvent(PayloadApplicationEvent<?> event) {
        Object payload = event.getPayload();
        if (payload instanceof OutboxMessage || !configuration.supports(payload)) {
            return;
        }
        if (outboxEventListener.supportsEventType(
                ResolvableType.forClassWithGenerics(PayloadApplicationEvent.class, payload.getClass()))) {
            throw new OutboxInsertException("An event is selected both by Spring Modulith's externalization and by"
                    + " a Tandem OutboxEventMapper, so it would be written twice; keep one of the two"
                    + " eventType:" + payload.getClass().getName());
        }
        outboxEventListener.onApplicationEvent(new PayloadApplicationEvent<>(event.getSource(), toMessage(payload)));
    }

    private OutboxMessage toMessage(Object event) {
        BrokerRouting routing = BrokerRouting.of(configuration.determineTarget(event), evaluationContext);
        String key = routing.getKey(event);
        Object mapped = configuration.map(event);
        if (mapped == null) {
            throw new OutboxInsertException("Spring Modulith mapped an event to null, which leaves Tandem no payload"
                    + " to write; map it to an object, or leave it out of the selection eventType:"
                    + event.getClass().getName());
        }
        if (isSpringMessage(mapped)) {
            throw new OutboxInsertException("Spring Modulith mapped an event to a Spring Message, which Tandem does"
                    + " not write; map it to the payload object instead eventType:" + event.getClass().getName());
        }
        String target = routing.getTarget(event);
        OutboxMessage.Builder builder = OutboxMessage.builder()
                .aggregateType(target)
                // No key: an aggregate of its own, delivered without an order (HLD-spring-modulith §7).
                .aggregateId(key != null ? key : UUID.randomUUID().toString())
                .type(event.getClass().getName())
                .unsequenced()
                .payload(serializer.serialize(mapped))
                .contentType(serializer.contentType());
        for (Map.Entry<String, Object> header : configuration.getHeadersFor(event).entrySet()) {
            if (header.getValue() != null) {
                builder.header(header.getKey(), String.valueOf(header.getValue()));
            }
        }
        // Last, so no header of the event can send it elsewhere than its target (HLD-row-destination §3).
        builder.header(TandemHeaders.DESTINATION, target);
        if (lockedWrite) {
            builder.lockedWrite();
        }
        return builder.build();
    }

    /** By name: spring-messaging is on the classpath only when the application brought it. */
    private static boolean isSpringMessage(Object value) {
        return ClassUtils.getAllInterfacesForClassAsSet(value.getClass()).stream()
                .anyMatch(type -> type.getName().equals(SPRING_MESSAGE));
    }
}
