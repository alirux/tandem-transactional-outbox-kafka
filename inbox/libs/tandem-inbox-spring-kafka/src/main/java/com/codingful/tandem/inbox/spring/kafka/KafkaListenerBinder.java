package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.spring.ListenerBinder;
import com.codingful.tandem.inbox.spring.ListenerBinding;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.KafkaListeners;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.support.KafkaUtils;

/**
 * The {@link ListenerBinder} of Spring Kafka (LLD-spring §3.2): it recognises a method annotated
 * {@code @KafkaListener}, or {@code @KafkaHandler} in a class annotated {@code @KafkaListener}, and refuses
 * at startup what the inbox cannot serve: a method without exactly one {@code ConsumerRecord} parameter,
 * non blocking retries ({@code @RetryableTopic}), a batch listener, and a share group container factory.
 *
 * <p>The binding takes the consumer name from the consumer group of the listener thread and the delivery
 * from {@link SpringKafkaDelivery}.
 */
public final class KafkaListenerBinder implements ListenerBinder {

    private static final String SHARE_FACTORY = "org.springframework.kafka.config.ShareKafkaListenerContainerFactory";
    private static final String DEFAULT_FACTORY = "kafkaListenerContainerFactory";

    private final BeanFactory beanFactory;
    /** Per topic, the streams its listeners named themselves: a rebalance names the topic only. */
    private final Map<String, Set<String>> streams = new ConcurrentHashMap<>();

    /**
     * @param beanFactory where the container factories are read from
     * @throws NullPointerException when {@code beanFactory} is {@code null}
     */
    public KafkaListenerBinder(BeanFactory beanFactory) {
        this.beanFactory = Objects.requireNonNull(beanFactory, "beanFactory");
    }

    @Override
    public Optional<ListenerBinding> bind(Method method, Class<?> targetClass) {
        Set<KafkaListener> listeners = AnnotatedElementUtils.findMergedRepeatableAnnotations(
                method, KafkaListener.class, KafkaListeners.class);
        if (listeners.isEmpty() && AnnotatedElementUtils.hasAnnotation(method, KafkaHandler.class)) {
            listeners = AnnotatedElementUtils.findMergedRepeatableAnnotations(
                    targetClass, KafkaListener.class, KafkaListeners.class);
        }
        if (listeners.isEmpty()) {
            return Optional.empty();
        }
        int record = recordParameter(method);
        if (AnnotatedElementUtils.hasAnnotation(method, RetryableTopic.class)
                || AnnotatedElementUtils.hasAnnotation(targetClass, RetryableTopic.class)) {
            throw new IllegalStateException("@RetryableTopic is not supported with @TransactionalInbox: non blocking"
                    + " retries break the order of an aggregate (HLD-spring §3)");
        }
        for (KafkaListener listener : listeners) {
            checkFactory(listener);
        }
        return Optional.of(new Binding(record, this));
    }

    /** The streams the listeners of a topic gave to its events instead of its name; empty when none did. */
    Set<String> streamsOf(String topic) {
        return streams.getOrDefault(topic, Set.of());
    }

    private void named(String topic, String stream) {
        if (stream != null && !streamsOf(topic).contains(stream)) {
            streams.computeIfAbsent(topic, t -> ConcurrentHashMap.newKeySet()).add(stream);
        }
    }

    private static int recordParameter(Method method) {
        int found = -1;
        Class<?>[] types = method.getParameterTypes();
        for (int i = 0; i < types.length; i++) {
            if (ConsumerRecord.class.isAssignableFrom(types[i])) {
                if (found >= 0) {
                    found = -2;
                    break;
                }
                found = i;
            }
        }
        if (found < 0) {
            throw new IllegalStateException("a @TransactionalInbox listener takes exactly one ConsumerRecord"
                    + " parameter, from which the inbox reads the event");
        }
        return found;
    }

    private void checkFactory(KafkaListener listener) {
        String batch = resolve(listener.batch());
        if ("true".equalsIgnoreCase(batch)) {
            throw new IllegalStateException("a batch listener is not supported with @TransactionalInbox: record"
                    + " listeners only (HLD-spring §2)");
        }
        String name = resolve(listener.containerFactory());
        Object factory = beanFactory.containsBean(name.isEmpty() ? DEFAULT_FACTORY : name)
                ? beanFactory.getBean(name.isEmpty() ? DEFAULT_FACTORY : name) : null;
        if (factory == null) {
            return;
        }
        for (Class<?> type = factory.getClass(); type != null; type = type.getSuperclass()) {
            if (SHARE_FACTORY.equals(type.getName())) {
                throw new IllegalStateException("a share group container factory is not supported with"
                        + " @TransactionalInbox: share groups cannot keep an aggregate's order (HLD §3.4)");
            }
        }
        if (batch.isEmpty() && factory instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> kafka
                && Boolean.TRUE.equals(kafka.isBatchListener())) {
            throw new IllegalStateException("the container factory is a batch listener factory, which is not"
                    + " supported with @TransactionalInbox: record listeners only (HLD-spring §2)");
        }
    }

    private String resolve(String value) {
        return beanFactory instanceof ConfigurableBeanFactory configurable && !value.isEmpty()
                ? configurable.resolveEmbeddedValue(value) : value;
    }

    private record Binding(int recordParameter, KafkaListenerBinder binder) implements ListenerBinding {

        @Override
        public String consumer() {
            String group = KafkaUtils.getConsumerGroupId();
            if (group == null) {
                throw new IllegalStateException("no consumer group on this thread: the method was not called by"
                        + " a Kafka listener container");
            }
            return group;
        }

        @Override
        public Delivery delivery(Object[] arguments, String stream) {
            ConsumerRecord<?, ?> record = (ConsumerRecord<?, ?>) arguments[recordParameter];
            binder.named(record.topic(), stream);
            return SpringKafkaDelivery.of(record, stream);
        }
    }
}
