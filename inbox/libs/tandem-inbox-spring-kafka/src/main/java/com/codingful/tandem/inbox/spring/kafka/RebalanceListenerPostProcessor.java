package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.spring.Inboxes;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * Puts an {@link InboxContainerRebalanceListener} on every container factory, Spring Boot's and the
 * application's, around the listener found there (LLD-observability §7.2). A bean of the listener's type
 * would not do: Spring Boot takes one only when it is unique, so it would remove the application's.
 */
final class RebalanceListenerPostProcessor implements BeanPostProcessor {

    private final ObjectProvider<Inboxes> inboxes;
    private final ObjectProvider<KafkaListenerBinder> binder;

    RebalanceListenerPostProcessor(ObjectProvider<Inboxes> inboxes, ObjectProvider<KafkaListenerBinder> binder) {
        this.inboxes = inboxes;
        this.binder = binder;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> factory) {
            ContainerProperties properties = factory.getContainerProperties();
            ConsumerRebalanceListener found = properties.getConsumerRebalanceListener();
            properties.setConsumerRebalanceListener(
                    new InboxContainerRebalanceListener(inboxes::getIfAvailable, this::streamsOf, found));
        }
        return bean;
    }

    private Set<String> streamsOf(String topic) {
        return binder.getObject().streamsOf(topic);
    }
}
