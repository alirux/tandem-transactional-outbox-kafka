package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.spring.TandemInboxProperties;
import java.util.Map;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * The Spring Kafka beans of Tandem Inbox (LLD-spring §3.3), when {@code KafkaTemplate} is on the classpath
 * and {@link TandemInboxAutoConfiguration} is active: the {@link KafkaListenerBinder} of the annotation
 * tier and, unless the application has its own, a {@code CommonErrorHandler} that retries a failed record
 * in place, without limit, with the back off of {@code tandem.inbox.retry.*}.
 *
 * <p>Spring Boot sets the handler on its {@code kafkaListenerContainerFactory}, so it applies to every
 * listener of that factory, with the inbox or not. An application that defines its own handler keeps it;
 * a silent skip by that handler is then reported as an unrecorded skip (HLD-observability §1.1).
 *
 * <p>Ordered before Spring Boot's Kafka autoconfiguration, named with the coordinates of Boot 3 and of
 * Boot 4, so one artifact serves both (LLD-spring §1).
 */
@AutoConfiguration(after = TandemInboxAutoConfiguration.class, beforeName = {
        "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration"})
@ConditionalOnClass(name = "org.springframework.kafka.core.KafkaTemplate")
@ConditionalOnBean(TandemInboxProperties.class)
public final class TandemInboxKafkaAutoConfiguration {

    /** Creates the autoconfiguration; Spring does. */
    public TandemInboxKafkaAutoConfiguration() {
    }

    @Bean
    @ConditionalOnMissingBean
    KafkaListenerBinder tandemInboxKafkaListenerBinder(BeanFactory beanFactory) {
        return new KafkaListenerBinder(beanFactory);
    }

    @Bean
    @ConditionalOnMissingBean(CommonErrorHandler.class)
    CommonErrorHandler tandemInboxErrorHandler(TandemInboxProperties properties) {
        DefaultErrorHandler handler = new DefaultErrorHandler(backOff(properties.getRetry()));
        handler.setClassifications(Map.of(), true);   // every exception is retried: a poison record included
        return handler;
    }

    /** The back off of {@code tandem.inbox.retry.*}: no limit on attempts or on elapsed time. */
    static ExponentialBackOff backOff(TandemInboxProperties.Retry retry) {
        ExponentialBackOff backOff = new ExponentialBackOff(retry.getInitialInterval().toMillis(), retry.getMultiplier());
        backOff.setMaxInterval(retry.getMaxInterval().toMillis());
        return backOff;
    }
}
