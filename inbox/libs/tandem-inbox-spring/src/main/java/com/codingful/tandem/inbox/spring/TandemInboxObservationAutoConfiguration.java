package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import io.micrometer.observation.ObservationRegistry;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.context.annotation.Bean;

/**
 * The outcome and the ids of each event on the observation that is current when the inbox runs: Spring
 * Kafka's listener observation, when the application turns it on (HLD-spring §4, LLD-observability §6.2).
 * Tandem Inbox opens no span of its own on Spring.
 *
 * <p>Ordered after Spring Boot's observation autoconfiguration, named with the coordinates of Boot 3 and
 * Boot 4, so that its registry exists when the condition is evaluated.
 */
@AutoConfiguration(before = TandemInboxAutoConfiguration.class, afterName = {
        // Spring Boot 3.x
        "org.springframework.boot.actuate.autoconfigure.observation.ObservationAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
        // Spring Boot 4.x, relocated into spring-boot-micrometer-observation and spring-boot-jdbc
        "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"})
@ConditionalOnClass(ObservationRegistry.class)
@ConditionalOnSingleCandidate(DataSource.class)
public final class TandemInboxObservationAutoConfiguration {

    /** Creates the autoconfiguration; Spring does. */
    public TandemInboxObservationAutoConfiguration() {
    }

    @Bean
    @ConditionalOnBean(ObservationRegistry.class)
    InboxSpanRecorder tandemInboxObservationSpanRecorder(ObservationRegistry registry) {
        return new ObservationInboxSpanRecorder(registry);
    }
}
