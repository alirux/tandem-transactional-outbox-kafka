package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.port.InboxMetrics;
import com.codingful.tandem.inbox.micrometer.MicrometerInboxMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import javax.sql.DataSource;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.context.annotation.Bean;

/**
 * The Micrometer metrics of Tandem Inbox (LLD-observability §6.1), when {@code tandem-inbox-micrometer} is
 * on the classpath and the application has a {@code MeterRegistry}: an {@link InboxMetrics} bean that
 * {@link TandemInboxAutoConfiguration}'s inboxes and admin then use, unless the application has its own.
 *
 * <p>Ordered after Spring Boot's composite registry, named with the coordinates of Boot 3 and Boot 4, so
 * that the registry exists when the condition is evaluated; and before {@link TandemInboxAutoConfiguration}.
 */
@AutoConfiguration(before = TandemInboxAutoConfiguration.class, afterName = {
        // Spring Boot 3.x
        "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
        // Spring Boot 4.x, relocated into spring-boot-micrometer-metrics and spring-boot-jdbc
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"})
@ConditionalOnClass({MeterRegistry.class, MicrometerInboxMetrics.class})
@ConditionalOnSingleCandidate(DataSource.class)
public final class TandemInboxMicrometerAutoConfiguration {

    /** Creates the autoconfiguration; Spring does. */
    public TandemInboxMicrometerAutoConfiguration() {
    }

    @Bean
    @ConditionalOnBean(MeterRegistry.class)
    @ConditionalOnMissingBean(InboxMetrics.class)
    InboxMetrics tandemInboxMicrometerMetrics(MeterRegistry registry) {
        return new MicrometerInboxMetrics(registry);
    }
}
