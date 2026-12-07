package com.codingful.tandem.spring.modulith;

import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.codingful.tandem.core.port.PayloadSerializer;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.event.GenericApplicationListener;
import org.springframework.context.expression.BeanFactoryResolver;
import org.springframework.expression.spel.support.StandardEvaluationContext;
import org.springframework.modulith.events.EventExternalizationConfiguration;

/**
 * Makes Tandem the outbox behind Spring Modulith's event externalization (HLD-spring-modulith §4, §5.1).
 * With {@code spring.modulith.events.externalization.mode=outbox} it registers a recorder that writes every
 * event Modulith selects as an outbox row in the publisher's transaction; the Tandem relay publishes it.
 * No Modulith broker module is needed.
 *
 * <p>The recorder writes through the write side {@code tandem-spring-producer} configures, so startup fails
 * when that write side is missing, as it does without a {@link PayloadSerializer} or with another outbox
 * provider for Modulith on the classpath: each would otherwise lose or duplicate events without a word.
 * With the mode left at Modulith's default, nothing is registered and one {@code WARN} names the key.
 */
@AutoConfiguration
@ConditionalOnClass(name = TandemModulithAutoConfiguration.EXTERNALIZATION_CONFIGURATION)
@ConditionalOnProperty(name = "spring.modulith.events.externalization.enabled", havingValue = "true",
        matchIfMissing = true)
@EnableConfigurationProperties(TandemModulithProperties.class)
public class TandemModulithAutoConfiguration {

    static final String EXTERNALIZATION_CONFIGURATION =
            "org.springframework.modulith.events.EventExternalizationConfiguration";
    static final String MODE = "spring.modulith.events.externalization.mode";

    /** The application events tier's listener in tandem-spring-producer, by its bean name: its type is not public. */
    static final String OUTBOX_EVENT_LISTENER = "tandemOutboxEventListener";

    /**
     * The recorders of the outbox providers Spring Modulith ships, by class name. Internal to Modulith, so a
     * rename goes unnoticed: the check is best effort (HLD-spring-modulith §8.3).
     */
    static final Set<String> OTHER_PROVIDER_RECORDERS = Set.of(
            "org.springframework.modulith.events.namastack.NamastackOutboxEventRecorder",
            "org.springframework.modulith.events.jobrunr.JobRunrEventExternalizer");

    private static final Logger LOG = LoggerFactory.getLogger(TandemModulithAutoConfiguration.class);

    /** Creates the autoconfiguration; Spring Boot instantiates it. */
    public TandemModulithAutoConfiguration() {
    }

    @Bean
    @ConditionalOnProperty(name = MODE, havingValue = "outbox")
    TandemModulithEventRecorder tandemModulithEventRecorder(
            ObjectProvider<EventExternalizationConfiguration> configuration, ListableBeanFactory beanFactory,
            ObjectProvider<PayloadSerializer> serializer, TandemModulithProperties properties) {
        refuseOtherProviders(beanFactory);
        return new TandemModulithEventRecorder(
                required(configuration.getIfAvailable(), "no EventExternalizationConfiguration bean, which Spring"
                        + " Modulith's externalization autoconfiguration contributes"),
                evaluationContext(beanFactory),
                required(outboxEventListener(beanFactory), "no Tandem write side: tandem-spring-producer configures"
                        + " one when the application has a single DataSource"),
                required(serializer.getIfAvailable(), "no PayloadSerializer bean: tandem-spring-producer contributes"
                        + " one when Jackson is on the classpath; otherwise the application declares its own"),
                properties.lockedWrite());
    }

    @Bean
    @ConditionalOnProperty(name = MODE, havingValue = "module-listener", matchIfMissing = true)
    SmartInitializingSingleton tandemModulithInactiveWarning() {
        return () -> LOG.warn("Tandem's Spring Modulith recorder is on the classpath but inactive, so Spring Modulith"
                + " externalizes events itself; set spring.modulith.events.externalization.mode=outbox for Tandem"
                + " to write them mode:module-listener");
    }

    /** Routing expressions resolve beans, as in Modulith's own transports (HLD-spring-modulith §5.2). */
    private static StandardEvaluationContext evaluationContext(BeanFactory beanFactory) {
        StandardEvaluationContext context = new StandardEvaluationContext();
        context.setBeanResolver(new BeanFactoryResolver(beanFactory));
        return context;
    }

    private static GenericApplicationListener outboxEventListener(ListableBeanFactory beanFactory) {
        return beanFactory.containsBean(OUTBOX_EVENT_LISTENER)
                && beanFactory.isTypeMatch(OUTBOX_EVENT_LISTENER, GenericApplicationListener.class)
                ? beanFactory.getBean(OUTBOX_EVENT_LISTENER, GenericApplicationListener.class)
                : null;
    }

    private static void refuseOtherProviders(ListableBeanFactory beanFactory) {
        // Every bean, not only ApplicationListener ones: a recorder that listens through @EventListener keeps
        // its class name and would otherwise slip through.
        List<String> others = Arrays.stream(beanFactory.getBeanDefinitionNames())
                .map(name -> beanFactory.getType(name, false))
                .filter(Objects::nonNull)
                .map(Class::getName)
                .filter(OTHER_PROVIDER_RECORDERS::contains)
                .toList();
        if (!others.isEmpty()) {
            throw new TandemConfigurationException("Spring Modulith has another outbox provider besides Tandem, so"
                    + " every externalized event would be published twice; remove one of them recorders:" + others);
        }
    }

    private static <T> T required(T value, String missing) {
        if (value == null) {
            throw new TandemConfigurationException("Spring Modulith externalization is set to outbox, but Tandem"
                    + " cannot record events: " + missing + " " + MODE + ":outbox");
        }
        return value;
    }
}
