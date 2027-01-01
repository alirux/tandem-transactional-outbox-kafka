package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.core.port.EnvelopeReader;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import com.codingful.tandem.inbox.kafka.MdcInboxSpanRecorder;
import com.codingful.tandem.inbox.spring.Inboxes;
import com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration;
import com.codingful.tandem.inbox.spring.TandemInboxProperties;
import java.util.Map;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * The Spring Kafka beans of Tandem Inbox (LLD-spring §3.3), when {@code KafkaTemplate} is on the classpath
 * and {@link TandemInboxAutoConfiguration} is active: the {@link KafkaListenerBinder} of the annotation
 * tier, the {@link MdcInboxSpanRecorder} unless {@code tandem.inbox.logging.mdc} is false, and, unless the application has its own, a {@code CommonErrorHandler} that retries a failed record
 * in place with the back off of {@code tandem.inbox.retry.*}: without limit, or, when
 * {@code tandem.inbox.retry.skip-after-attempts} is set, up to that many attempts followed by the recorded
 * skip of an {@link InboxSkipRecoverer}: the application's bean of that type, with its dead letter topic for
 * example, or one built on its beans. Every container factory also tells the inboxes the partitions its
 * containers lose at a rebalance, after it calls the application's own rebalance listener
 * (LLD-observability §7.2).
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

    /** The ids of the event in the SLF4J MDC around the handler (LLD-observability §5, §6.2). */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "tandem.inbox.logging", name = "mdc", matchIfMissing = true)
    MdcInboxSpanRecorder tandemInboxMdc() {
        return new MdcInboxSpanRecorder();
    }

    /** Static, and on providers, so that it creates no other bean before its time. */
    @Bean
    static RebalanceListenerPostProcessor tandemInboxRebalanceListener(ObjectProvider<Inboxes> inboxes,
            ObjectProvider<KafkaListenerBinder> binder) {
        return new RebalanceListenerPostProcessor(inboxes, binder);
    }

    /** The marks an {@link InboxSkipRecoverer} records its skips on, the application's own one included. */
    @Bean
    LastAttempt tandemInboxLastAttempt() {
        return new LastAttempt();
    }

    @Bean
    @ConditionalOnMissingBean(CommonErrorHandler.class)
    CommonErrorHandler tandemInboxErrorHandler(TandemInboxProperties properties, ObjectProvider<InboxAdmin> admin,
            ObjectProvider<EnvelopeReader> reader, ObjectProvider<PlatformTransactionManager> transactionManager,
            ObjectProvider<InboxSkipRecoverer> applicationRecoverer) {
        TandemInboxProperties.Retry retry = properties.getRetry();
        ConsumerRecordRecoverer recoverer = applicationRecoverer.getIfAvailable();   // fails on two without a primary
        if (retry.getSkipAfterAttempts() == null) {
            if (recoverer != null) {
                // Without a limit of attempts it would never run, and its dead letter topic stay empty in silence.
                throw new IllegalStateException("the InboxSkipRecoverer bean needs tandem.inbox.retry.skip-after-attempts,"
                        + " or a CommonErrorHandler bean of the application that uses it");
            }
        } else if (recoverer == null) {
            recoverer = skipRecoverer(admin, reader, transactionManager);
        }
        DefaultErrorHandler handler = new PartitionRetryErrorHandler(recoverer, backOff(retry));
        if (recoverer != null) {
            // Held by OrderViolationPolicy.FAIL: the partition stays stopped until an operator acts.
            BackOff unlimited = unlimitedBackOff(retry);
            handler.setBackOffFunction((record, failure) ->
                    InboxSkipRecoverer.isOrderViolation(failure) ? unlimited : null);
        }
        handler.setClassifications(Map.of(), true);   // every exception is retried: a poison record included
        return handler;
    }

    /**
     * The back off of {@code tandem.inbox.retry.*}: no limit on elapsed time, and no limit on attempts
     * unless {@code skip-after-attempts} is set (LLD-spring §8.3). The limit is counted here rather than
     * with {@code ExponentialBackOff.setMaxAttempts}, whose signature differs between Spring 6 and 7.
     */
    static BackOff backOff(TandemInboxProperties.Retry retry) {
        BackOff backOff = unlimitedBackOff(retry);
        Integer attempts = retry.getSkipAfterAttempts();
        if (attempts == null) {
            return backOff;
        }
        if (attempts < 1) {
            throw new IllegalStateException("tandem.inbox.retry.skip-after-attempts must be at least 1: " + attempts);
        }
        int retries = attempts - 1;   // the retries after the first attempt
        return () -> {
            BackOffExecution execution = backOff.start();
            int[] done = {0};
            return () -> done[0]++ < retries ? execution.nextBackOff() : BackOffExecution.STOP;
        };
    }

    private static BackOff unlimitedBackOff(TandemInboxProperties.Retry retry) {
        ExponentialBackOff backOff = new ExponentialBackOff(retry.getInitialInterval().toMillis(), retry.getMultiplier());
        backOff.setMaxInterval(retry.getMaxInterval().toMillis());
        return backOff;
    }

    /** The recorded skip of the default error handler, on the beans of the application (LLD-spring §8.3). */
    private static InboxSkipRecoverer skipRecoverer(ObjectProvider<InboxAdmin> admin,
            ObjectProvider<EnvelopeReader> reader, ObjectProvider<PlatformTransactionManager> transactionManager) {
        PlatformTransactionManager manager = transactionManager.getIfUnique();
        if (manager == null) {
            throw new IllegalStateException("tandem.inbox.retry.skip-after-attempts needs a single"
                    + " PlatformTransactionManager, for the transaction of the skip");
        }
        InboxSkipRecoverer.Builder builder = InboxSkipRecoverer.builder(admin.getObject(), new TransactionTemplate(manager));
        EnvelopeReader envelopeReader = reader.getIfAvailable();
        if (envelopeReader != null) {
            builder.reader(envelopeReader);
        }
        return builder.build();
    }
}
