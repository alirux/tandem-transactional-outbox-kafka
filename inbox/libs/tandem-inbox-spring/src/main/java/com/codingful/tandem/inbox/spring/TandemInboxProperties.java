package com.codingful.tandem.inbox.spring;

import com.codingful.tandem.inbox.core.OrderViolationPolicy;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The {@code tandem.inbox.*} properties (LLD-spring §2.6). Descriptions and defaults are in the
 * generated configuration metadata and in the configuration reference of the guide.
 */
@ConfigurationProperties(prefix = "tandem.inbox")
public class TandemInboxProperties {

    private String consumer;
    private int window = 8;
    private OrderViolationPolicy orderViolationPolicy = OrderViolationPolicy.DISCARD;
    private final Retry retry = new Retry();
    private final Logging logging = new Logging();

    /** Creates the properties with their defaults. */
    public TandemInboxProperties() {
    }

    /** @return the consumer name of the {@code Inbox} bean of the plain tier, {@code null} when unset */
    public String getConsumer() {
        return consumer;
    }

    /** @param consumer the consumer name */
    public void setConsumer(String consumer) {
        this.consumer = consumer;
    }

    /** @return the recent ids kept per mark */
    public int getWindow() {
        return window;
    }

    /** @param window the recent ids kept per mark, at least 1 */
    public void setWindow(int window) {
        this.window = window;
    }

    /** @return what to do with a probable ordering violation */
    public OrderViolationPolicy getOrderViolationPolicy() {
        return orderViolationPolicy;
    }

    /** @param orderViolationPolicy the policy */
    public void setOrderViolationPolicy(OrderViolationPolicy orderViolationPolicy) {
        this.orderViolationPolicy = orderViolationPolicy;
    }

    /** @return the back off of the default error handler of the transport modules */
    public Retry getRetry() {
        return retry;
    }

    /** @return the logging context the transport modules set around the handler */
    public Logging getLogging() {
        return logging;
    }

    /** The logging context around the handler. */
    public static class Logging {

        private boolean mdc = true;

        /** Creates the settings with their defaults. */
        public Logging() {
        }

        /** @return whether the ids of the event are put in the SLF4J MDC around the handler */
        public boolean isMdc() {
            return mdc;
        }

        /** @param mdc whether the ids of the event are put in the SLF4J MDC around the handler */
        public void setMdc(boolean mdc) {
            this.mdc = mdc;
        }
    }

    /** The back off of the default error handler: a failed record is retried in place, with growing pauses. */
    public static class Retry {

        private Duration initialInterval = Duration.ofSeconds(1);
        private double multiplier = 2.0;
        private Duration maxInterval = Duration.ofMinutes(1);
        private Integer skipAfterAttempts;

        /** Creates the back off with its defaults. */
        public Retry() {
        }

        /** @return the first pause */
        public Duration getInitialInterval() {
            return initialInterval;
        }

        /** @param initialInterval the first pause */
        public void setInitialInterval(Duration initialInterval) {
            this.initialInterval = initialInterval;
        }

        /** @return the growth of the pause */
        public double getMultiplier() {
            return multiplier;
        }

        /** @param multiplier the growth of the pause, at least 1 */
        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        /** @return the longest pause */
        public Duration getMaxInterval() {
            return maxInterval;
        }

        /** @param maxInterval the longest pause */
        public void setMaxInterval(Duration maxInterval) {
            this.maxInterval = maxInterval;
        }

        /**
         * @return the attempts in all after which the default error handler performs the recorded skip of
         *         the record, {@code null} to retry without limit
         */
        public Integer getSkipAfterAttempts() {
            return skipAfterAttempts;
        }

        /**
         * @param skipAfterAttempts the attempts in all after which the default error handler performs the
         *                          recorded skip, at least 1; {@code null} to retry without limit
         */
        public void setSkipAfterAttempts(Integer skipAfterAttempts) {
            this.skipAfterAttempts = skipAfterAttempts;
        }
    }
}
