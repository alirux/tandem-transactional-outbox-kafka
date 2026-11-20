package com.codingful.tandem.inbox.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.core.annotation.AliasFor;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The annotation tier (LLD-spring §2.3): the annotated listener method runs once per event, in a read
 * write transaction of its own or of its caller. The record is read from the listener's arguments by the
 * {@link ListenerBinder} of its transport; a duplicate or an ordering violation under the {@code DISCARD}
 * policy returns {@code null} and the method does not run. Every failure rolls back, checked exceptions
 * included, and the method's own exception is rethrown unchanged.
 *
 * <pre>{@code
 * @KafkaListener(topics = "orders", groupId = "billing")
 * @TransactionalInbox
 * public void on(ConsumerRecord<String, byte[]> record) {
 *     balances.credit(record);
 * }
 * }</pre>
 *
 * <p>The method is public, not final, with a return type that is {@code void} or a reference type, on a
 * bean Spring proxies; the context refuses to start otherwise (LLD-spring §2.8). There is no
 * {@code propagation}, {@code readOnly} or rollback rule to set.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Transactional
public @interface TransactionalInbox {

    /**
     * @return the consumer name, a {@code ${...}} placeholder is resolved against the environment;
     *         default: the transport's, for Kafka the consumer group of the listener
     */
    String consumer() default "";

    /**
     * @return the logical stream, with placeholders resolved; default: the transport's, for Kafka the
     *         topic (or the origin topic of a dead letter record)
     */
    String stream() default "";

    /**
     * @return what to do with a probable ordering violation; default: the configured one
     */
    Policy orderViolationPolicy() default Policy.DEFAULT;

    /**
     * @return the qualifier of the transaction manager, as {@link Transactional#transactionManager()}
     */
    @AliasFor(annotation = Transactional.class, attribute = "transactionManager")
    String transactionManager() default "";

    /**
     * @return the isolation level, as {@link Transactional#isolation()}
     */
    @AliasFor(annotation = Transactional.class, attribute = "isolation")
    Isolation isolation() default Isolation.DEFAULT;

    /**
     * @return the timeout in seconds, as {@link Transactional#timeout()}
     */
    @AliasFor(annotation = Transactional.class, attribute = "timeout")
    int timeout() default -1;

    /** The ordering violation policy of one listener. */
    enum Policy {
        /** The policy of {@code tandem.inbox.order-violation-policy}. */
        DEFAULT,
        /** Discard the record and acknowledge it. */
        DISCARD,
        /** Roll back and retry the record: its partition stops until an operator acts. */
        FAIL
    }
}
