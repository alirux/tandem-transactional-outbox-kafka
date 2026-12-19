package com.codingful.tandem.rabbitmq;

import com.codingful.tandem.core.exception.OutboxDispatchException;

/**
 * Classifies an AMQP publish failure into an {@link OutboxDispatchException} carrying the
 * retriable/permanent verdict (LLD-rabbitmq §4), so {@code tandem-jdbc} routes it to
 * {@code markForRetry} or {@code markFailed} without knowing any AMQP type. Internal, like the
 * Kafka adapter's: the one implementation in use is {@link DefaultRabbitErrorClassifier}.
 *
 * <p>It judges a publish the client refused by throwing, with two exceptions decided without asking it: a
 * throw caused by a channel or connection already closed is retried, because that close happened over an
 * earlier message, and an {@link IllegalArgumentException} fails the row permanently, because the client
 * cannot serialise that message and never will.
 */
@FunctionalInterface
interface RabbitErrorClassifier {

    /**
     * @param cause the failure the broker or the client reported
     * @return the verdict to hand back to {@code tandem-jdbc}
     */
    OutboxDispatchException classify(Throwable cause);
}
