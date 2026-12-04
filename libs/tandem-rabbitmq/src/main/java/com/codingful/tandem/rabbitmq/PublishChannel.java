package com.codingful.tandem.rabbitmq;

import com.rabbitmq.client.AMQP;
import java.io.IOException;

/**
 * The narrow seam {@link RabbitRelay} publishes through: the four things it needs from an AMQP
 * channel, and nothing else.
 *
 * <p>It exists so the relay's confirm, return and shutdown handling can be driven by a real in-memory
 * double in the unit tests rather than by a broker or a mock framework (AGENTS Testing §2). The
 * callbacks are declared here, in Tandem's own terms, for the same reason: a double implementing this
 * interface is a dozen lines, one implementing {@link com.rabbitmq.client.Channel} is not.
 */
interface PublishChannel extends AutoCloseable {

    /** The delivery tag the next {@link #publish} will use. Only meaningful under the caller's lock. */
    long nextPublishSeqNo();

    /**
     * Publishes with the {@code mandatory} flag set, so an unroutable message is returned, not dropped (§1).
     *
     * @throws RecoveringException the channel was not publishing under the tag {@link #nextPublishSeqNo}
     *         issued; nothing needs resetting
     */
    void publish(AmqpRoute route, AMQP.BasicProperties properties, byte[] body) throws IOException;

    /**
     * Discards an open channel after {@link #publish} threw, so the next publish opens a fresh channel
     * with delivery tags aligned to the broker. {@code amqp-client} increments {@code nextPublishSeqNo}
     * before serialising properties or checking {@code frameMax}, so continuing on the same open channel
     * would permanently shift every later confirm off by one. Called under the caller's publish lock
     * after the failing publish's own pending entry has been removed.
     */
    void resetAfterPublishFailure();

    void onConfirm(ConfirmHandler handler);

    void onReturn(ReturnHandler handler);

    void onShutdown(ShutdownHandler handler);

    @Override
    void close() throws IOException;

    /**
     * The publish could not be tracked by its confirm: connection recovery swapped the channel, and the
     * replacement was not yet in confirm mode or no longer counts from the tag that was issued. The broker
     * will never confirm the issued tag, but the channel's own count stays aligned with the broker's, so
     * unlike any other publish failure it calls for no {@link #resetAfterPublishFailure()}. The message
     * may have reached the broker, so a retry can deliver it twice, which at-least-once delivery allows.
     */
    final class RecoveringException extends IOException {

        private static final long serialVersionUID = 1L;

        RecoveringException(String message) {
            super(message);
        }
    }

    /** An ack or a nack for one delivery tag, or for every tag up to it when {@code multiple}. */
    @FunctionalInterface
    interface ConfirmHandler {
        void handle(long deliveryTag, boolean multiple, boolean acknowledged);
    }

    /**
     * An unroutable message coming back. AMQP's return carries no delivery tag, so it is correlated by
     * the {@code messageId} the relay set to the outbox row id (§2).
     */
    @FunctionalInterface
    interface ReturnHandler {
        void handle(String messageId, int replyCode, String replyText);
    }

    /**
     * The channel or its connection went away, and the confirms of every tag up to {@code lastTag}
     * with it (§1). A later tag belongs to the channel that replaced it.
     */
    @FunctionalInterface
    interface ShutdownHandler {
        void handle(Throwable cause, long lastTag);
    }
}
