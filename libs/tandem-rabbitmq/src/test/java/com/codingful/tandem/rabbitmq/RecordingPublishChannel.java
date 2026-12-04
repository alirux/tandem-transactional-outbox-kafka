package com.codingful.tandem.rabbitmq;

import com.rabbitmq.client.AMQP;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * An in-memory {@link PublishChannel} that records what was published and lets a test drive the
 * broker's half of the protocol explicitly: confirm, nack, return, shutdown.
 *
 * <p>A real test double, not a mock: it behaves like {@code amqp-client}'s {@code ChannelN}, including
 * the detail that matters for tag bookkeeping: {@code basicPublish} advances {@code nextPublishSeqNo}
 * before serialising properties or writing to the socket, so a failing publish on an open channel leaves
 * client and broker tags out of sync until {@link #resetAfterPublishFailure()} replaces the channel.
 */
final class RecordingPublishChannel implements PublishChannel {

    record Published(long deliveryTag, AmqpRoute route, AMQP.BasicProperties properties, byte[] body) {
    }

    private final List<Published> published = new ArrayList<>();

    private ConfirmHandler confirmHandler;
    private ReturnHandler returnHandler;
    private ShutdownHandler shutdownHandler;

    private long tagOffset;
    private long clientSeq = 1;
    private long brokerSeq = 1;
    private Exception publishFailure;
    private IOException closeFailure;
    private boolean closed;
    private boolean issuingTags = true;
    private boolean reset;

    void failNextPublishWith(IOException failure) {
        this.publishFailure = failure;
    }

    /** The real client throws an unchecked {@code AlreadyClosedException} on a channel already closed. */
    void failNextPublishWith(RuntimeException failure) {
        this.publishFailure = failure;
    }

    /**
     * The channel stays open but leaves confirm mode, as {@code amqp-client}'s automatic recovery leaves it
     * between swapping in a fresh channel and re-sending {@code confirm.select}: {@code nextPublishSeqNo}
     * reads 0 and a publish does not advance it, so every publish reports the same tag and the broker
     * confirms none of them.
     */
    void stopIssuingTags() {
        issuingTags = false;
    }

    void failCloseWith(IOException failure) {
        this.closeFailure = failure;
    }

    List<Published> published() {
        return List.copyOf(published);
    }

    Published last() {
        return published.get(published.size() - 1);
    }

    void confirm(long deliveryTag) {
        confirmHandler.handle(deliveryTag, false, true);
    }

    void confirmUpTo(long deliveryTag) {
        confirmHandler.handle(deliveryTag, true, true);
    }

    void nack(long deliveryTag) {
        confirmHandler.handle(deliveryTag, false, false);
    }

    void returnUnroutable(String messageId, int replyCode, String replyText) {
        returnHandler.handle(messageId, replyCode, replyText);
    }

    /** The channel goes away with every tag it issued. */
    void shutdown(Throwable cause) {
        shutdownHandler.handle(cause, tagOffset + clientSeq - 1);
    }

    /** A channel that was replaced goes away late: only tags up to {@code lastTag} were its own. */
    void shutdown(Throwable cause, long lastTag) {
        shutdownHandler.handle(cause, lastTag);
    }

    boolean isReset() {
        return reset;
    }

    boolean isClosed() {
        return closed;
    }

    @Override
    public long nextPublishSeqNo() {
        return issuingTags ? tagOffset + clientSeq : tagOffset;
    }

    @Override
    public void publish(AmqpRoute route, AMQP.BasicProperties properties, byte[] body) throws IOException {
        if (!issuingTags) {
            published.add(new Published(tagOffset, route, properties, body));
            return;
        }
        // Real ChannelN.basicPublish advances nextPublishSeqNo at entry, before transmitting.
        clientSeq++;
        if (publishFailure != null) {
            Exception failure = publishFailure;
            publishFailure = null;
            if (failure instanceof IOException io) {
                throw io;
            }
            throw (RuntimeException) failure;
        }
        published.add(new Published(tagOffset + brokerSeq++, route, properties, body));
    }

    @Override
    public void resetAfterPublishFailure() {
        if (closed) {
            return;
        }
        reset = true;
        long lastTag = tagOffset + clientSeq - 1;
        if (shutdownHandler != null) {
            shutdownHandler.handle(new IOException("channel reset after publish failure"), lastTag);
        }
        tagOffset = lastTag;
        clientSeq = 1;
        brokerSeq = 1;
    }

    @Override
    public void onConfirm(ConfirmHandler handler) {
        this.confirmHandler = handler;
    }

    @Override
    public void onReturn(ReturnHandler handler) {
        this.returnHandler = handler;
    }

    @Override
    public void onShutdown(ShutdownHandler handler) {
        this.shutdownHandler = handler;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        if (closeFailure != null) {
            throw closeFailure;
        }
    }
}
