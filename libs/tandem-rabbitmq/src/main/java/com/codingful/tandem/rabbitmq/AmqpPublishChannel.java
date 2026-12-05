package com.codingful.tandem.rabbitmq;

import com.codingful.tandem.core.exception.TandemConfigurationException;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** {@link PublishChannel} over a real AMQP connection: confirms enabled, mandatory publishing (§1). */
final class AmqpPublishChannel implements PublishChannel {

    private static final Logger LOG = LoggerFactory.getLogger(AmqpPublishChannel.class);

    private static final boolean MANDATORY = true;

    private final Connection connection;

    /** Replaced only under the relay's publish lock, which every publish holds (§2). */
    private volatile Channel channel;

    /** The delivery tags issued by the channels the current one replaced. */
    private long tagOffset;

    /** The channel's own sequence number behind the tag {@link #nextPublishSeqNo()} issued last. */
    private long issuedSeqNo;

    /** Recoveries of the current channel begun so far, and whether the last one has not ended yet. */
    private final AtomicLong recoveriesStarted = new AtomicLong();
    private volatile boolean recovering;

    /** {@link #recoveriesStarted} when {@link #nextPublishSeqNo()} issued its last tag. */
    private long issuedInRecovery;

    private volatile ConfirmHandler confirmHandler;
    private volatile ReturnHandler returnHandler;
    private volatile ShutdownHandler shutdownHandler;

    /** For tests: {@link #open} is the way in, and puts {@code channel} in confirm mode first. */
    AmqpPublishChannel(Connection connection, Channel channel) {
        this.connection = connection;
        this.channel = channel;
        attach(channel, 0);
    }

    /**
     * Opens the connection and the publish channel, verifies the exchange exists, and switches the
     * channel into confirm mode.
     *
     * @throws TandemConfigurationException if the broker is unreachable or the exchange does not exist
     */
    static AmqpPublishChannel open(ConnectionFactory factory, String exchange) {
        // The client reconnects on its own; pending confirms do not survive it, which onShutdown
        // handles by failing them retriably (§1).
        factory.setAutomaticRecoveryEnabled(true);
        Connection connection = null;
        try {
            connection = factory.newConnection();
            verifyExchange(connection, exchange);
            Channel channel = connection.createChannel();
            channel.confirmSelect();
            return new AmqpPublishChannel(connection, channel);
        } catch (TandemConfigurationException alreadyDiagnosed) {
            closeQuietly(connection);
            throw alreadyDiagnosed;
        } catch (Exception failure) {
            closeQuietly(connection);
            throw new TandemConfigurationException("Cannot open the AMQP publish channel to "
                    + factory.getHost() + ":" + factory.getPort() + " - " + failure.getMessage(), failure);
        }
    }

    /**
     * A passive declare, never an active one: which exchanges and queues exist is the operator's
     * design, and Tandem does not own the consumer's side of the system (§1). Run on a throwaway
     * channel because a failed passive declare closes the channel it runs on.
     */
    private static void verifyExchange(Connection connection, String exchange) throws IOException {
        if (exchange.isEmpty()) {
            return;   // AMQP's default exchange always exists and cannot be declared, passively or not
        }
        Channel probe = connection.createChannel();
        try {
            probe.exchangeDeclarePassive(exchange);
        } catch (IOException missing) {
            throw new TandemConfigurationException("The AMQP exchange `" + exchange + "` does not exist."
                    + " Tandem never declares topology: create the exchange (and the bindings its"
                    + " consumers need) before starting the relay (LLD-rabbitmq §1).", missing);
        } finally {
            closeQuietly(probe);
        }
    }

    @Override
    public long nextPublishSeqNo() {
        reopenIfClosed();
        issuedInRecovery = recoveriesStarted.get();
        issuedSeqNo = channel.getNextPublishSeqNo();
        return tagOffset + issuedSeqNo;
    }

    /**
     * Reopens a closed publishing channel on the same live connection, whether the broker closed it over
     * a channel-level error (a publish to an exchange that no longer exists; connection recovery never
     * reopens such a channel) or {@link #resetAfterPublishFailure()} closed it after a failed publish
     * advanced {@code nextPublishSeqNo} without reaching the broker. Tags keep counting across the
     * replacement, so a late confirm or shutdown of the old channel never settles a publish of the new one.
     */
    private void reopenIfClosed() {
        Channel closed = channel;
        if (closed.isOpen() || !connection.isOpen()) {
            return;   // open, or the whole connection is down and its recovery reopens the channel
        }
        Channel replacement = null;
        try {
            replacement = connection.createChannel();
            replacement.confirmSelect();
            // A channel at sequence number 0 was never put back in confirm mode and issued no tag.
            long issued = tagOffset + Math.max(closed.getNextPublishSeqNo() - 1, 0);
            attach(replacement, issued);
            channel = replacement;
            tagOffset = issued;
            recovering = false;
        } catch (IOException | RuntimeException reopenFailure) {
            // The closed channel stays in place: the publish fails on it, retriably whatever reason the
            // broker closed it with (LLD-rabbitmq §4), and the next publish tries again.
            closeQuietly(replacement);
            LOG.warn("Reopening the AMQP publish channel failed host:{}, port:{}", connection.getAddress(),
                    connection.getPort(), reopenFailure);
        }
    }

    /** Relays the channel's callbacks to the registered handlers, its delivery tags shifted by {@code offset}. */
    private void attach(Channel target, long offset) {
        target.addConfirmListener(
                (deliveryTag, multiple) -> confirmHandler.handle(offset + deliveryTag, multiple, true),
                (deliveryTag, multiple) -> confirmHandler.handle(offset + deliveryTag, multiple, false));
        target.addReturnListener(returned -> returnHandler.handle(returned.getProperties().getMessageId(),
                returned.getReplyCode(), returned.getReplyText()));
        if (target instanceof Recoverable recoverable) {
            recoverable.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recovered) {
                    if (target == channel) {
                        recovering = true;
                        recoveriesStarted.incrementAndGet();
                    }
                }

                @Override
                public void handleRecovery(Recoverable recovered) {
                    if (target == channel) {
                        recovering = false;
                    }
                }
            });
        }
        target.addShutdownListener(cause -> {
            ShutdownHandler handler = shutdownHandler;
            if (handler != null) {
                handler.handle(cause, offset + target.getNextPublishSeqNo() - 1);
            }
        });
    }

    /**
     * Automatic recovery swaps a fresh channel in under the same {@link Channel} object, on a thread of its
     * own that takes no lock of the relay's, and only afterwards sends it {@code confirm.select}: until then
     * its sequence number reads 0 and a publish does not advance it, and afterwards it counts again from 1.
     * The client also counts from 1 a moment <i>before</i> the {@code confirm.select} leaves, so a publish in
     * that moment can reach the broker ahead of it, outside confirm mode, and every later tag would then be
     * one off the broker's. So nothing is published while a recovery has not ended, and a publish that a
     * recovery began during closes the channel: its tags can no longer be trusted, and the replacement
     * counts on from them. The sequence number is checked too, before publishing, so a message is not sent
     * on a channel that will never confirm it, and after, because the swap can land in between.
     */
    @Override
    public void publish(AmqpRoute route, AMQP.BasicProperties properties, byte[] body) throws IOException {
        Channel target = channel;
        long expected = issuedSeqNo;
        long recovery = issuedInRecovery;
        if (expected == 0 || recovering || recoveriesStarted.get() != recovery
                || target.getNextPublishSeqNo() != expected) {
            throw new RecoveringException("The AMQP publish channel is recovering and not issuing delivery tags"
                    + " yet; nothing was published");
        }
        target.basicPublish(route.exchange(), route.routingKey(), MANDATORY, properties, body);
        if (recoveriesStarted.get() != recovery) {
            throw new IOException("The AMQP publish channel began a recovery during the publish; the message may"
                    + " have reached the broker outside confirm mode");
        }
        if (target.getNextPublishSeqNo() != expected + 1) {
            throw new RecoveringException("The AMQP publish channel recovered during the publish; its delivery"
                    + " tag is unknown");
        }
    }

    @Override
    public void resetAfterPublishFailure() {
        Channel current = channel;
        if (current.isOpen()) {
            LOG.warn("Closing AMQP publish channel after failed publish host:{}, port:{}",
                    connection.getAddress(), connection.getPort());
            closeQuietly(current);
        }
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
        try {
            closeQuietly(channel);
        } finally {
            closeQuietly(connection);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // Closing is best-effort: the broker may already have closed this channel or connection,
            // and a failure here would mask whatever is actually being handled.
        }
    }
}
