package com.codingful.tandem.core.exception;

/**
 * Publishing a record to the broker failed (LLD-core §3, Q17). Carries the dispatcher's
 * <strong>retriable-vs-permanent verdict</strong>: the {@code tandem-kafka} dispatcher classifies the
 * Kafka error (LLD-kafka §4) and sets it, so the {@code tandem-jdbc} relay routes the failure to
 * {@code markForRetry} (retriable) or {@code markFailed} (permanent) without knowing any Kafka type.
 *
 * <p>A permanent failure may also say that the message itself is the reason
 * ({@link #messageFault(String, Throwable)}). The constructors never do.
 */
public class OutboxDispatchException extends TandemException {

    private static final long serialVersionUID = 4090021064261249161L;

    private final boolean retriable;
    private final boolean messageFault;

    /**
     * A failure that is not the message's fault.
     *
     * @param message   what failed; stored with the row
     * @param retriable whether the same send may succeed later
     */
    public OutboxDispatchException(String message, boolean retriable) {
        super(message);
        this.retriable = retriable;
        this.messageFault = false;
    }

    /**
     * A failure that is not the message's fault, with what caused it.
     *
     * @param message   what failed; stored with the row
     * @param retriable whether the same send may succeed later
     * @param cause     the underlying error; may be {@code null}
     */
    public OutboxDispatchException(String message, boolean retriable, Throwable cause) {
        super(message, cause);
        this.retriable = retriable;
        this.messageFault = false;
    }

    /** The message's fault, which is always permanent: private, so "retriable and at fault" cannot be written. */
    private OutboxDispatchException(String message, Throwable cause) {
        super(message, cause);
        this.retriable = false;
        this.messageFault = true;
    }

    /**
     * Permanent because of the message itself: sent again unchanged, to a healthy broker, it fails again.
     *
     * @param message what is wrong with the message; stored with the row, so it should not quote the payload
     * @param cause   the underlying error; may be {@code null}
     * @return a permanent failure whose {@link #isMessageFault()} is {@code true}
     * @since 1.1
     */
    public static OutboxDispatchException messageFault(String message, Throwable cause) {
        return new OutboxDispatchException(message, cause);
    }

    /**
     * As {@link #messageFault(String, Throwable)}, without an underlying error.
     *
     * @param message what is wrong with the message; stored with the row, so it should not quote the payload
     * @return a permanent failure whose {@link #isMessageFault()} is {@code true}
     * @since 1.1
     */
    public static OutboxDispatchException messageFault(String message) {
        return new OutboxDispatchException(message, (Throwable) null);
    }

    /** {@code true} → the relay should retry with backoff; {@code false} → fail the row permanently. */
    public boolean isRetriable() {
        return retriable;
    }

    /**
     * Whether the message itself is why it cannot be delivered. {@code false} for any other permanent failure, such
     * as a missing permission, and for a dispatcher that does not say.
     *
     * @since 1.1
     */
    public boolean isMessageFault() {
        return messageFault;
    }
}
