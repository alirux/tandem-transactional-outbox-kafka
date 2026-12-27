package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import java.util.Objects;

/**
 * An event whose retries are over, as a {@link FailureHandler} receives it (HLD-failure-handler §3). Immutable; an
 * application's test builds one with {@link #builder()}.
 *
 * @since 1.1
 */
public final class FailedDelivery {

    private final OutboxRecord record;
    private final Throwable error;

    private FailedDelivery(Builder b) {
        this.record = Objects.requireNonNull(b.record, "record");
        this.error = Objects.requireNonNull(b.error, "error");
    }

    /** The row as it was claimed, payload and headers included. */
    public OutboxRecord record() {
        return record;
    }

    /**
     * What the dispatcher reported: usually an {@link OutboxDispatchException}, with the broker's exception as its cause
     * when there is one.
     */
    public Throwable error() {
        return error;
    }

    /** Attempts made, the last one included: one more than {@code record().attempts()}. */
    public int attempts() {
        return record.attempts() + 1;
    }

    /** Whether the dispatcher called the error final, as opposed to the attempts being exhausted. */
    public boolean isPermanent() {
        return error instanceof OutboxDispatchException verdict && !verdict.isRetriable();
    }

    /** Whether the message itself is why it cannot be delivered ({@link OutboxDispatchException#isMessageFault()}). */
    public boolean isMessageFault() {
        return error instanceof OutboxDispatchException verdict && verdict.isMessageFault();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Never the error's message, which may quote the payload. */
    @Override
    public String toString() {
        return "FailedDelivery{record=" + record
                + ", attempts=" + attempts()
                + ", permanent=" + isPermanent()
                + ", messageFault=" + isMessageFault()
                + ", errorType=" + error.getClass().getName() + '}';
    }

    /**
     * Builds a {@link FailedDelivery} from the two values the others derive from.
     *
     * @since 1.1
     */
    public static final class Builder {
        private OutboxRecord record;
        private Throwable error;

        private Builder() {
        }

        /** Required. */
        public Builder record(OutboxRecord record) {
            this.record = record;
            return this;
        }

        /** Required: the dispatcher's own exception, not one that wraps it. */
        public Builder error(Throwable error) {
            this.error = error;
            return this;
        }

        /** @throws NullPointerException if {@code record} or {@code error} is unset */
        public FailedDelivery build() {
            return new FailedDelivery(this);
        }
    }
}
