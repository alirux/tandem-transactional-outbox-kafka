package com.codingful.tandem.jdbc;

import java.util.Objects;
import java.util.Optional;

/**
 * The answer of a {@link FailureHandler} (HLD-failure-handler §3): block the aggregate, or discard the event and go on.
 * Immutable.
 *
 * <p>A discard's reason is stored with the row and shown by the Admin API, so it must not carry personal data or the
 * payload. The relay stores it behind {@code relay: }, which tells it from an operator's.
 *
 * @since 1.1
 */
public final class FailureDecision {

    private static final FailureDecision BLOCK = new FailureDecision(null, null);

    private final String reason;          // null for block()
    private final DiscardAction action;   // null unless discardAfter

    private FailureDecision(String reason, DiscardAction action) {
        this.reason = reason;
        this.action = action;
    }

    /** The row becomes {@code FAILED} and its aggregate waits until an operator replays or discards it. */
    public static FailureDecision block() {
        return BLOCK;
    }

    /**
     * The row becomes {@code DISCARDED} and its aggregate goes on with the next event.
     *
     * @param reason why, stored with the row
     * @return the decision
     * @throws NullPointerException     if {@code reason} is {@code null}
     * @throws IllegalArgumentException if {@code reason} is blank
     */
    public static FailureDecision discard(String reason) {
        return new FailureDecision(checked(reason), null);
    }

    /**
     * As {@link #discard}, once {@code action} has succeeded. If it throws, the row is blocked instead. It does not run
     * for a discard the relay's guard refuses, nor again when only the write of the decision is repeated.
     *
     * @param reason why, stored with the row
     * @param action what to do first, such as copying the event elsewhere
     * @return the decision
     * @throws NullPointerException     if {@code reason} or {@code action} is {@code null}
     * @throws IllegalArgumentException if {@code reason} is blank
     */
    public static FailureDecision discardAfter(String reason, DiscardAction action) {
        return new FailureDecision(checked(reason), Objects.requireNonNull(action, "action"));
    }

    private static String checked(String reason) {
        if (Objects.requireNonNull(reason, "reason").isBlank()) {
            throw new IllegalArgumentException("reason must not be blank");
        }
        return reason;
    }

    /** {@code false} for {@link #block()}. */
    public boolean isDiscard() {
        return reason != null;
    }

    /** Empty for {@link #block()}. */
    public Optional<String> reason() {
        return Optional.ofNullable(reason);
    }

    /** Present for {@link #discardAfter} only. */
    public Optional<DiscardAction> action() {
        return Optional.ofNullable(action);
    }

    /** Never the reason: the application writes it, and may quote its data. */
    @Override
    public String toString() {
        return "FailureDecision{discard=" + isDiscard() + ", action=" + (action != null) + '}';
    }
}
