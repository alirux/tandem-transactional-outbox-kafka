package com.codingful.tandem.admin.internal.outbox;

/** Thrown by {@link OutboxAdminService#replayMessage} when the row cannot be replayed in its current state. */
final class MessageNotReplayableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    MessageNotReplayableException(long id) {
        super("Outbox message " + id + " is not in a replayable state (must be DONE, FAILED or DISCARDED, with no later"
                + " message of its aggregate IN_FLIGHT)");
    }
}
