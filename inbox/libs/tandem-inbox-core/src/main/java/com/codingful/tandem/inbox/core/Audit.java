package com.codingful.tandem.inbox.core;

import java.util.Objects;

/**
 * Who performs an operation on the marks and why (HLD-recovery §2, LLD-core §12.1), written in the
 * operation's record and in its log line.
 *
 * @param operator the person or the process that performs the operation
 * @param reason   why
 */
public record Audit(String operator, String reason) {

    /** The longest reason, in code points. */
    public static final int MAX_REASON = 1000;

    /**
     * @param operator not blank, at most 255 characters
     * @param reason   not blank, at most {@value #MAX_REASON} characters
     * @throws NullPointerException     when an argument is {@code null}
     * @throws IllegalArgumentException when an argument is blank or too long
     */
    public Audit {
        Bounded.require(operator, "operator");
        Objects.requireNonNull(reason, "reason");
        if (reason.isBlank()) {
            throw new IllegalArgumentException("reason must not be blank");
        }
        if (reason.codePointCount(0, reason.length()) > MAX_REASON) {
            throw new IllegalArgumentException("reason exceeds " + MAX_REASON + " characters");
        }
    }
}
