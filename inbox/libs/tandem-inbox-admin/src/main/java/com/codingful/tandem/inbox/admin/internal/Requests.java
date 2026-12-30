package com.codingful.tandem.inbox.admin.internal;

import com.codingful.tandem.inbox.core.Audit;
import java.security.Principal;
import java.util.function.Supplier;

/**
 * The validation of the request values (LLD-admin §2.4), before any transaction, as {@code 400
 * invalid-parameter} problems whose detail names the field. The rules are the core's ({@code MarkKey},
 * {@code MarkSelector}, {@code Audit}), stated again here so that a refusal names the field.
 */
final class Requests {

    /** The longest name, in code points. */
    static final int MAX_NAME = 255;

    /** Who is written in the audit record when the host authenticates no one. */
    static final String UNAUTHENTICATED = "unauthenticated";

    private Requests() {
    }

    /** @return the value, when it is a name: not blank, at most 255 code points */
    static String name(String field, String value) {
        if (value == null) {
            throw AdminException.invalid(field + " is required");
        }
        if (value.isBlank()) {
            throw AdminException.invalid(field + " must not be blank");
        }
        if (value.codePointCount(0, value.length()) > MAX_NAME) {
            throw AdminException.invalid(field + " exceeds " + MAX_NAME + " characters");
        }
        return value;
    }

    /** @return the value when present and a name; {@code null} when absent */
    static String optionalName(String field, String value) {
        return value == null ? null : name(field, value);
    }

    /** @return the value, required */
    static long required(String field, Long value) {
        if (value == null) {
            throw AdminException.invalid(field + " is required");
        }
        return value;
    }

    /**
     * Runs an operation on marks chosen by the request's {@code source} and {@code stream}. A store refuses a value
     * its columns would change (LLD-mysql §3), which only it knows: the refusal is a problem of the request too, and
     * its message names the field.
     *
     * @return what {@code operation} returned
     */
    static <T> T onKeys(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (IllegalArgumentException e) {
            throw AdminException.invalid(e.getMessage());
        }
    }

    /** @return the audit of the operator and the reason */
    static Audit audit(Principal principal, String reason) {
        if (reason == null) {
            throw AdminException.invalid("reason is required");
        }
        if (reason.isBlank()) {
            throw AdminException.invalid("reason must not be blank");
        }
        if (reason.codePointCount(0, reason.length()) > Audit.MAX_REASON) {
            throw AdminException.invalid("reason exceeds " + Audit.MAX_REASON + " characters");
        }
        return new Audit(operator(principal), reason);
    }

    /** The principal's name, cut to 255 code points, or {@value #UNAUTHENTICATED}. */
    static String operator(Principal principal) {
        String name = principal == null ? null : principal.getName();
        if (name == null || name.isBlank()) {
            return UNAUTHENTICATED;
        }
        if (name.codePointCount(0, name.length()) > MAX_NAME) {
            return name.substring(0, name.offsetByCodePoints(0, MAX_NAME));
        }
        return name;
    }

    /** Refuses anything but a dry run or an acknowledged stop of the consumer. */
    static boolean dryRunOrAcknowledged(Boolean dryRun, Boolean acknowledgeConsumerStopped) {
        boolean dry = Boolean.TRUE.equals(dryRun);
        if (!dry && !Boolean.TRUE.equals(acknowledgeConsumerStopped)) {
            throw new AdminException(Problems.CONSUMER_STOP_NOT_ACKNOWLEDGED,
                    "Stop every instance of the consumer, then send acknowledgeConsumerStopped: true, or send a dryRun");
        }
        return dry;
    }
}
