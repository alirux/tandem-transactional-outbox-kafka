package com.codingful.tandem.inbox.core;

import java.time.Instant;
import java.util.Objects;

/**
 * One operation on the marks, as recorded in the audit trail ({@code tandem_inbox_operation},
 * HLD-data-model §3, LLD-admin §1.1). Read with {@link com.codingful.tandem.inbox.core.port.InboxAdmin#operations}.
 *
 * @param id           the record's id, growing with each operation
 * @param kind         what was done
 * @param consumer     the consumer name
 * @param source       the selected source; {@code null} for a {@link OperationKind#DELETE}
 * @param stream       the selected stream; {@code null} when the selector names none
 * @param aggregateId  the selected aggregate; {@code null} for an operation on many marks
 * @param eventId      the skipped id for a skip, the first id to apply again for a reset; otherwise {@code null}
 * @param markBefore   the mark before, for one aggregate; {@code null} when it had none or for many marks
 * @param markAfter    the mark after a skip or a reset; otherwise {@code null}
 * @param marksChanged how many marks the operation changed, not negative
 * @param operator     who made it
 * @param reason       why
 * @param performedAt  when
 */
public record Operation(long id, OperationKind kind, String consumer, String source, String stream,
        String aggregateId, Long eventId, Long markBefore, Long markAfter, long marksChanged,
        String operator, String reason, Instant performedAt) {

    /**
     * @param id           the record's id, growing with each operation
     * @param kind         what was done
     * @param consumer     the consumer name
     * @param source       the selected source; {@code null} for a {@link OperationKind#DELETE}
     * @param stream       the selected stream; {@code null} when the selector names none
     * @param aggregateId  the selected aggregate; {@code null} for an operation on many marks
     * @param eventId      the skipped id for a skip, the first id to apply again for a reset; otherwise {@code null}
     * @param markBefore   the mark before, for one aggregate; {@code null} when it had none or for many marks
     * @param markAfter    the mark after a skip or a reset; otherwise {@code null}
     * @param marksChanged how many marks the operation changed, not negative
     * @param operator     who made it
     * @param reason       why
     * @param performedAt  when
     * @throws NullPointerException     when {@code kind}, {@code consumer}, {@code operator}, {@code reason} or
     *                                  {@code performedAt} is {@code null}
     * @throws IllegalArgumentException when {@code marksChanged} is negative
     */
    public Operation {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(operator, "operator");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(performedAt, "performedAt");
        if (marksChanged < 0) {
            throw new IllegalArgumentException("marksChanged must not be negative: " + marksChanged);
        }
    }
}
