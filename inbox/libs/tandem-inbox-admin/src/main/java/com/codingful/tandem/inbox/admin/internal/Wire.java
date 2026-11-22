package com.codingful.tandem.inbox.admin.internal;

import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.Operation;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.List;

/**
 * The records on the wire, as the contract names them (LLD-admin §2.4, §3). Jackson annotations only, which
 * Jackson 2 and 3 share; times are rendered here as ISO 8601 text in UTC, so their form does not depend on the
 * application's mapper. A {@code null} is never sent.
 */
public final class Wire {

    private Wire() {
    }

    /** @return the instant as ISO 8601 in UTC, {@code null} for none */
    static String time(Instant instant) {
        return instant == null ? null : DateTimeFormatter.ISO_INSTANT.format(instant);
    }

    /**
     * {@code MarkView}.
     *
     * @param consumer    the consumer name
     * @param source      the source
     * @param stream      the stream
     * @param aggregateId the aggregate
     * @param mark        the highest id applied or set
     * @param recentIds   the last ids, newest first
     * @param position    the position of the last applied record, absent when none
     * @param updatedAt   the time of the last write
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record MarkView(String consumer, String source, String stream, String aggregateId, long mark,
            List<Long> recentIds, PositionView position, String updatedAt) {

        static MarkView of(String consumer, MarkKey key, Mark mark) {
            return new MarkView(consumer, key.source(), key.stream(), key.aggregateId(), mark.mark(),
                    mark.recentIds(), mark.position() == null ? null
                            : new PositionView(mark.position().partition(), mark.position().offset()),
                    time(mark.updatedAt()));
        }
    }

    /**
     * {@code Position}.
     *
     * @param partition the partition
     * @param offset    the offset
     */
    public record PositionView(int partition, long offset) {
    }

    /**
     * {@code SkipRequest}; every field required.
     *
     * @param consumer    the consumer name
     * @param source      the source
     * @param stream      the stream
     * @param aggregateId the aggregate
     * @param eventId     the id to skip
     * @param reason      why
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record SkipRequest(String consumer, String source, String stream, String aggregateId, Long eventId,
            String reason) {
    }

    /**
     * {@code ResetRequest}.
     *
     * @param consumer                   the consumer name
     * @param source                     the source
     * @param stream                     the stream, optional
     * @param aggregateId                the aggregate, optional, needs the stream
     * @param fromId                     the first id to apply again
     * @param reason                     why
     * @param dryRun                     write nothing, optional
     * @param acknowledgeConsumerStopped the caller states the consumer is stopped, optional
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ResetRequest(String consumer, String source, String stream, String aggregateId, Long fromId,
            String reason, Boolean dryRun, Boolean acknowledgeConsumerStopped) {
    }

    /**
     * {@code DeleteRequest}.
     *
     * @param consumer                   the consumer name
     * @param reason                     why
     * @param dryRun                     write nothing, optional
     * @param acknowledgeConsumerStopped the caller states the consumer is stopped, optional
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record DeleteRequest(String consumer, String reason, Boolean dryRun, Boolean acknowledgeConsumerStopped) {
    }

    /**
     * {@code MarksResult}.
     *
     * @param dryRun      whether nothing was written
     * @param marks       how many marks were, or would be, changed
     * @param lastWriteAt the latest write to the selected marks before the request, absent when none
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record MarksResult(boolean dryRun, long marks, String lastWriteAt) {
    }

    /**
     * {@code Operation}.
     *
     * @param id           the record's id
     * @param kind         the kind
     * @param consumer     the consumer name
     * @param source       the source, absent for a delete
     * @param stream       the stream, absent when none was selected
     * @param aggregateId  the aggregate, absent for many marks
     * @param eventId      the skipped id, or the first id to apply again
     * @param markBefore   the mark before, one aggregate only
     * @param markAfter    the mark after a skip or a reset
     * @param marksChanged how many marks changed
     * @param operator     who
     * @param reason       why
     * @param performedAt  when
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record OperationView(long id, String kind, String consumer, String source, String stream,
            String aggregateId, Long eventId, Long markBefore, Long markAfter, long marksChanged, String operator,
            String reason, String performedAt) {

        static OperationView of(Operation o) {
            return new OperationView(o.id(), o.kind().name(), o.consumer(), o.source(), o.stream(), o.aggregateId(),
                    o.eventId(), o.markBefore(), o.markAfter(), o.marksChanged(), o.operator(), o.reason(),
                    time(o.performedAt()));
        }
    }

    /**
     * {@code OperationPage}.
     *
     * @param items      the operations, newest first
     * @param nextCursor the cursor of the next page, absent on the last
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record OperationPage(List<OperationView> items, String nextCursor) {
    }

    /**
     * {@code ProblemDetail}: RFC 9457, always with a detail.
     *
     * @param type   the problem type URL
     * @param title  the summary of the type
     * @param status the HTTP status
     * @param detail what happened
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Problem(String type, String title, int status, String detail) {
    }
}
