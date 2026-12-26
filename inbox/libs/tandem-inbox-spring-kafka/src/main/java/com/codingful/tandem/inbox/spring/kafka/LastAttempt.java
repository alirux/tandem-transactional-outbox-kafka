package com.codingful.tandem.inbox.spring.kafka;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import java.util.Objects;

/**
 * The last event each thread gave to an inbox, with the consumer name and the stream of its mark: what an
 * {@link InboxSkipRecoverer} needs to record the skip on the mark the event was refused by, since the names of
 * the listener are not in the record (LLD-spring §8.2). The error handler runs on the thread of the listener.
 */
final class LastAttempt implements InboxSpanRecorder {

    /** An event as its inbox read it, and the consumer name of that inbox. */
    record Attempt(String consumer, InboxEvent event) {
    }

    private static final ThreadLocal<Attempt> LAST = new ThreadLocal<>();

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public Span start(String consumer, InboxEvent event) {
        LAST.set(new Attempt(consumer, event));
        return Span.NOOP;
    }

    /**
     * @param event the event given up on, read under any stream
     * @return the last attempt of this thread when it was of that event, else {@code null}
     */
    static Attempt of(InboxEvent event) {
        Attempt last = LAST.get();
        return last != null && last.event().id() == event.id() && last.event().source().equals(event.source())
                && last.event().aggregateId().equals(event.aggregateId())
                && Objects.equals(last.event().position(), event.position()) ? last : null;
    }
}
