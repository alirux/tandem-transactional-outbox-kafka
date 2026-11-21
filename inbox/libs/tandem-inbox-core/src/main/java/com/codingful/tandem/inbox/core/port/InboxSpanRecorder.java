package com.codingful.tandem.inbox.core.port;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Outcome;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * What runs around each {@code apply} (HLD-observability §2, §3, LLD-observability §2.1): a span child of
 * the record's trace context, the ids of the event in the logging context. The default is a no-op:
 * {@link #isEnabled()} is {@code false} and the inbox then calls nothing.
 *
 * <p>{@link #start} is called once per {@code apply}; the conditional write and the handler run inside
 * {@link Span#makeCurrent()}; {@link Span#end} or {@link Span#fail} is called once, when {@code apply}
 * returns or throws, before the transaction ends. Never the payload.
 *
 * <p><b>SPI:</b> the application or a third party implements this interface and Tandem Inbox calls it.
 * A method added in a minor version is always {@code default}, so an existing implementation keeps
 * working (HLD-api-stability §2).
 */
public interface InboxSpanRecorder {

    /** The no-op default. */
    InboxSpanRecorder NOOP = new InboxSpanRecorder() {
    };

    /** @return {@code true} once a real recorder is wired */
    default boolean isEnabled() {
        return false;
    }

    /**
     * @param consumer the consumer name
     * @param event    the event being applied
     * @return the span of this {@code apply}, {@link Span#NOOP} for none
     */
    default Span start(String consumer, InboxEvent event) {
        return Span.NOOP;
    }

    /**
     * Combines recorders: each is started, made current, ended in the order given and closed in the
     * reverse order. A failure of one is logged and never reaches {@code apply}.
     *
     * @param recorders the recorders; the disabled ones are left out
     * @return {@link #NOOP} when none is enabled, the one recorder when one is, else their composite
     * @throws NullPointerException when a recorder is {@code null}
     */
    static InboxSpanRecorder composite(InboxSpanRecorder... recorders) {
        List<InboxSpanRecorder> enabled = new ArrayList<>();
        for (InboxSpanRecorder recorder : recorders) {
            if (Objects.requireNonNull(recorder, "recorder").isEnabled()) {
                enabled.add(recorder);
            }
        }
        if (enabled.isEmpty()) {
            return NOOP;
        }
        return enabled.size() == 1 ? enabled.get(0) : new CompositeSpanRecorder(enabled);
    }

    /** The span of one {@code apply}. */
    interface Span {

        /** The span that does nothing. */
        Span NOOP = new Span() {
        };

        /** @return the scope in which the conditional write and the handler run; closed once */
        default Scope makeCurrent() {
            return Scope.NOOP;
        }

        /** @param outcome what {@code apply} returned */
        default void end(Outcome outcome) {
        }

        /** @param failure what {@code apply} threw */
        default void fail(Throwable failure) {
        }
    }

    /** The scope of a span on the calling thread. */
    interface Scope extends AutoCloseable {

        /** The scope that does nothing. */
        Scope NOOP = () -> { };

        /** Restores what was current before; never throws. */
        @Override
        void close();
    }
}

/** The composite of {@link InboxSpanRecorder#composite}: each recorder isolated from the others. */
final class CompositeSpanRecorder implements InboxSpanRecorder {

    private static final Logger LOG = System.getLogger("com.codingful.tandem.inbox.core");

    private final List<InboxSpanRecorder> recorders;

    CompositeSpanRecorder(List<InboxSpanRecorder> recorders) {
        this.recorders = List.copyOf(recorders);
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public Span start(String consumer, InboxEvent event) {
        List<Span> spans = new ArrayList<>(recorders.size());
        for (InboxSpanRecorder recorder : recorders) {
            try {
                spans.add(Objects.requireNonNull(recorder.start(consumer, event), "span"));
            } catch (RuntimeException e) {
                warn(recorder, e);
            }
        }
        return new Span() {
            @Override
            public Scope makeCurrent() {
                List<Scope> scopes = new ArrayList<>(spans.size());
                for (Span span : spans) {
                    try {
                        scopes.add(Objects.requireNonNull(span.makeCurrent(), "scope"));
                    } catch (RuntimeException e) {
                        warn(span, e);
                    }
                }
                return () -> {
                    for (int i = scopes.size() - 1; i >= 0; i--) {
                        try {
                            scopes.get(i).close();
                        } catch (RuntimeException e) {
                            warn(scopes.get(i), e);
                        }
                    }
                };
            }

            @Override
            public void end(Outcome outcome) {
                for (Span span : spans) {
                    try {
                        span.end(outcome);
                    } catch (RuntimeException e) {
                        warn(span, e);
                    }
                }
            }

            @Override
            public void fail(Throwable failure) {
                for (Span span : spans) {
                    try {
                        span.fail(failure);
                    } catch (RuntimeException e) {
                        warn(span, e);
                    }
                }
            }
        };
    }

    private static void warn(Object part, RuntimeException e) {
        LOG.log(Level.WARNING, () -> "span recorder failed: " + part.getClass().getName() + " " + e.getClass().getName());
    }
}
