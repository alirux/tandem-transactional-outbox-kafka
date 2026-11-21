package com.codingful.tandem.inbox.kafka;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.InboxSpanAttributes;
import com.codingful.tandem.inbox.core.port.InboxSpanRecorder;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.MDC;

/**
 * Puts the ids of the event in the SLF4J MDC around the handler (HLD-observability §2,
 * LLD-observability §5), so the application's own log lines carry them: {@value #CE_ID},
 * {@value #CE_SUBJECT}, {@value #CE_SOURCE} and, when the record has them, {@value #CORRELATION_ID} and
 * {@value #TRACE_ID}. The values those keys had before are put back when the scope closes.
 *
 * <pre>{@code
 * Inbox inbox = MarkInbox.builder("billing", store, transactions)
 *         .spans(new MdcInboxSpanRecorder())
 *         .build();
 * }</pre>
 *
 * <p>Shaped as a span recorder so that the core runs it around the handler on every tier; combine it with
 * a tracing recorder through {@link InboxSpanRecorder#composite}. Stateless and thread safe.
 */
public final class MdcInboxSpanRecorder implements InboxSpanRecorder {

    /** The MDC key of the event id. */
    public static final String CE_ID = "ce_id";
    /** The MDC key of the aggregate. */
    public static final String CE_SUBJECT = "ce_subject";
    /** The MDC key of the producer. */
    public static final String CE_SOURCE = "ce_source";
    /** The MDC key of the {@code correlation-id} header. */
    public static final String CORRELATION_ID = "correlation_id";
    /** The MDC key of the trace id, read from {@code traceparent}. */
    public static final String TRACE_ID = "trace_id";

    /** Creates the recorder. */
    public MdcInboxSpanRecorder() {
    }

    @Override
    public boolean isEnabled() {
        return true;
    }

    @Override
    public Span start(String consumer, InboxEvent event) {
        Map<String, String> values = new LinkedHashMap<>();
        values.put(CE_ID, Long.toString(event.id()));
        values.put(CE_SUBJECT, event.aggregateId());
        values.put(CE_SOURCE, event.source());
        String correlationId = event.traceHeaders().get(InboxSpanAttributes.CORRELATION_ID_HEADER);
        if (correlationId != null) {
            values.put(CORRELATION_ID, correlationId);
        }
        String traceId = traceId(event.traceHeaders().get("traceparent"));
        if (traceId != null) {
            values.put(TRACE_ID, traceId);
        }
        return new Span() {
            @Override
            public Scope makeCurrent() {
                Map<String, String> previous = new LinkedHashMap<>();
                values.forEach((key, value) -> {
                    previous.put(key, MDC.get(key));
                    MDC.put(key, value);
                });
                return () -> previous.forEach((key, value) -> {
                    if (value == null) {
                        MDC.remove(key);
                    } else {
                        MDC.put(key, value);
                    }
                });
            }
        };
    }

    /** The second field of a W3C {@code traceparent}, {@code version-traceid-spanid-flags}; else {@code null}. */
    static String traceId(String traceparent) {
        if (traceparent == null) {
            return null;
        }
        String[] fields = traceparent.split("-");
        return fields.length >= 4 && fields[1].length() == 32 ? fields[1] : null;
    }
}
