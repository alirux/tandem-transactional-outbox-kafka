package com.codingful.tandem.inbox.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.MarkInbox;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.InMemoryMarkStore;
import com.codingful.tandem.inbox.test.InMemoryTransactions;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

/** The MDC around the handler (LLD-observability §5), through {@code MarkInbox} on the in memory store. */
class MdcInboxSpanRecorderTest {

    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    private final InMemoryTransactions transactions = new InMemoryTransactions();
    private final MarkInbox inbox = MarkInbox.builder("billing", new InMemoryMarkStore(transactions), transactions)
            .spans(new MdcInboxSpanRecorder())
            .build();

    @AfterEach
    void clear() {
        MDC.clear();
    }

    private Map<String, String> seenByTheHandler(InboxEvent event) {
        Map<String, String> seen = new HashMap<>();
        transactions.run(() -> inbox.apply(event, () -> seen.putAll(MDC.getCopyOfContextMap())));
        return seen;
    }

    @Test
    void theHandlerSeesTheIdsAndTheyAreGoneAfterwards() {
        InboxEvent event = new InboxEvent("orders-service", 7, "order-1", "orders", new Position(0, 3), null,
                Map.of("traceparent", TRACEPARENT, "correlation-id", "corr-9"));

        assertThat(seenByTheHandler(event)).containsExactlyInAnyOrderEntriesOf(Map.of(
                "ce_id", "7", "ce_subject", "order-1", "ce_source", "orders-service",
                "correlation_id", "corr-9", "trace_id", "4bf92f3577b34da6a3ce929d0e0e4736"));
        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
    }

    @Test
    void theOptionalKeysAreAbsentWithoutTheirHeaders() {
        assertThat(seenByTheHandler(InboxEvent.of("orders-service", 7, "order-1", "orders", null)))
                .containsOnlyKeys("ce_id", "ce_subject", "ce_source");
    }

    @Test
    void aPreviousValueIsPutBack() {
        MDC.put("ce_id", "outer");
        MDC.put("request", "r-1");
        Map<String, String> seen = seenByTheHandler(InboxEvent.of("orders-service", 7, "order-1", "orders", null));

        assertThat(seen).containsEntry("ce_id", "7").containsEntry("request", "r-1");
        assertThat(MDC.get("ce_id")).isEqualTo("outer");
        assertThat(MDC.get("ce_subject")).isNull();
        assertThat(MDC.get("request")).isEqualTo("r-1");
    }

    @Test
    void anUnreadableTraceparentGivesNoTraceId() {
        assertThat(MdcInboxSpanRecorder.traceId("garbage")).isNull();
        assertThat(MdcInboxSpanRecorder.traceId(null)).isNull();
        assertThat(MdcInboxSpanRecorder.traceId(TRACEPARENT)).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
    }
}
