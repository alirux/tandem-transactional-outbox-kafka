package com.codingful.tandem.inbox.core.envelope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.EnvelopeReaderContract;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CloudEventsReaderTest {

    private final CloudEventsReader reader = new CloudEventsReader();

    private static Map<String, String> headers(String id) {
        Map<String, String> headers = new HashMap<>();
        headers.put("ce_source", "orders");
        headers.put("ce_id", id);
        headers.put("ce_subject", "order-1");
        return headers;
    }

    private static Delivery delivery(Map<String, String> headers, Position position) {
        return new Delivery("orders-topic", "order-1", headers, position);
    }

    @Test
    void readsIdentityStreamAndPositionFromTheDelivery() {
        InboxEvent event = reader.read(delivery(headers("42"), new Position(3, 99)));
        assertThat(event.source()).isEqualTo("orders");
        assertThat(event.id()).isEqualTo(42);
        assertThat(event.aggregateId()).isEqualTo("order-1");
        assertThat(event.stream()).isEqualTo("orders-topic");
        assertThat(event.position()).isEqualTo(new Position(3, 99));
        assertThat(event.time()).isNull();
        assertThat(event.traceHeaders()).isEmpty();
    }

    @Test
    void positionMayBeAbsent() {
        assertThat(reader.read(delivery(headers("1"), null)).position()).isNull();
    }

    @Test
    void missingRequiredHeaderIsAnEnvelopeException() {
        for (String name : List.of("ce_source", "ce_id", "ce_subject")) {
            Map<String, String> headers = headers("1");
            headers.remove(name);
            assertThatThrownBy(() -> reader.read(delivery(headers, null)))
                    .isInstanceOf(EnvelopeException.class)
                    .hasMessageContaining(name);
        }
    }

    @Test
    void malformedIdIsAnEnvelopeExceptionThatDoesNotEchoTheValue() {
        assertThatThrownBy(() -> reader.read(delivery(headers("not-a-number-xyz"), null)))
                .isInstanceOf(EnvelopeException.class)
                .hasMessageContaining("ce_id")
                .hasMessageNotContaining("not-a-number-xyz");
        assertThatThrownBy(() -> reader.read(delivery(headers("1.5"), null))).isInstanceOf(EnvelopeException.class);
        assertThatThrownBy(() -> reader.read(delivery(headers("99999999999999999999"), null)))
                .isInstanceOf(EnvelopeException.class);
        assertThatThrownBy(() -> reader.read(delivery(headers(""), null))).isInstanceOf(EnvelopeException.class);
    }

    @Test
    void negativeIdIsReadAsIs() {
        assertThat(reader.read(delivery(headers("-7"), null)).id()).isEqualTo(-7);
    }

    @Test
    void blankOrOverlongAttributesAreEnvelopeExceptions() {
        Map<String, String> blank = headers("1");
        blank.put("ce_source", "  ");
        assertThatThrownBy(() -> reader.read(delivery(blank, null))).isInstanceOf(EnvelopeException.class);
        Map<String, String> longSubject = headers("1");
        longSubject.put("ce_subject", "s".repeat(256));
        assertThatThrownBy(() -> reader.read(delivery(longSubject, null))).isInstanceOf(EnvelopeException.class);
    }

    @Test
    void timeIsParsedAsRfc3339() {
        Map<String, String> headers = headers("1");
        headers.put("ce_time", "2026-01-02T03:04:05+01:00");
        assertThat(reader.read(delivery(headers, null)).time()).isEqualTo(Instant.parse("2026-01-02T02:04:05Z"));
    }

    @Test
    void badTimeIsIgnored() {
        Map<String, String> headers = headers("1");
        headers.put("ce_time", "yesterday");
        assertThat(reader.read(delivery(headers, null)).time()).isNull();
    }

    @Test
    void traceHeadersAreCopiedAndOtherHeadersLeftOut() {
        Map<String, String> headers = headers("1");
        headers.put("traceparent", "00-abc-def-01");
        headers.put("tracestate", "k=v");
        headers.put("correlation-id", "corr");
        headers.put("ce_type", "OrderPlaced");
        headers.put("other", "x");
        assertThat(reader.read(delivery(headers, null)).traceHeaders())
                .containsOnly(Map.entry("traceparent", "00-abc-def-01"), Map.entry("tracestate", "k=v"),
                        Map.entry("correlation-id", "corr"));
    }

    @Test
    void onlyThePresentTraceHeadersAreCopied() {
        Map<String, String> headers = headers("1");
        headers.put("traceparent", "00-abc-def-01");
        assertThat(reader.read(delivery(headers, null)).traceHeaders()).containsOnlyKeys("traceparent");
    }

    @Test
    void sameDeliveryReadsTwiceToEqualEvents() {
        Delivery delivery = delivery(headers("1"), new Position(0, 1));
        assertThat(reader.read(delivery)).isEqualTo(reader.read(delivery));
    }

    @Test
    void nullDeliveryIsANullPointerException() {
        assertThatThrownBy(() -> reader.read(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void satisfiesTheEnvelopeReaderContract() {
        EnvelopeReaderContract.of(reader)
                .events(List.of(delivery(headers("1"), new Position(0, 1)), delivery(headers("2"), new Position(0, 2))))
                .republished(delivery(headers("2"), new Position(0, 2)), delivery(headers("2"), new Position(0, 9)))
                .unreadable(List.of(delivery(Map.of("ce_source", "orders", "ce_subject", "a"), null),
                        delivery(headers("oops"), null)))
                .verify();
    }
}
