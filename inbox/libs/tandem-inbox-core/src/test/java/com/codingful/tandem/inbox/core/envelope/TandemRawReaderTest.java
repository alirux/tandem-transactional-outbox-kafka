package com.codingful.tandem.inbox.core.envelope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Delivery;
import com.codingful.tandem.inbox.core.EnvelopeException;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.test.EnvelopeReaderContract;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TandemRawReaderTest {

    private final TandemRawReader reader = new TandemRawReader("orders");

    private static Delivery delivery(String key, Map<String, String> headers, Position position) {
        return new Delivery("raw-topic", key, headers, position);
    }

    @Test
    void readsIdFromTheHeaderAggregateFromTheKeyAndSourceFromTheConstructor() {
        InboxEvent event = reader.read(delivery("agg-1", Map.of("tandem-id", "42"), new Position(2, 7)));
        assertThat(event.source()).isEqualTo("orders");
        assertThat(event.id()).isEqualTo(42);
        assertThat(event.aggregateId()).isEqualTo("agg-1");
        assertThat(event.stream()).isEqualTo("raw-topic");
        assertThat(event.position()).isEqualTo(new Position(2, 7));
        assertThat(event.time()).isNull();
        assertThat(event.traceHeaders()).isEmpty();
    }

    @Test
    void missingKeyIsAnEnvelopeException() {
        assertThatThrownBy(() -> reader.read(delivery(null, Map.of("tandem-id", "1"), null)))
                .isInstanceOf(EnvelopeException.class);
    }

    @Test
    void missingTandemIdIsAnEnvelopeException() {
        assertThatThrownBy(() -> reader.read(delivery("agg", Map.of(), null)))
                .isInstanceOf(EnvelopeException.class)
                .hasMessageContaining("tandem-id");
    }

    @Test
    void idThatIsNotALongIsAnEnvelopeException() {
        assertThatThrownBy(() -> reader.read(delivery("agg", Map.of("tandem-id", "abc-secret"), null)))
                .isInstanceOf(EnvelopeException.class)
                .hasMessageNotContaining("abc-secret");
        assertThatThrownBy(() -> reader.read(delivery("agg", Map.of("tandem-id", "1.5"), null)))
                .isInstanceOf(EnvelopeException.class);
    }

    @Test
    void blankOrOverlongKeyIsAnEnvelopeException() {
        assertThatThrownBy(() -> reader.read(delivery(" ", Map.of("tandem-id", "1"), null)))
                .isInstanceOf(EnvelopeException.class);
        assertThatThrownBy(() -> reader.read(delivery("k".repeat(256), Map.of("tandem-id", "1"), null)))
                .isInstanceOf(EnvelopeException.class);
    }

    @Test
    void traceHeadersAreCopied() {
        Map<String, String> headers = new HashMap<>();
        headers.put("tandem-id", "1");
        headers.put("traceparent", "00-abc-def-01");
        headers.put("tracestate", "k=v");
        headers.put("correlation-id", "corr");
        headers.put("other", "x");
        assertThat(reader.read(delivery("agg", headers, null)).traceHeaders())
                .containsOnly(Map.entry("traceparent", "00-abc-def-01"), Map.entry("tracestate", "k=v"),
                        Map.entry("correlation-id", "corr"));
    }

    @Test
    void badSourceFailsAtConstruction() {
        assertThatThrownBy(() -> new TandemRawReader(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TandemRawReader("s".repeat(256))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TandemRawReader(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void satisfiesTheEnvelopeReaderContract() {
        EnvelopeReaderContract.of(reader)
                .events(List.of(delivery("agg", Map.of("tandem-id", "1"), new Position(0, 1)),
                        delivery("agg", Map.of("tandem-id", "2"), new Position(0, 2))))
                .republished(delivery("agg", Map.of("tandem-id", "2"), new Position(0, 2)),
                        delivery("agg", Map.of("tandem-id", "2"), new Position(0, 9)))
                .unreadable(List.of(delivery("agg", Map.of(), null), delivery(null, Map.of("tandem-id", "1"), null),
                        delivery("agg", Map.of("tandem-id", "x"), null)))
                .verify();
    }
}
