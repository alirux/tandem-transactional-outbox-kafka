package com.codingful.tandem.inbox.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ValuesTest {

    private static final String MAX = "a".repeat(255);
    private static final String TOO_LONG = "a".repeat(256);
    private static final String ASTRAL_MAX = "😀".repeat(255);
    private static final String ASTRAL_TOO_LONG = "😀".repeat(256);

    @Test
    void boundedStringsAcceptExactly255CodePoints() {
        assertThat(InboxEvent.of(MAX, 1, MAX, MAX, null).source()).hasSize(255);
        assertThat(new MarkKey(MAX, MAX, MAX)).isNotNull();
        assertThat(new Delivery(MAX, null, Map.of(), null).stream()).hasSize(255);
        assertThatThrownBy(() -> InboxEvent.of(TOO_LONG, 1, "a", "t", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InboxEvent.of("s", 1, TOO_LONG, "t", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InboxEvent.of("s", 1, "a", TOO_LONG, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MarkKey("s", "t", TOO_LONG)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Delivery(TOO_LONG, null, Map.of(), null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void boundsCountCodePointsNotChars() {
        assertThat(ASTRAL_MAX.length()).isEqualTo(510);
        assertThat(InboxEvent.of("s", 1, ASTRAL_MAX, "t", null).aggregateId()).isEqualTo(ASTRAL_MAX);
        assertThatThrownBy(() -> InboxEvent.of("s", 1, ASTRAL_TOO_LONG, "t", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void blankAndEmptyAndNullStringsAreRejected() {
        assertThatThrownBy(() -> InboxEvent.of("", 1, "a", "t", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InboxEvent.of("s", 1, "   ", "t", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MarkKey("s", "\t", "a")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Delivery(" ", null, Map.of(), null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InboxEvent.of(null, 1, "a", "t", null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void anyLongIsAValidId() {
        assertThat(InboxEvent.of("s", Long.MIN_VALUE, "a", "t", null).id()).isEqualTo(Long.MIN_VALUE);
        assertThat(InboxEvent.of("s", -1, "a", "t", null).id()).isEqualTo(-1);
    }

    @Test
    void positionRejectsNegatives() {
        assertThatThrownBy(() -> new Position(-1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Position(0, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(new Position(0, 0)).isEqualTo(new Position(0, 0));
    }

    @Test
    void advanceHoldsExactlyOneOfAdvancedAndFound() {
        Mark found = new Mark(5, List.of(5L), List.of(), null, Instant.now());
        assertThat(Advance.ADVANCED.advanced()).isTrue();
        assertThat(Advance.ADVANCED.found()).isNull();
        assertThat(Advance.notAdvanced(found).advanced()).isFalse();
        assertThat(Advance.notAdvanced(found).found()).isEqualTo(found);
        assertThatThrownBy(() -> new Advance(true, found)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Advance(false, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Advance.notAdvanced(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void markAcceptsAnEmptyWindowAndCopiesIt() {
        assertThat(new Mark(1, List.of(), List.of(), null, Instant.now()).recentIds()).isEmpty();   // after a reset (LLD-core §12.1)
        List<Long> ids = new java.util.ArrayList<>(List.of(1L));
        Mark mark = new Mark(1, ids, List.of(), null, Instant.now());
        ids.add(2L);
        assertThat(mark.recentIds()).containsExactly(1L);
    }

    @Test
    void GIVEN_skipped_ids_the_mark_has_passed_WHEN_the_mark_is_read_THEN_only_those_above_it_are_listed() {
        assertThat(new Mark(7, List.of(7L), List.of(3L, 7L, 8L, 12L), null, Instant.now()).skippedIds())
                .containsExactly(8L, 12L);
        assertThatThrownBy(() -> new Mark(7, List.of(7L), null, null, Instant.now()))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void deliveryCopiesItsHeaders() {
        Map<String, String> headers = new HashMap<>();
        headers.put("a", "1");
        Delivery delivery = new Delivery("t", "k", headers, null);
        headers.put("b", "2");
        assertThat(delivery.headers()).containsOnlyKeys("a");
        assertThatThrownBy(() -> delivery.headers().put("c", "3")).isInstanceOf(UnsupportedOperationException.class);
        assertThat(delivery.header("a")).contains("1");
        assertThat(delivery.header("zzz")).isEmpty();
    }

    @Test
    void inboxEventCopiesItsTraceHeadersAndKeyIsDerived() {
        Map<String, String> trace = new HashMap<>();
        trace.put("traceparent", "00-x");
        InboxEvent event = new InboxEvent("s", 1, "a", "t", null, null, trace);
        trace.put("tracestate", "y");
        assertThat(event.traceHeaders()).containsOnlyKeys("traceparent");
        assertThatThrownBy(() -> event.traceHeaders().put("c", "3")).isInstanceOf(UnsupportedOperationException.class);
        assertThat(event.key()).isEqualTo(new MarkKey("s", "t", "a"));
        assertThat(event).isEqualTo(new InboxEvent("s", 1, "a", "t", null, null, Map.of("traceparent", "00-x")));
    }
}
