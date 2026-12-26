package com.codingful.tandem.inbox.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Diagnosis.Kind;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class DiagnosisTest {

    private static Mark mark(long mark, Position position, Long... recent) {
        return new Mark(mark, List.of(recent), List.of(), position, Instant.now());
    }

    private static InboxEvent event(long id, Position position) {
        return InboxEvent.of("s", id, "a", "t", position);
    }

    @Test
    void sameOffsetIsARedelivery() {
        assertThat(Diagnosis.classify(event(5, new Position(0, 10)), mark(5, new Position(0, 10), 5L)))
                .isEqualTo(Kind.REDELIVERY);
    }

    @Test
    void lowerOffsetOnTheSamePartitionIsARedelivery() {
        assertThat(Diagnosis.classify(event(3, new Position(0, 4)), mark(5, new Position(0, 10), 5L)))
                .isEqualTo(Kind.REDELIVERY);
    }

    @Test
    void higherOffsetWithTheIdInTheWindowIsARepublish() {
        assertThat(Diagnosis.classify(event(5, new Position(0, 11)), mark(6, new Position(0, 10), 6L, 5L)))
                .isEqualTo(Kind.REPUBLISH);
    }

    @Test
    void higherOffsetWithTheIdOutOfTheWindowIsAnOrderViolation() {
        assertThat(Diagnosis.classify(event(5, new Position(0, 11)), mark(6, new Position(0, 10), 6L)))
                .isEqualTo(Kind.ORDER_VIOLATION);
    }

    @Test
    void anotherPartitionIsNotARedeliveryEvenWithALowerOffset() {
        assertThat(Diagnosis.classify(event(5, new Position(1, 2)), mark(6, new Position(0, 10), 6L)))
                .isEqualTo(Kind.ORDER_VIOLATION);
        assertThat(Diagnosis.classify(event(5, new Position(1, 2)), mark(6, new Position(0, 10), 6L, 5L)))
                .isEqualTo(Kind.REPUBLISH);
    }

    @Test
    void eventWithoutPositionFallsBackOnTheWindow() {
        assertThat(Diagnosis.classify(event(5, null), mark(6, new Position(0, 10), 6L, 5L)))
                .isEqualTo(Kind.REPUBLISH);
        assertThat(Diagnosis.classify(event(5, null), mark(6, new Position(0, 10), 6L)))
                .isEqualTo(Kind.ORDER_VIOLATION);
    }

    @Test
    void storedPositionNullAfterAResetFallsBackOnTheWindow() {
        assertThat(Diagnosis.classify(event(5, new Position(0, 2)), mark(6, null, 6L, 5L)))
                .isEqualTo(Kind.REPUBLISH);
        assertThat(Diagnosis.classify(event(5, new Position(0, 2)), mark(6, null, 6L)))
                .isEqualTo(Kind.ORDER_VIOLATION);
    }

    @Test
    void bothPositionsAbsentFallsBackOnTheWindow() {
        assertThat(Diagnosis.classify(event(5, null), mark(5, null, 5L))).isEqualTo(Kind.REPUBLISH);
        assertThat(Diagnosis.classify(event(4, null), mark(5, null, 5L))).isEqualTo(Kind.ORDER_VIOLATION);
    }

    @Test
    void GIVEN_a_skipped_event_out_of_the_window_WHEN_it_is_read_again_THEN_it_is_a_republish() {
        Mark found = new Mark(6, List.of(6L), List.of(8L, 9L), new Position(0, 10), Instant.now());
        assertThat(Diagnosis.classify(event(9, new Position(0, 11)), found)).isEqualTo(Kind.REPUBLISH);
        assertThat(Diagnosis.classify(event(5, new Position(0, 11)), found)).isEqualTo(Kind.ORDER_VIOLATION);
    }

    @Test
    void redeliveryWinsOverRepublishWhenBothApply() {
        assertThat(Diagnosis.classify(event(5, new Position(0, 9)), mark(6, new Position(0, 10), 6L, 5L)))
                .isEqualTo(Kind.REDELIVERY);
    }
}
