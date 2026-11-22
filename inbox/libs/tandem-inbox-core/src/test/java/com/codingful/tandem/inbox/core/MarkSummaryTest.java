package com.codingful.tandem.inbox.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.MarkSummary.Group;
import com.codingful.tandem.inbox.core.MarkSummary.PartitionOffset;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class MarkSummaryTest {

    private static final Instant T0 = Instant.parse("2026-11-22T10:00:00Z");

    @Test
    void groupsPerSourceAndStreamInOrderAndAddsUp() {
        MarkSummary summary = MarkSummary.of("billing", T0, List.of(
                new Group("/pay", "payments", 0, 4, 1, T0.minusSeconds(30), 40L, T0.minusSeconds(30)),
                new Group("/orders", "orders", 1, 10, 3, T0.minusSeconds(5), 110L, T0.minusSeconds(5)),
                new Group("/orders", "orders", null, 2, 0, T0.minusSeconds(90), null, T0.minusSeconds(90)),
                new Group("/orders", "orders", 0, 7, 2, T0.minusSeconds(9), 70L, T0.minusSeconds(9))));

        assertThat(summary.marks()).isEqualTo(23);
        assertThat(summary.writtenRecently()).isEqualTo(6);
        assertThat(summary.lastWrite()).isEqualTo(T0.minusSeconds(5));
        assertThat(summary.streams()).extracting(MarkSummary.StreamMarks::stream).containsExactly("orders", "payments");
        MarkSummary.StreamMarks orders = summary.streams().get(0);
        assertThat(orders.marks()).isEqualTo(19);
        assertThat(orders.writtenRecently()).isEqualTo(5);
        assertThat(orders.lastWrite()).isEqualTo(T0.minusSeconds(5));
        assertThat(orders.partitions()).containsExactly(new PartitionOffset(0, 70, T0.minusSeconds(9)),
                new PartitionOffset(1, 110, T0.minusSeconds(5)));
    }

    @Test
    void noGroupIsAnEmptySummary() {
        MarkSummary summary = MarkSummary.of("billing", T0, List.of());
        assertThat(summary.marks()).isZero();
        assertThat(summary.lastWrite()).isNull();
        assertThat(summary.streams()).isEmpty();
    }

    @Test
    void rejectsNegativeCounts() {
        assertThatThrownBy(() -> new Group("s", "t", 0, -1, 0, T0, 1L, T0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MarkSummary("c", T0, 0, -1, null, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aPartitionsLastWriteIgnoresTheMarksLastWrittenByASkip() {
        MarkSummary summary = MarkSummary.of("billing", T0, List.of(
                new Group("/orders", "orders", 0, 7, 2, T0.minusSeconds(1), 70L, T0.minusSeconds(80)),
                new Group("/orders", "orders", 1, 1, 1, T0.minusSeconds(2), 9L, null)));
        MarkSummary.StreamMarks orders = summary.streams().get(0);
        assertThat(orders.lastWrite()).isEqualTo(T0.minusSeconds(1));
        assertThat(orders.partitions()).containsExactly(new PartitionOffset(0, 70, T0.minusSeconds(80)),
                new PartitionOffset(1, 9, T0.minusSeconds(2)));
    }
}
