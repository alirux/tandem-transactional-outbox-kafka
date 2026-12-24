package com.codingful.tandem.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.kafka.StoppedPartitions.Change;
import com.codingful.tandem.kafka.StoppedPartitions.Outcome;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** What the operator is told about a stop, and an outcome that overtakes the send it belongs to (LLD-kafka §2.1). */
class StoppedPartitionsTest {

    private static final TopicPartition SILENT = new TopicPartition("orders", 1);
    private static final TopicPartition OTHER = new TopicPartition("orders", 2);

    private final AtomicLong nanos = new AtomicLong();
    private final List<Change> reported = new ArrayList<>();
    private final StoppedPartitions partitions = new StoppedPartitions(nanos::get, reported::add);

    private StoppedPartitions.Send send(TopicPartition partition) {
        StoppedPartitions.Send send = partitions.sending();
        send.accepted(partition);
        return send;
    }

    private void pass(Duration time) {
        nanos.addAndGet(time.toNanos());
    }

    @Test
    void GIVEN_a_partition_that_stops_and_recovers_WHEN_many_rows_ask_about_it_THEN_its_stop_is_reported_once_and_its_end_once() {
        StoppedPartitions.Send unanswered = send(SILENT);
        pass(Duration.ofSeconds(3));
        for (int row = 0; row < 5; row++) {
            assertThat(partitions.any()).isTrue();
            partitions.stoppedFor(SILENT);
            pass(Duration.ofMillis(200));
        }
        assertThat(reported).containsExactly(new Change(SILENT, true, 3_000));

        unanswered.settled(Outcome.FAILED_RETRIABLY);
        StoppedPartitions.Send probe = send(SILENT);
        partitions.stoppedFor(SILENT);
        assertThat(reported).as("A failed probe is the same stop").hasSize(1);

        pass(Duration.ofSeconds(1));
        probe.settled(Outcome.ACKNOWLEDGED);
        send(SILENT).settled(Outcome.ACKNOWLEDGED);
        assertThat(reported).containsExactly(new Change(SILENT, true, 3_000), new Change(SILENT, false, 5_000));

        send(SILENT);
        pass(Duration.ofSeconds(2));
        partitions.any();
        assertThat(reported).as("A later stop is a new one").hasSize(3).last().isEqualTo(new Change(SILENT, true, 2_000));
    }

    @Test
    void GIVEN_a_stop_known_only_from_a_failure_WHEN_other_sends_still_wait_THEN_it_is_reported_at_once() {
        StoppedPartitions.Send first = send(SILENT);
        send(SILENT);
        send(OTHER);

        first.settled(Outcome.FAILED_RETRIABLY);

        assertThat(reported).extracting(Change::partition).containsExactly(SILENT);
        assertThat(partitions.any()).isTrue();
    }

    @Test
    void GIVEN_a_silent_partition_whose_only_event_was_rejected_for_good_WHEN_nothing_waits_any_more_THEN_the_stop_is_reported_over() {
        StoppedPartitions.Send unanswered = send(SILENT);
        pass(Duration.ofSeconds(2));
        partitions.any();

        unanswered.settled(Outcome.INCONCLUSIVE);

        assertThat(reported).extracting(Change::stopped).containsExactly(true, false);
        pass(Duration.ofSeconds(1));
        assertThat(partitions.any()).isFalse();
    }

    @Test
    void GIVEN_a_failed_partition_that_receives_nothing_more_WHEN_other_rows_are_sent_THEN_no_partition_needs_looking_up() {
        send(SILENT).settled(Outcome.FAILED_RETRIABLY);
        pass(Duration.ofMinutes(5));

        assertThat(partitions.any()).isFalse();
        send(SILENT);
        assertThat(partitions.any()).isTrue();
    }

    @Test
    void GIVEN_a_send_whose_outcome_comes_before_its_partition_is_known_WHEN_it_is_then_followed_THEN_it_does_not_wait_for_ever()
            throws InterruptedException {
        for (Outcome outcome : List.of(Outcome.ACKNOWLEDGED, Outcome.FAILED_RETRIABLY)) {
            StoppedPartitions.Send send = partitions.sending();
            Thread producerThread = new Thread(() -> send.settled(outcome));
            producerThread.start();
            producerThread.join();
            assertThat(send.refused()).as("An outcome from the producer's own thread is the broker's").isFalse();
            send.accepted(SILENT);
        }
        pass(Duration.ofSeconds(5));
        assertThat(partitions.any()).as("Nothing waits on the partition").isFalse();

        send(SILENT);
        assertThat(partitions.stoppedFor(SILENT)).as("The failure counted").isPresent();
    }

    @Test
    void GIVEN_other_sends_wait_WHEN_a_failure_comes_before_its_partition_is_known_THEN_the_stop_is_reported_as_well()
            throws InterruptedException {
        send(SILENT);
        StoppedPartitions.Send failsAtOnce = partitions.sending();
        Thread producerThread = new Thread(() -> failsAtOnce.settled(Outcome.FAILED_RETRIABLY));
        producerThread.start();
        producerThread.join();

        failsAtOnce.accepted(SILENT);

        assertThat(reported).extracting(Change::stopped).containsExactly(true);
    }

    @Test
    void GIVEN_a_stopped_partition_WHEN_one_event_is_rejected_for_good_and_another_still_waits_THEN_the_stop_goes_on() {
        StoppedPartitions.Send rejected = send(SILENT);
        send(SILENT);
        pass(Duration.ofSeconds(2));
        partitions.any();

        rejected.settled(Outcome.INCONCLUSIVE);

        assertThat(reported).extracting(Change::stopped).containsExactly(true);
        assertThat(partitions.stoppedFor(SILENT)).isPresent();
    }

    @Test
    void GIVEN_stopped_partitions_WHEN_each_stop_ends_THEN_it_counts_once_as_a_recovery_and_a_failure_does_not() {
        StoppedPartitions.Send unanswered = send(SILENT);
        StoppedPartitions.Send behindIt = send(SILENT);
        pass(Duration.ofSeconds(2));
        partitions.any();

        unanswered.settled(Outcome.FAILED_RETRIABLY);
        assertThat(partitions.recoveries()).isZero();

        behindIt.settled(Outcome.ACKNOWLEDGED);
        send(SILENT).settled(Outcome.ACKNOWLEDGED);
        assertThat(partitions.recoveries()).isEqualTo(1);
    }

    @Test
    void GIVEN_rows_put_off_for_a_silent_partition_WHEN_its_only_event_is_rejected_for_good_THEN_they_need_not_wait_for_a_delivery() {
        StoppedPartitions.Send rejected = send(SILENT);
        pass(Duration.ofSeconds(2));
        assertThat(partitions.stoppedFor(SILENT)).isPresent();

        rejected.settled(Outcome.INCONCLUSIVE);
        assertThat(partitions.recoveries()).as("Nothing else may ever be sent to it").isEqualTo(1);

        send(SILENT).settled(Outcome.ACKNOWLEDGED);
        assertThat(partitions.recoveries()).isEqualTo(1);
    }
}
