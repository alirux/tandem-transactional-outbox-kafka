package com.codingful.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.AggregateId;
import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxSearchCriteria;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.ReplayCriteria;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.DuplicateSeqException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class InMemoryOutboxTest {

    private static final int BUCKETS = 256;
    private static final int MAX_ATTEMPTS = 3;
    private static final String WORKER = "worker-1";
    private static final Duration LEASE = Duration.ofSeconds(60);

    private ControllableClock clock;
    private InMemoryOutbox outbox;

    @BeforeEach
    void setUp() {
        clock = ControllableClock.atEpochDay();
        outbox = new InMemoryOutbox(BUCKETS, MAX_ATTEMPTS, clock);
    }

    private static OutboxMessage message(String aggregateId, long seq) {
        return OutboxMessage.builder()
                .aggregateId(aggregateId)
                .aggregateType("Order")
                .seq(seq)
                .payload(("payload-" + aggregateId + '-' + seq).getBytes())
                .build();
    }

    /** An event whose aggregate publishes no sequence number at all — the row stores none. */
    private static OutboxMessage unsequencedMessage(String aggregateId) {
        return OutboxMessage.builder()
                .aggregateId(aggregateId)
                .aggregateType("Order")
                .unsequenced()
                .payload(("payload-" + aggregateId).getBytes())
                .build();
    }

    private List<OutboxRecord> claimAll(int batchSize) {
        return outbox.claimBatch(outbox.allBuckets(), WORKER, LEASE, batchSize);
    }

    @Test
    void GIVEN_events_of_an_aggregate_that_publishes_no_sequence_number_WHEN_several_are_inserted_THEN_none_collides_with_another() {
        outbox.insert(unsequencedMessage("order-1"));
        outbox.insert(unsequencedMessage("order-1"));
        outbox.insert(unsequencedMessage("order-1"));

        assertThat(outbox.all()).hasSize(3).allSatisfy(r -> assertThat(r.hasSeq()).isFalse());
    }

    @Test
    void GIVEN_an_event_with_a_sequence_number_WHEN_read_back_through_the_admin_view_THEN_the_number_is_shown() {
        outbox.insert(message("order-1", 7));

        assertThat(outbox.search(OutboxSearchCriteria.builder().build()))
                .singleElement()
                .satisfies(row -> assertThat(row.seq()).isEqualTo(7L));
    }

    @Test
    void GIVEN_an_event_with_no_sequence_number_WHEN_read_back_through_the_admin_view_THEN_the_number_is_absent_rather_than_zero() {
        outbox.insert(unsequencedMessage("order-1"));

        assertThat(outbox.search(OutboxSearchCriteria.builder().build()))
                .singleElement()
                .satisfies(row -> assertThat(row.seq()).isNull());
    }

    @Test
    void GIVEN_a_message_WHEN_inserted_THEN_it_is_pending_with_an_id_created_at_and_core_bucket() {
        OutboxMessage message = message("order-1", 1);
        outbox.insert(message);

        OutboxRecord stored = outbox.all().get(0);
        assertThat(stored.id()).isPositive();
        assertThat(stored.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(stored.createdAt()).isEqualTo(clock.instant());
        // Bucket must match the SAME core hash the JDBC adapter uses.
        assertThat(outbox.bucketOf(stored.id())).isEqualTo(BucketHash.bucketFor("order-1", BUCKETS));
    }

    @Test
    void GIVEN_a_duplicate_aggregate_id_and_seq_WHEN_inserted_THEN_it_is_rejected() {
        outbox.insert(message("order-1", 1));

        assertThatThrownBy(() -> outbox.insert(message("order-1", 1)))
                .isInstanceOf(DuplicateSeqException.class);
        // The same seq for a DIFFERENT aggregate is fine.
        outbox.insert(message("order-2", 1));
        assertThat(outbox.size()).isEqualTo(2);
    }

    @Test
    void GIVEN_several_messages_WHEN_inserted_together_THEN_all_are_stored() {
        outbox.insertAll(List.of(message("order-1", 1), message("order-1", 2), message("order-2", 1)));

        assertThat(outbox.byStatus(OutboxStatus.PENDING)).hasSize(3);
    }

    @Test
    void GIVEN_a_batch_whose_last_event_repeats_a_stored_number_WHEN_inserted_together_THEN_it_is_refused_and_nothing_is_stored() {
        outbox.insert(message("order-1", 1));

        assertThatThrownBy(() -> outbox.insertAll(
                List.of(message("order-2", 1), message("order-1", 1))))
                .isInstanceOf(DuplicateSeqException.class);

        assertThat(outbox.all())
                .extracting(r -> r.aggregateId().value())
                .containsExactly("order-1");

        outbox.insertAll(List.of(message("order-2", 1)));

        assertThat(outbox.size()).isEqualTo(2);
    }

    @Test
    void GIVEN_a_batch_with_duplicate_events_WHEN_inserted_together_THEN_it_is_refused_and_nothing_is_stored() {
        assertThatThrownBy(() -> outbox.insertAll(
                List.of(message("order-1", 1), message("order-1", 1))))
                .isInstanceOf(DuplicateSeqException.class);

        assertThat(outbox.all()).isEmpty();
    }

    @Test
    void GIVEN_a_content_type_WHEN_inserted_THEN_it_is_folded_into_the_headers() {
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1)
                .payload(new byte[] {1}).contentType("application/json").build());

        assertThat(outbox.all().get(0).headers()).containsEntry(TandemHeaders.CONTENT_TYPE, "application/json");
    }

    @Test
    void GIVEN_a_content_type_and_a_header_carrying_another_one_WHEN_inserted_THEN_the_typed_field_wins() {
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).payload(new byte[] {1})
                .header(TandemHeaders.CONTENT_TYPE, "text/plain")   // should be overridden
                .contentType("application/json").build());

        assertThat(outbox.all().get(0).headers())
                .containsEntry(TandemHeaders.CONTENT_TYPE, "application/json");
    }

    @Test
    void GIVEN_a_content_type_WHEN_inserted_THEN_the_sequence_number_and_write_mode_are_kept_as_given() {
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(7)
                .payload(new byte[] {1}).contentType("application/json").build());
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").unsequenced()
                .payload(new byte[] {1}).contentType("application/json").build());

        OutboxMessage numbered = outbox.byId(1).message();
        assertThat(numbered.hasSeq()).isTrue();
        assertThat(numbered.seq()).isEqualTo(7);
        assertThat(numbered.lockedWrite()).isFalse();
        assertThat(outbox.byId(2).message().hasSeq()).isFalse();
    }

    @Test
    void GIVEN_numbered_and_unnumbered_events_WHEN_inserted_together_THEN_both_are_stored_in_order() {
        outbox.insertAll(List.of(
                message("order-1", 1), unsequencedMessage("order-2"), message("order-1", 2)));

        assertThat(outbox.all()).extracting(r -> r.aggregateId().value())
                .containsExactly("order-1", "order-2", "order-1");
    }

    @Test
    void GIVEN_a_message_that_also_carries_a_content_type_and_lockedWrite_WHEN_inserted_THEN_lockedWrite_survives_the_content_type_rebuild() {
        outbox.insert(OutboxMessage.builder()
                .aggregateId("order-1").aggregateType("Order").seq(1).lockedWrite()
                .payload(new byte[] {1}).contentType("application/json").build());

        assertThat(outbox.all().get(0).message().lockedWrite()).isTrue();
    }

    @Test
    void GIVEN_two_aggregates_with_chains_WHEN_claimed_THEN_only_the_head_of_each_chain_is_returned_and_locked() {
        outbox.insert(message("order-1", 1));   // id 1 — head of order-1
        outbox.insert(message("order-1", 2));   // id 2 — blocked behind id 1
        outbox.insert(message("order-2", 1));   // id 3 — head of order-2

        List<OutboxRecord> claimed = claimAll(10);

        assertThat(claimed).extracting(OutboxRecord::id).containsExactly(1L, 3L);
        assertThat(claimed).allSatisfy(r -> {
            assertThat(r.status()).isEqualTo(OutboxStatus.IN_FLIGHT);
            assertThat(r.lockedBy()).isEqualTo(WORKER);
            assertThat(r.lockedUntil()).isEqualTo(clock.instant().plus(LEASE));
        });
    }

    @Test
    void GIVEN_a_text_holding_half_a_character_WHEN_inserted_THEN_it_is_refused_and_nothing_is_stored() {
        String half = "acme\uD83D";   // the first half of a surrogate pair, without the second
        Map<String, OutboxMessage.Builder> broken = Map.of(
                "aggregateId", order().aggregateId(half),
                "aggregateType", order().aggregateType(half),
                "type", order().type(half),
                "contentType", order().contentType(half),
                "header name", order().header(half, "acme"),
                "header value", order().header("x-tenant", half));

        broken.forEach((field, message) -> {
            assertThatThrownBy(() -> outbox.insert(message.build())).as(field)
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> outbox.insertAll(List.of(order().build(), message.build()))).as(field)
                    .isInstanceOf(IllegalArgumentException.class);
        });
        assertThat(outbox.all()).isEmpty();
    }

    @Test
    void GIVEN_an_empty_content_type_WHEN_inserted_THEN_it_counts_as_not_set_and_a_header_keeps_its_value() {
        outbox.insert(order().contentType("").build());
        outbox.insert(order().contentType("").header(TandemHeaders.CONTENT_TYPE, "text/plain").build());

        assertThat(outbox.all().get(0).headers()).doesNotContainKey(TandemHeaders.CONTENT_TYPE);
        assertThat(outbox.all().get(1).headers()).containsEntry(TandemHeaders.CONTENT_TYPE, "text/plain");
    }

    @Test
    void GIVEN_a_media_type_only_in_the_headers_WHEN_the_stored_event_is_read_THEN_it_is_the_event_s_content_type() {
        String mediaType = "text/plain";
        outbox.insert(order().header(TandemHeaders.CONTENT_TYPE, mediaType).build());
        outbox.insert(order().contentType("").header(TandemHeaders.CONTENT_TYPE, mediaType).build());
        outbox.insert(order().contentType("").build());

        assertThat(outbox.all()).extracting(OutboxRecord::contentType).containsExactly(mediaType, mediaType, null);
    }

    @Test
    void GIVEN_a_payload_that_is_not_utf_8_text_WHEN_inserted_THEN_it_is_refused_and_nothing_is_stored() {
        byte[] notUtf8 = "{\"note\":\"\u00FF\"}".getBytes(StandardCharsets.ISO_8859_1);
        OutboxMessage unreadable = OutboxMessage.builder()
                .aggregateId("order-unreadable").aggregateType("Order").unsequenced().payload(notUtf8).build();

        assertThatThrownBy(() -> outbox.insert(unreadable)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.insertAll(List.of(message("order-1", 1), unreadable)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(outbox.all()).isEmpty();
    }

    @Test
    void GIVEN_a_schema_reference_that_is_not_a_uri_WHEN_inserted_THEN_it_is_refused_and_nothing_is_stored() {
        OutboxMessage unpublishable = OutboxMessage.builder()
                .aggregateId("order-schema").aggregateType("Order").seq(1)
                .header(TandemHeaders.DATA_SCHEMA, "order schema v2").payload("{}".getBytes()).build();

        assertThatThrownBy(() -> outbox.insert(unpublishable)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.insertAll(List.of(message("order-1", 1), unpublishable)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(outbox.all()).isEmpty();
    }

    @Test
    void GIVEN_a_claimed_head_WHEN_marked_done_THEN_the_next_seq_becomes_the_claimable_head() {
        outbox.insert(message("order-1", 1));   // id 1
        outbox.insert(message("order-1", 2));   // id 2

        OutboxRecord head = claimAll(10).get(0);
        assertThat(head.id()).isEqualTo(1L);
        // Before the head is done, seq 2 must NOT be claimable (would reorder the aggregate).
        assertThat(claimAll(10)).isEmpty();

        outbox.markDone(head);
        assertThat(claimAll(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_a_failed_earlier_row_WHEN_claimed_THEN_the_aggregate_is_blocked_by_the_poison_gate() {
        outbox.insert(message("order-1", 1));   // id 1
        outbox.insert(message("order-1", 2));   // id 2

        OutboxRecord head = claimAll(10).get(0);
        outbox.markFailed(head, "boom");

        // The FAILED head blocks every later row of the aggregate (head-of-chain over status 0/1/3).
        assertThat(claimAll(10)).isEmpty();
    }

    @Test
    void GIVEN_a_batch_size_smaller_than_available_heads_WHEN_claimed_THEN_it_is_capped() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));
        outbox.insert(message("order-3", 1));

        assertThat(claimAll(2)).hasSize(2);
    }

    @Test
    void GIVEN_a_worker_owning_only_some_buckets_WHEN_claimed_THEN_rows_in_other_buckets_are_left() {
        outbox.insert(message("order-1", 1));
        int ownedBucket = outbox.bucketOf(1);

        // Claim with a bucket set that excludes the row's bucket → nothing claimed.
        Set<Integer> others = outbox.allBuckets();
        others.remove(ownedBucket);
        assertThat(outbox.claimBatch(others, WORKER, LEASE, 10)).isEmpty();
        // Claim with only the owned bucket → claimed.
        assertThat(outbox.claimBatch(Set.of(ownedBucket), WORKER, LEASE, 10)).hasSize(1);
    }

    @Test
    void GIVEN_a_row_with_a_future_next_attempt_WHEN_claimed_THEN_it_is_skipped_until_due() {
        outbox.insert(message("order-1", 1));
        OutboxRecord claimed = claimAll(10).get(0);
        long id = claimed.id();
        outbox.markForRetry(claimed, "boom", Duration.ofSeconds(30));

        // Not yet due.
        assertThat(claimAll(10)).isEmpty();
        // Advance past next_attempt_at → claimable again.
        clock.advance(Duration.ofSeconds(31));
        assertThat(claimAll(10)).extracting(OutboxRecord::id).containsExactly(id);
    }

    @Test
    void GIVEN_a_retriable_failure_WHEN_the_row_is_scheduled_for_retry_THEN_it_returns_to_pending_with_an_incremented_attempt() {
        outbox.insert(message("order-1", 1));
        OutboxRecord claimed = claimAll(10).get(0);
        long id = claimed.id();
        Duration delay = Duration.ofSeconds(5);
        Instant next = clock.instant().plus(delay);

        outbox.markForRetry(claimed, "transient", delay);

        OutboxRecord r = outbox.byId(id);
        assertThat(r.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(r.attempts()).isEqualTo(1);
        assertThat(r.lastError()).isEqualTo("transient");
        assertThat(r.nextAttemptAt()).isEqualTo(next);
        assertThat(r.lockedBy()).isNull();
        assertThat(r.lockedUntil()).isNull();
    }

    @Test
    void GIVEN_a_permanent_failure_WHEN_the_row_is_marked_as_a_permanent_failure_THEN_it_is_failed_with_an_incremented_attempt() {
        outbox.insert(message("order-1", 1));
        OutboxRecord claimed = claimAll(10).get(0);
        long id = claimed.id();

        outbox.markFailed(claimed, "poison");

        OutboxRecord r = outbox.byId(id);
        assertThat(r.status()).isEqualTo(OutboxStatus.FAILED);
        assertThat(r.attempts()).isEqualTo(1);
        assertThat(r.lastError()).isEqualTo("poison");
    }

    @Test
    void GIVEN_a_head_that_cannot_be_delivered_WHEN_it_is_discarded_THEN_the_row_says_why_and_the_aggregate_goes_on() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-1", 2));
        OutboxRecord head = claimAll(10).get(0);

        assertThat(outbox.markDiscarded(head, "given up", "too large")).isTrue();

        OutboxRecord r = outbox.byId(head.id());
        assertThat(r.status()).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(r.attempts()).isEqualTo(1);
        assertThat(r.discardReason()).isEqualTo("given up");
        assertThat(r.lastError()).isEqualTo("too large");
        assertThat(r.lockedBy()).isNull();
        assertThat(r.lockedUntil()).isNull();
        assertThat(claimAll(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_retried_rows_claimed_again_WHEN_they_are_released_THEN_they_are_pending_as_they_were_claimed() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));
        for (OutboxRecord failing : claimAll(10)) {
            outbox.markForRetry(failing, "transient", Duration.ofSeconds(5));
        }
        Instant due = outbox.byId(1).nextAttemptAt();
        clock.advance(Duration.ofSeconds(6));

        assertThat(outbox.release(claimAll(10))).isEqualTo(2);

        assertThat(outbox.byStatus(OutboxStatus.PENDING)).hasSize(2).allSatisfy(r -> {
            assertThat(r.attempts()).isEqualTo(1);
            assertThat(r.lastError()).isEqualTo("transient");
            assertThat(r.nextAttemptAt()).isEqualTo(due);
            assertThat(r.lockedBy()).isNull();
            assertThat(r.lockedUntil()).isNull();
        });
    }

    @Test
    void GIVEN_a_row_another_worker_claimed_after_the_lease_expired_WHEN_the_first_attempt_gives_it_up_or_back_THEN_the_newer_attempt_keeps_the_row() {
        outbox.insert(message("order-1", 1));
        OutboxRecord superseded = claimAll(10).get(0);
        clock.advance(LEASE.plusSeconds(1));
        outbox.reclaimExpiredLeases();
        OutboxRecord current = claimAll(10).get(0);
        outbox.insert(message("order-2", 1));
        OutboxRecord held = claimAll(10).get(0);

        assertThat(outbox.markDiscarded(superseded, "given up", "late")).isFalse();
        assertThat(outbox.release(List.of(superseded, held))).as("only the row still held").isEqualTo(1);

        OutboxRecord r = outbox.byId(current.id());
        assertThat(r.status()).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(r.lockedUntil()).isEqualTo(current.lockedUntil());
        assertThat(r.attempts()).isEqualTo(current.attempts());
        assertThat(r.discardReason()).isNull();
        assertThat(outbox.byId(held.id()).status()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_row_another_worker_claimed_after_the_lease_expired_WHEN_the_first_attempt_reports_its_failure_THEN_the_newer_attempt_keeps_the_row() {
        outbox.insert(message("order-1", 1));
        OutboxRecord superseded = claimAll(10).get(0);
        clock.advance(LEASE.plusSeconds(1));
        outbox.reclaimExpiredLeases();
        OutboxRecord current = claimAll(10).get(0);

        outbox.markForRetry(superseded, "late", null);
        outbox.markFailed(superseded, "late");

        OutboxRecord r = outbox.byId(current.id());
        assertThat(r.status()).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(r.lockedUntil()).isEqualTo(current.lockedUntil());
        assertThat(r.attempts()).isEqualTo(current.attempts());
        assertThat(r.lastError()).isEqualTo(InMemoryOutbox.LEASE_EXPIRED_ERROR);
    }

    @Test
    void GIVEN_a_row_another_worker_delivered_after_the_lease_expired_WHEN_the_first_attempt_reports_its_failure_THEN_the_delivery_stands() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-1", 2));
        OutboxRecord superseded = claimAll(10).get(0);
        clock.advance(LEASE.plusSeconds(1));
        outbox.reclaimExpiredLeases();
        outbox.markDone(claimAll(10).get(0));

        outbox.markForRetry(superseded, "late", null);
        outbox.markFailed(superseded, "late");

        assertThat(outbox.byId(superseded.id()).status()).isEqualTo(OutboxStatus.DONE);
        // The aggregate moves on: its next event is the head now, not a re-run of the delivered one.
        assertThat(claimAll(10)).extracting(OutboxRecord::seq).containsExactly(2L);
    }

    @Test
    void GIVEN_a_row_replayed_and_claimed_again_WHEN_an_older_attempt_reports_its_failure_THEN_the_newest_attempt_keeps_the_row() {
        outbox.insert(message("order-1", 1));
        OutboxRecord superseded = claimAll(10).get(0);
        clock.advance(LEASE.plusSeconds(1));
        outbox.reclaimExpiredLeases();
        outbox.markDone(claimAll(10).get(0));
        outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));
        // The replay starts the row over with the attempts count the superseded claim saw.
        OutboxRecord newest = claimAll(10).get(0);
        assertThat(newest.attempts()).isEqualTo(superseded.attempts());

        outbox.markFailed(superseded, "late");

        assertThat(outbox.byId(newest.id()).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
    }

    @Test
    void GIVEN_a_row_another_worker_claimed_after_the_lease_expired_WHEN_the_first_attempt_ack_arrives_THEN_the_aggregate_waits_for_the_newer_attempt() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-1", 2));
        OutboxRecord superseded = claimAll(10).get(0);
        clock.advance(LEASE.plusSeconds(1));
        outbox.reclaimExpiredLeases();
        OutboxRecord current = claimAll(10).get(0);

        outbox.markDone(superseded);

        assertThat(outbox.byId(current.id()).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(claimAll(10)).isEmpty();
    }

    @Test
    void GIVEN_a_delivered_row_requested_for_replay_WHEN_an_ack_from_before_the_replay_arrives_THEN_the_replay_stays_pending() {
        outbox.insert(message("order-1", 1));
        OutboxRecord delivered = claimAll(10).get(0);
        outbox.markDone(delivered);
        outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));

        outbox.markDone(delivered);

        assertThat(outbox.byId(delivered.id()).status()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_any_row_WHEN_forced_to_done_THEN_its_aggregate_moves_on() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-1", 2));

        outbox.forceDone(1);

        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.DONE);
        assertThat(claimAll(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_a_record_no_claim_returned_WHEN_reported_as_failed_THEN_the_row_is_untouched() {
        outbox.insert(message("order-1", 1));
        OutboxRecord unclaimed = outbox.byId(1);

        outbox.markFailed(unclaimed, "boom");

        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(1).attempts()).isZero();
    }

    @Test
    void GIVEN_any_row_WHEN_forced_to_failed_THEN_it_holds_the_state_a_permanent_failure_leaves() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-1", 2));

        String reason = "poison";

        outbox.forceFailed(1, reason);

        OutboxRecord r = outbox.byId(1);
        assertThat(r.status()).isEqualTo(OutboxStatus.FAILED);
        assertThat(r.attempts()).isEqualTo(1);
        assertThat(r.lastError()).isEqualTo(reason);
        assertThat(claimAll(10)).as("a forced failure blocks its aggregate like a real one").isEmpty();
    }

    @Test
    void GIVEN_an_expired_lease_WHEN_reclaimed_THEN_the_row_returns_to_pending_and_counts_as_an_attempt() {
        outbox.insert(message("order-1", 1));
        long id = claimAll(10).get(0).id();

        clock.advance(LEASE.plusSeconds(1));   // lease expires
        int reclaimed = outbox.reclaimExpiredLeases();

        assertThat(reclaimed).isEqualTo(1);
        OutboxRecord r = outbox.byId(id);
        assertThat(r.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(r.attempts()).isEqualTo(1);
        assertThat(r.lastError()).isEqualTo(InMemoryOutbox.LEASE_EXPIRED_ERROR);
        assertThat(r.lockedBy()).isNull();
    }

    @Test
    void GIVEN_a_live_lease_WHEN_reclaim_runs_THEN_the_row_is_untouched() {
        outbox.insert(message("order-1", 1));
        claimAll(10);

        clock.advance(LEASE.minusSeconds(1));   // still within lease
        assertThat(outbox.reclaimExpiredLeases()).isZero();
        assertThat(outbox.byId(1).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
    }

    @Test
    void GIVEN_a_crash_poison_row_at_the_attempt_ceiling_WHEN_reclaimed_THEN_it_is_quarantined_to_failed() {
        outbox.insert(message("order-1", 1));

        // Re-claim then let the lease expire, repeatedly: each reclaim bumps attempts.
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            assertThat(claimAll(10)).hasSize(1);   // claimable because previous reclaim reset it to PENDING
            clock.advance(LEASE.plusSeconds(1));
            outbox.reclaimExpiredLeases();
        }

        OutboxRecord r = outbox.byId(1);
        assertThat(r.attempts()).isEqualTo(MAX_ATTEMPTS);
        assertThat(r.status()).isEqualTo(OutboxStatus.FAILED);
        // Quarantined → no longer claimable.
        assertThat(claimAll(10)).isEmpty();
    }

    @Test
    void GIVEN_old_done_rows_WHEN_housekeeping_runs_THEN_only_terminal_rows_before_the_cutoff_are_deleted_up_to_the_batch() {
        outbox.insert(message("order-1", 1));   // id 1 → will be DONE
        outbox.insert(message("order-2", 1));   // id 2 → will be DONE
        outbox.insert(message("order-3", 1));   // id 3 → stays PENDING
        outbox.forceDone(1);
        outbox.forceDone(2);

        clock.advance(Duration.ofDays(1));
        Instant cutoff = clock.instant();

        int deleted = outbox.cleanup(cutoff, 1);   // batch caps at 1
        assertThat(deleted).isEqualTo(1);
        assertThat(outbox.size()).isEqualTo(2);

        // A second pass removes the other DONE row; the PENDING row is never touched.
        assertThat(outbox.cleanup(cutoff, 10)).isEqualTo(1);
        assertThat(outbox.byStatus(OutboxStatus.PENDING)).extracting(OutboxRecord::id).containsExactly(3L);
    }

    @Test
    void GIVEN_a_done_row_newer_than_the_cutoff_WHEN_housekeeping_runs_THEN_it_is_retained() {
        outbox.insert(message("order-1", 1));
        outbox.forceDone(1);

        // Cutoff is before the row's creation → not eligible.
        assertThat(outbox.cleanup(clock.instant().minus(Duration.ofDays(1)), 10)).isZero();
        assertThat(outbox.size()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failed_head_WHEN_the_blocked_count_is_read_THEN_only_the_rows_behind_it_are_counted() {
        outbox.insert(message("order-1", 1));   // id 1 — the head that fails
        outbox.insert(message("order-1", 2));   // id 2 — behind the failure
        outbox.insert(message("order-1", 3));   // id 3 — behind the failure
        OutboxRecord head = claimAll(10).get(0);
        assertThat(outbox.blockedCount()).hasValue(0);

        outbox.markFailed(head, "poison");
        // Inserted after the claim so it stays PENDING: a healthy aggregate waiting its turn, which is
        // what makes the two readings differ below.
        outbox.insert(message("order-2", 1));   // id 4

        // Must match the JDBC store exactly — this double is what the unit tests reason about, so a
        // divergence here would let a relay behaviour pass in unit tests and fail against a database.
        assertThat(outbox.blockedCount()).hasValue(2);
        assertThat(outbox.lag().orElseThrow().pending()).isEqualTo(3);
    }

    @Test
    void GIVEN_a_failure_after_rows_already_delivered_WHEN_the_blocked_count_is_read_THEN_earlier_rows_are_not_counted() {
        outbox.insert(message("order-1", 1));   // id 1 — delivered before the failure
        outbox.insert(message("order-1", 2));   // id 2 — fails
        outbox.insert(message("order-1", 3));   // id 3 — behind the failure
        outbox.markDone(claimAll(10).get(0));
        OutboxRecord second = claimAll(10).get(0);

        outbox.markFailed(second, "poison");

        // Only what follows the failure in chain order counts; the delivered row ahead of it is not
        // waiting for anything.
        assertThat(outbox.blockedCount()).hasValue(1);
    }

    @Test
    void GIVEN_a_non_positive_bucket_count_or_attempt_ceiling_WHEN_the_outbox_is_created_THEN_it_is_rejected() {
        assertThatThrownBy(() -> new InMemoryOutbox(0, MAX_ATTEMPTS, clock))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bucketCount must be positive");
        assertThatThrownBy(() -> new InMemoryOutbox(BUCKETS, 0, clock))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxAttempts must be positive");

        assertThat(new InMemoryOutbox(1, 1, clock).allBuckets()).containsExactly(0);
    }

    @Test
    void GIVEN_a_bucket_count_WHEN_every_bucket_is_requested_THEN_exactly_that_many_are_returned_from_zero() {
        assertThat(new InMemoryOutbox(4, MAX_ATTEMPTS, clock).allBuckets()).containsExactlyInAnyOrder(0, 1, 2, 3);
    }

    @Test
    void GIVEN_an_id_no_row_has_WHEN_it_is_looked_up_or_forced_THEN_it_is_absent_or_refused() {
        assertThat(outbox.byId(42)).isNull();
        assertThatThrownBy(() -> outbox.bucketOf(42)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.forceDone(42)).isInstanceOf(IllegalArgumentException.class);
        assertThat(outbox.replaysOf(42)).isEmpty();

        outbox.insert(message("order-1", 1));
        assertThat(outbox.replaysOf(1)).hasValue(0);
    }

    @Test
    void GIVEN_rows_in_several_statuses_WHEN_filtered_by_one_status_THEN_only_those_rows_come_back() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));
        outbox.insert(message("order-3", 1));
        outbox.forceDone(1);
        outbox.forceFailed(3, "boom");

        assertThat(outbox.byStatus(OutboxStatus.PENDING)).extracting(OutboxRecord::id).containsExactly(2L);
        assertThat(outbox.byStatus(OutboxStatus.FAILED)).extracting(OutboxRecord::id).containsExactly(3L);
    }

    @Test
    void GIVEN_failed_and_other_rows_WHEN_the_failed_count_is_read_THEN_only_failed_rows_are_counted() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));
        outbox.insert(message("order-3", 1));
        outbox.forceFailed(1, "boom");
        outbox.forceFailed(2, "boom");
        outbox.forceDone(3);

        assertThat(outbox.failedCount()).hasValue(2);
    }

    @Test
    void GIVEN_rows_in_some_buckets_WHEN_the_occupied_buckets_are_read_THEN_exactly_their_buckets_come_back() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));

        assertThat(outbox.occupiedBuckets()).containsExactlyInAnyOrderElementsOf(
                new HashSet<>(List.of(outbox.bucketOf(1), outbox.bucketOf(2))));
    }

    @Test
    void GIVEN_pending_rows_not_created_in_id_order_WHEN_the_lag_is_read_THEN_the_oldest_pending_row_sets_its_age() {
        Instant start = clock.instant();
        clock.set(start.minus(Duration.ofHours(2)));
        outbox.insert(message("order-0", 1));   // id 1 — the oldest of all, but delivered: not lag
        outbox.forceDone(1);
        clock.set(start);
        outbox.insert(message("order-1", 1));   // id 2 — pending, neither first nor last in age
        clock.set(start.minus(Duration.ofHours(1)));
        outbox.insert(message("order-2", 1));   // id 3 — the oldest pending row
        clock.set(start.plus(Duration.ofHours(1)));
        outbox.insert(message("order-3", 1));   // id 4 — the newest

        assertThat(outbox.lag().orElseThrow().pending()).isEqualTo(3);
        assertThat(outbox.lag().orElseThrow().oldestSince()).hasValue(start.minus(Duration.ofHours(1)));
    }

    @Test
    void GIVEN_old_discarded_and_failed_rows_WHEN_housekeeping_runs_THEN_the_discarded_row_goes_and_the_failed_one_stays() {
        outbox.insert(message("order-1", 1));
        outbox.insert(message("order-2", 1));
        outbox.forceFailed(1, "boom");
        outbox.discard(1, "safe to skip");
        outbox.forceFailed(2, "boom");
        clock.advance(Duration.ofDays(1));

        assertThat(outbox.cleanup(clock.instant(), 10)).isEqualTo(1);
        assertThat(outbox.byId(1)).isNull();
        assertThat(outbox.byId(2).status()).isEqualTo(OutboxStatus.FAILED);
    }

    @Test
    void GIVEN_a_delivered_row_removed_by_housekeeping_WHEN_an_event_with_its_aggregate_and_sequence_number_is_inserted_THEN_it_is_accepted() {
        outbox.insert(message("order-1", 1));
        outbox.forceDone(1);
        clock.advance(Duration.ofDays(1));
        outbox.cleanup(clock.instant(), 10);

        outbox.insert(message("order-1", 1));

        assertThat(outbox.size()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_failed_head_WHEN_a_later_row_of_its_aggregate_is_not_pending_THEN_that_row_is_not_counted_as_blocked() {
        outbox.insert(message("order-1", 1));   // id 1 — fails
        outbox.insert(message("order-1", 2));   // id 2 — pending behind it: blocked
        outbox.insert(message("order-1", 3));   // id 3 — delivered by an operator: not waiting for anything
        outbox.forceFailed(1, "poison");
        outbox.forceDone(3);

        assertThat(outbox.blockedCount()).hasValue(1);
    }

    private static OutboxMessage.Builder order() {
        return OutboxMessage.builder().aggregateId("order-7").aggregateType("Order").unsequenced()
                .payload("{}".getBytes(StandardCharsets.UTF_8));
    }
}
