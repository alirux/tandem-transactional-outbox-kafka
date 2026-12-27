package com.codingful.tandem.test;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.AggregateId;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.ReplayCriteria;
import com.codingful.tandem.core.ReplayResult;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Behaviour of {@link InMemoryOutbox}'s {@code ReplayService}/{@code DiscardService} implementations —
 * the Admin API's mutating actions (slice 2), unit-tested against a real collaborator (no mocks, AGENTS).
 */
class InMemoryOutboxReplayAndDiscardTest {

    private static final String LAST_FAILURE_REASON = "broker unreachable";
    private static final String DISCARD_REASON = "no longer needed";

    private InMemoryOutbox outbox;

    @BeforeEach
    void setUp() {
        outbox = new InMemoryOutbox(256, 3, ControllableClock.atEpochDay());
    }

    private long insert(String aggregateId) {
        return insert(aggregateId, 1);
    }

    private long insert(String aggregateId, long seq) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq).payload("{}".getBytes()).build());
        return outbox.byId(outbox.size()).id();
    }

    private long insertDiscarded(String aggregateId) {
        long id = insert(aggregateId);
        outbox.forceFailed(id, LAST_FAILURE_REASON);
        outbox.discard(id, DISCARD_REASON);
        return id;
    }

    // --- replay ---

    @Test
    void GIVEN_done_and_failed_and_discarded_rows_WHEN_replayed_by_aggregate_THEN_the_discarded_one_is_left_alone() {
        long done = insert("order-1");
        outbox.forceDone(done);
        long failed = insert("order-2");
        outbox.forceFailed(failed, "boom");
        long discarded = insert("order-3");
        outbox.forceFailed(discarded, "boom");
        outbox.discard(discarded, "no longer needed");

        ReplayResult result = outbox.replay(new ReplayCriteria(null, "Order", null, null, Set.of(), false));

        assertThat(result.matched()).isEqualTo(2);
        assertThat(result.replayed()).isEqualTo(2);
        assertThat(outbox.byId(done).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(failed).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(discarded).status()).isEqualTo(OutboxStatus.DISCARDED);   // not named, untouched
    }

    @Test
    void GIVEN_a_discarded_row_WHEN_it_is_replayed_by_name_THEN_it_is_queued_again_without_its_discard_reason() {
        long id = insertDiscarded("order-1");

        ReplayResult result = outbox.replay(
                new ReplayCriteria(null, null, id, id, Set.of(OutboxStatus.DISCARDED), false));

        assertThat(result.replayed()).isEqualTo(1);
        OutboxRecord replayed = outbox.byId(id);
        assertThat(replayed.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(replayed.attempts()).isZero();
        assertThat(replayed.discardReason()).isNull();   // a reason belongs to a discarded row only
        assertThat(replayed.lastError()).isEqualTo(LAST_FAILURE_REASON);
        assertThat(outbox.findById(id).orElseThrow().replays()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_discarded_row_behind_a_later_one_in_flight_WHEN_it_is_replayed_by_name_THEN_it_is_skipped() {
        long id = insertDiscarded("order-1");
        insert("order-1", 2);
        outbox.claimBatch(outbox.allBuckets(), "relay-1", Duration.ofMinutes(1), 10);

        ReplayResult result = outbox.replay(
                new ReplayCriteria(null, null, id, id, Set.of(OutboxStatus.DISCARDED), false));

        assertThat(result.matched()).isZero();
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(outbox.byId(id).discardReason()).isEqualTo(DISCARD_REASON);
    }

    @Test
    void GIVEN_a_discarded_row_WHEN_its_id_is_replayed_without_naming_its_status_THEN_it_is_left_alone() {
        long id = insertDiscarded("order-1");

        ReplayResult result = outbox.replay(new ReplayCriteria(null, null, id, id, Set.of(), false));

        assertThat(result.matched()).isZero();
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(outbox.byId(id).discardReason()).isEqualTo(DISCARD_REASON);
    }

    @Test
    void GIVEN_a_later_row_of_the_aggregate_in_flight_WHEN_the_aggregate_is_replayed_THEN_only_the_rows_after_it_reset() {
        long behind = insert("order-1");
        outbox.forceDone(behind);
        long inFlight = insert("order-1", 2);
        outbox.claimBatch(outbox.allBuckets(), "relay-1", Duration.ofMinutes(1), 10);
        long after = insert("order-1", 3);
        outbox.forceFailed(after, "boom");
        ReplayCriteria criteria = new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false);

        ReplayResult dryRun = outbox.replay(new ReplayCriteria(
                criteria.aggregateId(), null, null, null, Set.of(), true));
        ReplayResult result = outbox.replay(criteria);

        assertThat(dryRun.matched()).isEqualTo(1);
        assertThat(result.replayed()).isEqualTo(1);
        assertThat(outbox.byId(behind).status()).isEqualTo(OutboxStatus.DONE);
        assertThat(outbox.byId(inFlight).status()).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(outbox.byId(after).status()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_row_in_flight_in_another_aggregate_WHEN_replayed_in_bulk_THEN_it_holds_back_only_its_own_aggregate() {
        long free = insert("order-1");
        outbox.forceDone(free);
        long behind = insert("order-2");
        outbox.forceDone(behind);
        insert("order-2", 2);
        outbox.claimBatch(outbox.allBuckets(), "relay-1", Duration.ofMinutes(1), 10);

        ReplayResult result = outbox.replay(new ReplayCriteria(null, "Order", null, null, Set.of(), false));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(outbox.byId(free).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(behind).status()).isEqualTo(OutboxStatus.DONE);
    }

    @Test
    void GIVEN_a_replayed_row_WHEN_inspected_THEN_it_has_a_fresh_attempt_budget_but_keeps_the_failure_reason() {
        long id = insert("order-1");
        outbox.forceFailed(id, "boom");
        outbox.forceFailed(id, LAST_FAILURE_REASON);

        outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));

        OutboxRecord replayed = outbox.byId(id);
        assertThat(replayed.status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(replayed.attempts()).isZero();
        assertThat(replayed.lastError()).isEqualTo(LAST_FAILURE_REASON);   // the operator's only "why did it fail?"
        assertThat(outbox.findById(id).orElseThrow().replays()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_row_replayed_repeatedly_WHEN_inspected_THEN_every_replay_is_counted() {
        long id = insert("order-1");
        ReplayCriteria criteria = new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false);

        outbox.forceFailed(id, "boom");
        outbox.replay(criteria);
        outbox.forceFailed(id, "boom again");
        outbox.replay(criteria);

        assertThat(outbox.findById(id).orElseThrow().replays()).isEqualTo(2);
    }

    @Test
    void GIVEN_a_row_that_was_never_replayed_WHEN_inspected_THEN_its_replay_count_is_zero() {
        long id = insert("order-1");

        assertThat(outbox.findById(id).orElseThrow().replays()).isZero();
    }

    @Test
    void GIVEN_a_dry_run_WHEN_replayed_THEN_it_reports_the_matches_without_changing_any_row() {
        long id = insert("order-1");
        outbox.forceFailed(id, "boom");

        ReplayResult result = outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), true));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(result.replayed()).isZero();
        assertThat(result.dryRun()).isTrue();
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.FAILED);   // unchanged
    }

    @Test
    void GIVEN_a_status_selector_WHEN_replaying_by_type_THEN_only_rows_in_that_status_reset() {
        long stayDone = insert("order-1");
        outbox.forceDone(stayDone);
        long resetFailed = insert("order-2");
        outbox.forceFailed(resetFailed, "boom");

        ReplayResult result = outbox.replay(
                new ReplayCriteria(null, "Order", null, null, Set.of(OutboxStatus.FAILED), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(outbox.byId(stayDone).status()).isEqualTo(OutboxStatus.DONE);
        assertThat(outbox.byId(resetFailed).status()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_an_id_range_WHEN_replayed_THEN_only_rows_inside_the_range_are_replayed() {
        long first = insert("order-1");
        outbox.forceFailed(first, "boom");
        long second = insert("order-2");
        outbox.forceFailed(second, "boom");

        ReplayResult result = outbox.replay(new ReplayCriteria(null, null, first, first, Set.of(), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(outbox.byId(first).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(second).status()).isEqualTo(OutboxStatus.FAILED);
    }

    @Test
    void GIVEN_no_replayable_rows_match_WHEN_replayed_THEN_nothing_is_matched_or_replayed() {
        insert("order-1");   // stays PENDING, not replayable

        ReplayResult result = outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));

        assertThat(result.matched()).isZero();
        assertThat(result.replayed()).isZero();
    }

    @Test
    void GIVEN_a_status_selector_with_no_replayable_status_WHEN_replayed_THEN_nothing_matches() {
        long id = insert("order-1");
        outbox.forceFailed(id, "boom");

        // PENDING is not a replayable status - intersecting it with {DONE, FAILED, DISCARDED} leaves nothing eligible.
        ReplayResult result = outbox.replay(new ReplayCriteria(null, null, null, null, Set.of(OutboxStatus.PENDING), false));

        assertThat(result.matched()).isZero();
        assertThat(result.replayed()).isZero();
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.FAILED);   // unchanged
    }

    @Test
    void GIVEN_a_row_from_a_different_aggregate_id_WHEN_replayed_by_aggregate_id_THEN_it_is_excluded() {
        long matching = insert("order-1");
        outbox.forceFailed(matching, "boom");
        long other = insert("order-2");
        outbox.forceFailed(other, "boom");

        ReplayResult result = outbox.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(outbox.byId(matching).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(other).status()).isEqualTo(OutboxStatus.FAILED);   // different aggregate, excluded
    }

    @Test
    void GIVEN_a_row_of_a_different_aggregate_type_WHEN_replayed_by_aggregate_type_THEN_it_is_excluded() {
        long order = insert("order-1");
        outbox.forceFailed(order, "boom");
        outbox.insert(OutboxMessage.builder()
                .aggregateId("cust-1").aggregateType("Customer").seq(1).payload("{}".getBytes()).build());
        long customer = outbox.byId(outbox.size()).id();
        outbox.forceFailed(customer, "boom");

        ReplayResult result = outbox.replay(new ReplayCriteria(null, "Order", null, null, Set.of(), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(outbox.byId(order).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(customer).status()).isEqualTo(OutboxStatus.FAILED);   // different type, excluded
    }

    @Test
    void GIVEN_a_row_below_the_from_id_WHEN_replayed_by_id_range_THEN_it_is_excluded() {
        long below = insert("order-1");
        outbox.forceFailed(below, "boom");
        long inRange = insert("order-2");
        outbox.forceFailed(inRange, "boom");

        ReplayResult result = outbox.replay(new ReplayCriteria(null, null, inRange, inRange, Set.of(), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(outbox.byId(inRange).status()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outbox.byId(below).status()).isEqualTo(OutboxStatus.FAILED);   // below fromId, excluded
    }

    // --- discard ---

    @Test
    void GIVEN_a_failed_row_WHEN_discarded_THEN_it_becomes_discarded_with_the_reason_recorded() {
        long id = insert("order-1");
        outbox.forceFailed(id, "boom");

        boolean discarded = outbox.discard(id, "duplicate event, safe to skip");

        assertThat(discarded).isTrue();
        OutboxRecord record = outbox.byId(id);
        assertThat(record.status()).isEqualTo(OutboxStatus.DISCARDED);
        assertThat(record.discardReason()).isEqualTo("duplicate event, safe to skip");
        assertThat(record.lastError()).isEqualTo("boom");   // original failure reason untouched
    }

    @Test
    void GIVEN_a_pending_row_WHEN_discarded_THEN_it_is_refused_and_left_unchanged() {
        long id = insert("order-1");   // still PENDING

        boolean discarded = outbox.discard(id, "irrelevant");

        assertThat(discarded).isFalse();
        assertThat(outbox.byId(id).status()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_missing_id_WHEN_discarded_THEN_it_is_refused() {
        assertThat(outbox.discard(999_999L, "irrelevant")).isFalse();
    }
}
