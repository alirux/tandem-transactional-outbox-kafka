package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.AggregateId;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.ReplayCriteria;
import com.codingful.tandem.core.ReplayResult;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Set;
import org.junit.jupiter.api.Test;

class JdbcReplayServiceIT extends AbstractPostgresIT {

    private static final String LAST_FAILURE_REASON = "broker unreachable";
    private static final String DISCARD_REASON = "no longer needed";

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, 256);
    private final JdbcReplayService replay = new JdbcReplayService(DATA_SOURCE);

    private void insert(String aggregateId, long seq) {
        repository.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq).payload("{}".getBytes()).build());
    }

    private static void setStatus(long id, OutboxStatus status, int attempts) {
        execute("UPDATE tandem_outbox SET status = " + status.code() + ", attempts = " + attempts
                + " WHERE id = " + id);
    }

    private static void discard(long id) {
        execute("UPDATE tandem_outbox SET status = " + OutboxStatus.DISCARDED.code() + ", attempts = 5,"
                + " last_error = '" + LAST_FAILURE_REASON + "', discard_reason = '" + DISCARD_REASON + "'"
                + " WHERE id = " + id);
    }

    @Test
    void GIVEN_done_and_failed_and_discarded_rows_WHEN_replayed_by_aggregate_THEN_the_discarded_one_is_left_alone() {
        insert("order-1", 1);   // id 1 → DONE
        insert("order-1", 2);   // id 2 → FAILED
        insert("order-1", 3);   // id 3 → DISCARDED (replayed only when named)
        setStatus(1, OutboxStatus.DONE, 5);
        setStatus(2, OutboxStatus.FAILED, 5);
        setStatus(3, OutboxStatus.DISCARDED, 5);

        ReplayResult result = replay.replay(new ReplayCriteria(
                AggregateId.of("order-1"), null, null, null, Set.of(), false));

        assertThat(result.matched()).isEqualTo(2);
        assertThat(result.replayed()).isEqualTo(2);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(attemptsOf(1)).isZero();   // reset to a fresh attempt budget
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(statusOf(3)).isEqualTo(OutboxStatus.DISCARDED.code());   // not named, untouched
    }

    @Test
    void GIVEN_a_discarded_row_WHEN_it_is_replayed_by_name_THEN_it_is_queued_again_without_its_discard_reason() {
        insert("order-1", 1);
        discard(1);

        ReplayResult result = replay.replay(new ReplayCriteria(
                null, null, 1L, 1L, Set.of(OutboxStatus.DISCARDED), false));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(attemptsOf(1)).isZero();
        assertThat(discardReasonOf(1)).isNull();   // a reason belongs to a discarded row only
        assertThat(lastErrorOf(1)).isEqualTo(LAST_FAILURE_REASON);
        assertThat(replaysOf(1)).isEqualTo(1);
    }

    @Test
    void GIVEN_a_discarded_row_behind_a_later_one_in_flight_WHEN_it_is_replayed_by_name_THEN_it_is_skipped() {
        insert("order-1", 1);
        insert("order-1", 2);
        discard(1);
        setStatus(2, OutboxStatus.IN_FLIGHT, 0);

        ReplayResult result = replay.replay(new ReplayCriteria(
                null, null, 1L, 1L, Set.of(OutboxStatus.DISCARDED), false));

        assertThat(result.matched()).isZero();
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.DISCARDED.code());
        assertThat(discardReasonOf(1)).isEqualTo(DISCARD_REASON);
    }

    @Test
    void GIVEN_a_discarded_row_WHEN_its_id_is_replayed_without_naming_its_status_THEN_it_is_left_alone() {
        insert("order-1", 1);
        discard(1);

        ReplayResult result = replay.replay(new ReplayCriteria(null, null, 1L, 1L, Set.of(), false));

        assertThat(result.matched()).isZero();
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.DISCARDED.code());
        assertThat(discardReasonOf(1)).isEqualTo(DISCARD_REASON);
    }

    @Test
    void GIVEN_a_failed_row_WHEN_replayed_THEN_it_gets_a_fresh_attempt_budget_but_keeps_the_failure_reason() {
        insert("order-1", 1);
        execute("UPDATE tandem_outbox SET status = " + OutboxStatus.FAILED.code() + ", attempts = 5,"
                + " last_error = '" + LAST_FAILURE_REASON + "' WHERE id = 1");

        replay.replay(new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false));

        assertThat(statusOf(1)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(attemptsOf(1)).isZero();
        assertThat(lastErrorOf(1)).isEqualTo(LAST_FAILURE_REASON);   // the operator's only "why did it fail?"
        assertThat(replaysOf(1)).isEqualTo(1);   // the attempt budget resets, the replay history does not
    }

    @Test
    void GIVEN_a_later_row_of_the_aggregate_in_flight_WHEN_the_aggregate_is_replayed_THEN_only_the_rows_after_it_reset() {
        // Reset to PENDING, the earlier row would be claimed behind its in-flight successor and reach the
        // broker after it: the head-of-chain claim only waits on earlier rows.
        insert("order-1", 1);   // id 1 → DONE, behind the in-flight row: skipped
        insert("order-1", 2);   // id 2 → IN_FLIGHT
        insert("order-1", 3);   // id 3 → FAILED, after the in-flight row: replayed
        setStatus(1, OutboxStatus.DONE, 1);
        setStatus(2, OutboxStatus.IN_FLIGHT, 1);
        setStatus(3, OutboxStatus.FAILED, 5);
        ReplayCriteria criteria = new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false);

        ReplayResult dryRun = replay.replay(new ReplayCriteria(
                criteria.aggregateId(), null, null, null, Set.of(), true));
        ReplayResult result = replay.replay(criteria);

        assertThat(dryRun.matched()).isEqualTo(1);   // the preview counts what the replay would reset
        assertThat(result.matched()).isEqualTo(1);
        assertThat(result.replayed()).isEqualTo(1);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.DONE.code());
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.IN_FLIGHT.code());
        assertThat(statusOf(3)).isEqualTo(OutboxStatus.PENDING.code());
    }

    @Test
    void GIVEN_a_row_in_flight_in_another_aggregate_WHEN_replayed_in_bulk_THEN_it_holds_back_only_its_own_aggregate() {
        insert("order-1", 1);   // id 1 → DONE, nothing of order-1 in flight: replayed
        insert("order-2", 1);   // id 2 → DONE, behind order-2's in-flight row: skipped
        insert("order-2", 2);   // id 3 → IN_FLIGHT
        setStatus(1, OutboxStatus.DONE, 1);
        setStatus(2, OutboxStatus.DONE, 1);
        setStatus(3, OutboxStatus.IN_FLIGHT, 1);

        ReplayResult result = replay.replay(new ReplayCriteria(null, "Order", null, null, Set.of(), false));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.DONE.code());
    }

    @Test
    void GIVEN_a_row_replayed_repeatedly_WHEN_inspected_THEN_every_replay_is_counted() {
        // "Replayed twice" is a different story from "replayed once" when reconstructing an incident,
        // so the row carries a count rather than a flag.
        insert("order-1", 1);
        setStatus(1, OutboxStatus.FAILED, 5);
        ReplayCriteria criteria = new ReplayCriteria(AggregateId.of("order-1"), null, null, null, Set.of(), false);

        replay.replay(criteria);
        setStatus(1, OutboxStatus.FAILED, 5);
        replay.replay(criteria);
        setStatus(1, OutboxStatus.FAILED, 5);
        replay.replay(criteria);

        assertThat(replaysOf(1)).isEqualTo(3);
    }

    @Test
    void GIVEN_a_row_that_was_never_replayed_WHEN_inspected_THEN_its_replay_count_is_zero() {
        insert("order-1", 1);

        assertThat(replaysOf(1)).isZero();
    }

    @Test
    void GIVEN_several_failed_rows_WHEN_replaying_a_single_id_THEN_only_that_row_is_reset() {
        // The Admin API's single-message replay narrows to one row with fromId == toId, so this is the
        // most-used shape of the range selector, not an exotic one.
        insert("order-1", 1);
        insert("order-1", 2);
        insert("order-1", 3);
        setStatus(1, OutboxStatus.FAILED, 5);
        setStatus(2, OutboxStatus.FAILED, 5);
        setStatus(3, OutboxStatus.FAILED, 5);

        ReplayResult result = replay.replay(new ReplayCriteria(null, null, 2L, 2L, Set.of(), false));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.FAILED.code());
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(statusOf(3)).isEqualTo(OutboxStatus.FAILED.code());
    }

    @Test
    void GIVEN_a_dry_run_WHEN_replayed_THEN_it_reports_the_matches_and_leaves_the_row_exactly_as_it_was() {
        insert("order-1", 1);
        // A value other than the one a real replay writes in every column it touches, so leaving any of
        // them alone is observable.
        execute("UPDATE tandem_outbox SET status = " + OutboxStatus.FAILED.code() + ", attempts = 3, replays = 2,"
                + " last_error = '" + LAST_FAILURE_REASON + "', next_attempt_at = TIMESTAMPTZ '2026-01-01 00:00:00+00',"
                + " locked_by = 'relay-1', locked_until = TIMESTAMPTZ '2026-01-01 00:01:00+00',"
                + " discard_reason = '" + DISCARD_REASON + "' WHERE id = 1");
        String before = replayedColumnsOf(1);

        ReplayResult result = replay.replay(new ReplayCriteria(
                AggregateId.of("order-1"), null, null, null, Set.of(), true));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(result.replayed()).isZero();
        assertThat(result.dryRun()).isTrue();
        assertThat(replayedColumnsOf(1)).isEqualTo(before);
    }

    @Test
    void GIVEN_a_status_selector_with_no_replayable_status_WHEN_replayed_THEN_nothing_matches() {
        insert("order-1", 1);
        setStatus(1, OutboxStatus.FAILED, 3);

        // PENDING is not a replayable status - intersecting it with {DONE, FAILED, DISCARDED} leaves nothing eligible.
        ReplayResult result = replay.replay(new ReplayCriteria(null, null, null, null, Set.of(OutboxStatus.PENDING), false));

        assertThat(result.matched()).isZero();
        assertThat(result.replayed()).isZero();
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.FAILED.code());   // unchanged
    }

    @Test
    void GIVEN_a_status_selector_WHEN_replaying_by_type_THEN_only_rows_in_that_status_reset() {
        insert("order-1", 1);   // id 1 → DONE (should stay)
        insert("order-2", 1);   // id 2 → FAILED (should reset)
        setStatus(1, OutboxStatus.DONE, 1);
        setStatus(2, OutboxStatus.FAILED, 1);

        ReplayResult result = replay.replay(new ReplayCriteria(
                null, "Order", null, null, Set.of(OutboxStatus.FAILED), false));

        assertThat(result.matched()).isEqualTo(1);
        assertThat(statusOf(1)).isEqualTo(OutboxStatus.DONE.code());
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.PENDING.code());
    }

    // The "unreachable database → TandemException" invariant used to be pinned here per-adapter; it
    // is now proven once, for every Jdbc* adapter, by JdbcTest (item 30).

    private static int statusOf(long id) {
        return intColumn("SELECT status FROM tandem_outbox WHERE id = ?", id);
    }

    private static int attemptsOf(long id) {
        return intColumn("SELECT attempts FROM tandem_outbox WHERE id = ?", id);
    }

    private static int replaysOf(long id) {
        return intColumn("SELECT replays FROM tandem_outbox WHERE id = ?", id);
    }

    /** Every column a replay writes, plus the failure reason it keeps, as one comparable value. */
    private static String replayedColumnsOf(long id) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT concat_ws('|', status, attempts, replays,"
                     + " last_error, next_attempt_at, locked_by, locked_until, discard_reason) FROM tandem_outbox WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String lastErrorOf(long id) {
        return textColumn("SELECT last_error FROM tandem_outbox WHERE id = ?", id);
    }

    private static String discardReasonOf(long id) {
        return textColumn("SELECT discard_reason FROM tandem_outbox WHERE id = ?", id);
    }

    private static String textColumn(String sql, long id) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int intColumn(String sql, long id) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
