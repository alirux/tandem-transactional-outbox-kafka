package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.codingful.tandem.core.LagSnapshot;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class JdbcOutboxStoreIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final String WORKER = "worker-1";
    private static final Duration LEASE = Duration.ofSeconds(60);
    // Longer than any batch, so a claim that read rows in id order would have to cross it to reach what follows.
    private static final int LONG_CHAIN = 400;

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);
    private final JdbcOutboxStore store = new JdbcOutboxStore(DATA_SOURCE, 10);

    private void insert(String aggregateId, long seq) {
        repository.insert(message(aggregateId, seq));
    }

    private void insertChain(String aggregateId, long firstSeq, long lastSeq) {
        List<OutboxMessage> chain = new ArrayList<>();
        for (long s = firstSeq; s <= lastSeq; s++) {
            chain.add(message(aggregateId, s));
        }
        repository.insertAll(chain);
    }

    private static OutboxMessage message(String aggregateId, long seq) {
        return OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq).payload("{}".getBytes()).build();
    }

    @Test
    void GIVEN_a_row_that_was_never_replayed_WHEN_its_replay_count_is_read_THEN_it_reads_zero() {
        insert("order-1", 1);

        assertThat(store.replaysOf(1L)).hasValue(0);
    }

    /**
     * Cleanup can delete a DONE row between its ack and this lookup, and an absent row cannot be shown
     * not to have been replayed — so the answer is "unknown", never a confident zero that the relay
     * would read as a write-side ordering violation (§3.9).
     */
    @Test
    void GIVEN_a_row_that_no_longer_exists_WHEN_its_replay_count_is_read_THEN_the_answer_is_unknown() {
        assertThat(store.replaysOf(404L)).isEmpty();
    }

    // The "unreachable database → TandemException" invariant used to be pinned here per-adapter; it
    // is now proven once, for every Jdbc* adapter, by JdbcTest (item 30).

    private static Set<Integer> allBuckets() {
        Set<Integer> buckets = new HashSet<>();
        for (int b = 0; b < BUCKETS; b++) {
            buckets.add(b);
        }
        return buckets;
    }

    private List<OutboxRecord> claim(int batchSize) {
        return store.claimBatch(allBuckets(), WORKER, LEASE, batchSize);
    }

    @Test
    void GIVEN_chains_across_aggregates_WHEN_claimed_THEN_only_the_locked_head_of_each_aggregate_is_returned() {
        insert("order-1", 1);   // id 1 — head
        insert("order-1", 2);   // id 2 — blocked
        insert("order-2", 1);   // id 3 — head

        List<OutboxRecord> claimed = claim(10);

        assertThat(claimed).extracting(OutboxRecord::id).containsExactlyInAnyOrder(1L, 3L);
        assertThat(claimed).allSatisfy(r -> {
            assertThat(r.status()).isEqualTo(OutboxStatus.IN_FLIGHT);
            assertThat(r.lockedBy()).isEqualTo(WORKER);
            assertThat(r.lockedUntil()).isNotNull();
        });
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.PENDING.code());   // the gated successor stays PENDING
    }

    @Test
    void GIVEN_a_claimed_head_WHEN_marked_done_in_a_batch_THEN_the_successor_becomes_claimable() {
        insert("order-1", 1);
        insert("order-1", 2);

        OutboxRecord headClaim = claim(10).get(0);
        long head = headClaim.id();
        assertThat(claim(10)).isEmpty();   // successor blocked until the head finishes
        store.markDoneBatch(List.of(headClaim));

        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_a_claimed_head_WHEN_marked_done_on_its_own_THEN_its_lease_is_released_and_the_successor_becomes_claimable() {
        insert("order-1", 1);
        insert("order-1", 2);

        OutboxRecord headClaim = claim(10).get(0);
        long head = headClaim.id();
        store.markDone(headClaim);

        assertThat(statusOf(head)).isEqualTo(OutboxStatus.DONE.code());
        // A delivered row holding a stale lease diverges from the in-memory double and leaves dead
        // entries in the partial in-flight index — the ownership must go with the delivery.
        assertThat(holdsALease(head)).isFalse();
        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_a_retried_row_WHEN_its_next_attempt_is_in_the_future_THEN_it_is_not_claimable_until_due() {
        insert("order-1", 1);
        OutboxRecord claimed = claim(10).get(0);
        long id = claimed.id();

        store.markForRetry(claimed, "transient", Duration.ofHours(1));
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(attemptsOf(id)).isEqualTo(1);
        assertThat(claim(10)).isEmpty();

        execute("UPDATE tandem_outbox SET next_attempt_at = now() - interval '1 second'");   // now due
        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(id);
    }

    @Test
    void GIVEN_no_retry_delay_WHEN_marked_for_retry_THEN_it_is_due_immediately() {
        insert("order-1", 1);
        OutboxRecord claimed = claim(10).get(0);
        long id = claimed.id();

        store.markForRetry(claimed, "transient", null);   // now() + NULL = NULL → due immediately, not in the future

        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(id);
    }

    @Test
    void GIVEN_a_failed_head_WHEN_present_THEN_it_blocks_its_aggregate_and_bumps_the_attempt() {
        insert("order-1", 1);
        insert("order-1", 2);
        OutboxRecord headClaim = claim(10).get(0);
        long head = headClaim.id();

        store.markFailed(headClaim, "poison");

        assertThat(statusOf(head)).isEqualTo(OutboxStatus.FAILED.code());
        assertThat(attemptsOf(head)).isEqualTo(1);
        assertThat(claim(10)).isEmpty();   // the FAILED head gates the chain
    }

    @Test
    void GIVEN_an_expired_lease_WHEN_reclaimed_THEN_attempts_climb_until_the_row_is_quarantined_to_failed() {
        JdbcOutboxStore quarantining = new JdbcOutboxStore(DATA_SOURCE, 2);   // maxAttempts = 2
        insert("order-1", 1);
        long id = repoFirstId();

        // First expiry → reclaimed to PENDING with attempts = 1.
        quarantining.claimBatch(allBuckets(), WORKER, Duration.ofMillis(1), 10);
        sleep(50);
        assertThat(quarantining.reclaimExpiredLeases()).isEqualTo(1);
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(attemptsOf(id)).isEqualTo(1);

        // Second expiry reaches maxAttempts → quarantined to FAILED.
        quarantining.claimBatch(allBuckets(), WORKER, Duration.ofMillis(1), 10);
        sleep(50);
        assertThat(quarantining.reclaimExpiredLeases()).isEqualTo(1);
        assertThat(statusOf(id)).isEqualTo(OutboxStatus.FAILED.code());
        assertThat(attemptsOf(id)).isEqualTo(2);
    }

    @Test
    void GIVEN_an_empty_outbox_WHEN_the_backlog_is_read_THEN_it_reports_nothing_waiting() {
        LagSnapshot lag = store.lag().orElseThrow();

        assertThat(lag.pending()).isZero();
        assertThat(lag.oldestSince()).isEmpty();
        assertThat(lag.ageSecondsAt(Instant.now())).isZero();
    }

    @Test
    void GIVEN_events_waiting_and_others_in_flight_or_delivered_WHEN_the_backlog_is_read_THEN_only_the_waiting_ones_count() {
        insert("order-1", 1);   // id 1 — becomes IN_FLIGHT below
        insert("order-2", 1);   // id 2 — becomes DONE below
        insert("order-3", 1);   // id 3 — stays PENDING
        insert("order-4", 1);   // id 4 — stays PENDING
        List<OutboxRecord> claimed = claim(2);   // claims the two lowest ids, leaving 3 and 4 waiting
        store.markDone(claimed.stream().filter(r -> r.id() == 2).findFirst().orElseThrow());

        LagSnapshot lag = store.lag().orElseThrow();

        // order-1 is in flight: work in progress, not backlog. If its relay dies, the reclaim puts it
        // back to PENDING and it re-enters this count on its own.
        assertThat(lag.pending()).isEqualTo(2);
        assertThat(lag.oldestSince()).isPresent();
        assertThat(lag.ageSecondsAt(lag.oldestSince().orElseThrow().plusSeconds(45))).isEqualTo(45);
    }

    /**
     * {@code created_at} is stamped by the database, so the backlog's age has to be measured on the
     * database's clock too: a relay host whose clock runs an hour ahead would otherwise report every
     * waiting row an hour older than it is, and fire any age alert at once.
     */
    @Test
    void GIVEN_a_database_clock_an_hour_behind_the_relay_hosts_WHEN_the_backlog_is_read_THEN_its_age_is_the_one_the_database_measures() {
        DataSource clockBehind = dataSourceWithClockAnHourBehind();
        insert("order-1", 1);
        execute("UPDATE tandem_outbox SET created_at = clock_an_hour_behind.now() - interval '30 seconds'");

        LagSnapshot lag = new JdbcOutboxStore(clockBehind, 10).lag().orElseThrow();

        assertThat(lag.ageSecondsAt(Instant.now())).isBetween(30d, 40d);
    }

    @Test
    void GIVEN_a_backlog_read_held_up_by_a_busy_database_WHEN_it_returns_THEN_the_age_includes_the_time_it_waited() {
        // The backlog keeps ageing while the read waits; an age fixed when the read began would hide
        // exactly the seconds an alert on a struggling database needs.
        insert("order-1", 1);
        execute("UPDATE tandem_outbox SET created_at = now() - interval '10 seconds'");

        LagSnapshot lag = readHeldUpOnTheOutboxFor(Duration.ofMillis(1500), () -> store.lag().orElseThrow());

        Instant now = Instant.now();
        double expected = Duration.between(oldestCreatedAt(), now).toMillis() / 1000d;
        assertThat(lag.ageSecondsAt(now)).isBetween(expected - 0.5, expected + 0.5);
    }

    @Test
    void GIVEN_a_batch_of_acks_one_of_them_superseded_WHEN_marked_done_THEN_only_the_current_attempts_are_done() {
        insert("order-1", 1);   // id 1 — its lease expires and another worker claims it
        insert("order-2", 1);   // id 2 — still held by the acked attempt
        List<OutboxRecord> acked = claim(10);
        execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second' WHERE id = 1");
        assertThat(store.reclaimExpiredLeases()).isEqualTo(1);
        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(1L);

        store.markDoneBatch(acked);

        assertThat(statusOf(1)).isEqualTo(OutboxStatus.IN_FLIGHT.code());
        assertThat(statusOf(2)).isEqualTo(OutboxStatus.DONE.code());
    }

    @Test
    void GIVEN_a_record_no_claim_returned_WHEN_reported_as_failed_THEN_the_row_is_untouched() {
        insert("order-1", 1);
        OutboxRecord claimed = claim(10).get(0);
        store.markDone(claimed);
        OutboxRecord withoutLease = claimed.toBuilder().lockedUntil(null).build();

        store.markFailed(withoutLease, "poison");
        store.markForRetry(withoutLease, "transient", null);
        assertThat(store.markDiscarded(withoutLease, "given up", "poison")).isFalse();
        assertThat(store.release(List.of(withoutLease))).isZero();

        assertThat(statusOf(claimed.id())).isEqualTo(OutboxStatus.DONE.code());
        assertThat(attemptsOf(claimed.id())).isZero();
    }

    @ParameterizedTest
    @EnumSource
    void GIVEN_an_error_that_quotes_a_NUL_WHEN_the_failure_is_recorded_THEN_it_is_stored_without_it(Failure failure) {
        insert("order-1", 1);
        OutboxRecord claimed = claim(10).get(0);

        failure.record(store, claimed, "cannot parse \0 at 3");

        assertThat(statusOf(claimed.id())).isEqualTo(failure.status.code());
        assertThat(lastErrorOf(claimed.id())).isEqualTo("cannot parse \uFFFD at 3");
    }

    @ParameterizedTest
    @EnumSource
    void GIVEN_an_error_without_a_message_WHEN_the_failure_is_recorded_THEN_none_is_stored(Failure failure) {
        insert("order-1", 1);
        OutboxRecord claimed = claim(10).get(0);

        failure.record(store, claimed, null);

        assertThat(statusOf(claimed.id())).isEqualTo(failure.status.code());
        assertThat(lastErrorOf(claimed.id())).isNull();
    }

    /** The outcomes of a failed attempt, each with the status it leaves. */
    private enum Failure {
        RETRIED(OutboxStatus.PENDING) {
            @Override
            void record(JdbcOutboxStore store, OutboxRecord claimed, String error) {
                store.markForRetry(claimed, error, Duration.ZERO);
            }
        },
        BLOCKED(OutboxStatus.FAILED) {
            @Override
            void record(JdbcOutboxStore store, OutboxRecord claimed, String error) {
                store.markFailed(claimed, error);
            }
        },
        DISCARDED(OutboxStatus.DISCARDED) {
            @Override
            void record(JdbcOutboxStore store, OutboxRecord claimed, String error) {
                store.markDiscarded(claimed, "given up", error);
            }
        };

        final OutboxStatus status;

        Failure(OutboxStatus status) {
            this.status = status;
        }

        abstract void record(JdbcOutboxStore store, OutboxRecord claimed, String error);
    }

    @Test
    void GIVEN_a_head_that_cannot_be_delivered_WHEN_it_is_discarded_THEN_the_row_says_why_and_the_aggregate_goes_on() {
        insert("order-1", 1);
        insert("order-1", 2);
        OutboxRecord head = claim(10).get(0);

        assertThat(store.markDiscarded(head, "too large \0 for the topic", "record too large")).isTrue();

        assertThat(statusOf(head.id())).isEqualTo(OutboxStatus.DISCARDED.code());
        assertThat(discardReasonOf(head.id())).isEqualTo("too large \uFFFD for the topic");
        assertThat(lastErrorOf(head.id())).isEqualTo("record too large");
        assertThat(attemptsOf(head.id())).isEqualTo(1);
        assertThat(holdsALease(head.id())).isFalse();
        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(2L);
    }

    @Test
    void GIVEN_a_row_claimed_again_WHEN_the_old_attempt_discards_it_THEN_nothing_changes() {
        insert("order-1", 1);
        OutboxRecord superseded = claim(10).get(0);
        execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second'");
        assertThat(store.reclaimExpiredLeases()).isEqualTo(1);
        OutboxRecord current = claim(10).get(0);

        assertThat(store.markDiscarded(superseded, "given up", "late")).isFalse();

        assertThat(statusOf(current.id())).isEqualTo(OutboxStatus.IN_FLIGHT.code());
        assertThat(attemptsOf(current.id())).isEqualTo(current.attempts());
        assertThat(lastErrorOf(current.id())).isEqualTo(current.lastError());
        assertThat(discardReasonOf(current.id())).isNull();
        assertThat(store.markDiscarded(current, "given up", "poison")).as("the attempt that holds it can").isTrue();
    }

    @Test
    void GIVEN_retried_rows_claimed_again_WHEN_they_are_released_THEN_attempts_error_and_due_time_are_as_they_were() {
        insert("order-1", 1);
        insert("order-2", 1);
        for (OutboxRecord failing : claim(10)) {
            store.markForRetry(failing, "transient", Duration.ZERO);
        }
        List<OutboxRecord> claimed = claim(10);
        assertThat(claimed).hasSize(2).allSatisfy(r -> assertThat(r.nextAttemptAt()).isNotNull());

        assertThat(store.release(claimed)).isEqualTo(2);

        assertThat(claimed).allSatisfy(r -> {
            assertThat(statusOf(r.id())).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(holdsALease(r.id())).isFalse();
        });
        List<OutboxRecord> again = claim(10);
        assertThat(again).hasSize(2).allSatisfy(r -> {
            assertThat(r.attempts()).isEqualTo(1);
            assertThat(r.lastError()).isEqualTo("transient");
        });
        assertThat(again).extracting(OutboxRecord::nextAttemptAt)
                .containsExactlyInAnyOrderElementsOf(claimed.stream().map(OutboxRecord::nextAttemptAt).toList());
    }

    @Test
    void GIVEN_claimed_rows_one_of_them_superseded_WHEN_they_are_released_THEN_only_the_one_still_held_goes_back() {
        insert("order-1", 1);
        insert("order-2", 1);
        List<OutboxRecord> claimed = claim(10);
        OutboxRecord superseded = claimed.get(0);
        OutboxRecord held = claimed.get(1);
        execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second' WHERE id = " + superseded.id());
        store.reclaimExpiredLeases();
        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(superseded.id());

        assertThat(store.release(claimed)).isEqualTo(1);

        assertThat(statusOf(superseded.id())).isEqualTo(OutboxStatus.IN_FLIGHT.code());
        assertThat(statusOf(held.id())).isEqualTo(OutboxStatus.PENDING.code());
    }

    @Test
    void GIVEN_a_permanently_failed_head_WHEN_the_failed_count_is_read_THEN_it_reflects_the_live_table() {
        insert("order-1", 1);
        insert("order-2", 1);
        OutboxRecord firstClaim = claim(10).get(0);
        long first = firstClaim.id();

        assertThat(store.failedCount()).hasValue(0);

        store.markFailed(firstClaim, "poison");
        assertThat(store.failedCount()).hasValue(1);

        // A live read, not a tally of failure events: the row leaving FAILED (an operator's DISCARD,
        // simulated here by the raw UPDATE the Admin API will issue — Q24) must bring the count back
        // down. A count that only ever grows would misreport a resolved incident as still-open forever.
        setStatus(first, 4);   // DISCARDED
        assertThat(store.failedCount()).hasValue(0);
    }

    @Test
    void GIVEN_a_failed_head_WHEN_the_blocked_count_is_read_THEN_only_the_rows_behind_it_are_counted() {
        insert("order-1", 1);   // id 1 — becomes the FAILED head below
        insert("order-1", 2);   // id 2 — behind the failure
        insert("order-1", 3);   // id 3 — behind the failure
        OutboxRecord headClaim = claim(10).get(0);
        long head = headClaim.id();

        assertThat(store.blockedCount()).hasValue(0);

        store.markFailed(headClaim, "poison");
        // Inserted after the claim so it stays PENDING: a healthy aggregate waiting its turn, which is
        // what makes the two readings differ below.
        insert("order-2", 1);   // id 4

        // The two rows of order-1 only. order-2's row is waiting too, and lag() counts all three, but
        // it is claimable — that is exactly the distinction this reading exists to make.
        assertThat(store.blockedCount()).hasValue(2);
        assertThat(store.lag().orElseThrow().pending()).isEqualTo(3);
    }

    @Test
    void GIVEN_a_failure_resolved_by_an_operator_WHEN_the_blocked_count_is_read_THEN_the_chain_is_no_longer_blocked() {
        insert("order-1", 1);
        insert("order-1", 2);
        OutboxRecord headClaim = claim(10).get(0);
        long head = headClaim.id();
        store.markFailed(headClaim, "poison");
        assertThat(store.blockedCount()).hasValue(1);

        // A live read, like failedCount: once the head leaves FAILED the chain is claimable again and
        // the count must fall back. A reading that only ever grew would keep an alert latched on after
        // the incident was resolved — the very failure this gauge was added to prevent.
        setStatus(head, 4);   // DISCARDED

        assertThat(store.blockedCount()).hasValue(0);
    }

    @Test
    void GIVEN_a_failure_after_rows_already_delivered_WHEN_the_blocked_count_is_read_THEN_earlier_rows_are_not_counted() {
        insert("order-1", 1);   // id 1 — delivered before the failure
        insert("order-1", 2);   // id 2 — becomes the FAILED row
        insert("order-1", 3);   // id 3 — behind the failure
        store.markDone(claim(10).get(0));
        OutboxRecord secondClaim = claim(10).get(0);
        long second = secondClaim.id();

        store.markFailed(secondClaim, "poison");

        // Only what comes after the failure in chain order is blocked by it; the delivered row ahead of
        // it is not waiting for anything. This is what separates the reading from "how many rows does a
        // broken aggregate have" — the wrong implementation would answer 3 here.
        assertThat(store.blockedCount()).hasValue(1);
    }

    @Test
    void GIVEN_terminal_rows_older_than_the_cutoff_WHEN_cleaned_up_THEN_they_are_deleted_and_others_kept() {
        insert("order-1", 1);   // id 1 → DONE
        insert("order-2", 1);   // id 2 → DONE
        store.markDoneBatch(claim(10));
        insert("order-3", 1);   // id 3 → stays PENDING

        // Cutoff after the rows' creation → both DONE rows are eligible.
        assertThat(store.cleanup(Instant.now().plus(Duration.ofHours(1)), 10)).isEqualTo(2);
        assertThat(statusOf(3)).isEqualTo(OutboxStatus.PENDING.code());
        assertThat(rowExists(1)).isFalse();
    }

    /**
     * Cleanup is not bucket-scoped (§3.7), so every relay instance runs it over the same rows. This
     * pins the property that makes that safe under concurrency: a pass steps over what another pass
     * already holds instead of queueing behind it. Two passes that both wait produced real deadlocks —
     * ~1.4% of passes with two instances over six hours
     * (docs/benchmark-results/2026-08-30-endurance).
     */
    @Test
    void GIVEN_rows_another_cleanup_pass_is_holding_WHEN_cleanup_runs_THEN_it_deletes_the_rest_without_waiting()
            throws Exception {
        for (int i = 1; i <= 6; i++) {
            insert("order-" + i, 1);
        }
        store.markDoneBatch(claim(10));
        Instant cutoff = Instant.now().plus(Duration.ofHours(1));

        try (Connection holder = DATA_SOURCE.getConnection()) {
            holder.setAutoCommit(false);
            try (Statement lock = holder.createStatement()) {
                lock.execute("SELECT id FROM tandem_outbox WHERE id IN (1, 2) FOR UPDATE");
            }

            // Preemptive because the failure mode is a wait, not a wrong answer: without SKIP LOCKED
            // this call blocks until the holder's transaction ends, which never happens while it is
            // blocked — a plain assertion would hang the build instead of failing it.
            int deleted = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> store.cleanup(cutoff, 10));

            assertThat(deleted).isEqualTo(4);
            assertThat(rowExists(1)).isTrue();
            assertThat(rowExists(3)).isFalse();
            holder.rollback();
        }

        // Skipped, not stranded: whatever a pass steps over is collected by the next one.
        assertThat(store.cleanup(cutoff, 10)).isEqualTo(2);
    }

    @Test
    void GIVEN_terminal_rows_newer_than_the_cutoff_WHEN_cleaned_up_THEN_they_are_retained() {
        insert("order-1", 1);
        store.markDoneBatch(claim(10));

        assertThat(store.cleanup(Instant.now().minus(Duration.ofHours(1)), 10)).isZero();
        assertThat(rowExists(1)).isTrue();
    }

    @Test
    void GIVEN_the_baseline_schema_WHEN_inspected_THEN_the_dispatch_and_aggregate_indexes_exist() {
        assertThat(indexNames()).contains("idx_tandem_outbox_dispatch", "idx_tandem_outbox_aggregate");
    }

    @Test
    void GIVEN_several_workers_claiming_the_SAME_buckets_concurrently_WHEN_they_race_THEN_no_row_is_claimed_twice()
            throws Exception {
        // Models the transient membership-change window (LLD-jdbc §3.2): during a bucket handover two
        // instances can momentarily both believe they own the same bucket, so both poll it. Row-level
        // exclusivity is carried by the outbox row's status + FOR UPDATE SKIP LOCKED (the claim), NOT by
        // bucket ownership — so even when every worker passes the identical full bucket set (the maximal
        // "everyone owns bucket X" overlap), each row must be claimed by exactly one worker.
        int aggregates = 400;
        for (int a = 0; a < aggregates; a++) {
            insert("order-" + a, 1);   // one claimable head per aggregate → 400 rows all in contention
        }

        int workers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        CountDownLatch releaseAllAtOnce = new CountDownLatch(1);
        List<Future<List<Long>>> futures = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            String workerId = "worker-" + w;
            futures.add(pool.submit(() -> {
                releaseAllAtOnce.await();
                List<Long> claimedIds = new ArrayList<>();
                List<OutboxRecord> batch;
                while (!(batch = store.claimBatch(allBuckets(), workerId, LEASE, 25)).isEmpty()) {
                    batch.forEach(r -> claimedIds.add(r.id()));
                }
                return claimedIds;
            }));
        }
        releaseAllAtOnce.countDown();   // start every worker together → maximal contention

        List<Long> allClaimed = new ArrayList<>();
        for (Future<List<Long>> f : futures) {
            allClaimed.addAll(f.get());
        }
        pool.shutdown();
        assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).isTrue();

        // Every row claimed, and no id claimed by two workers (a duplicate would mean the same event
        // could be published twice by two instances — the exact double-processing the design forbids).
        assertThat(allClaimed).hasSize(aggregates);
        assertThat(new HashSet<>(allClaimed)).as("no row claimed by more than one worker").hasSize(aggregates);
    }

    @Test
    void GIVEN_head_rows_locked_by_another_open_transaction_WHEN_a_worker_claims_THEN_it_skips_exactly_those_and_loses_nothing()
            throws Exception {
        // Deterministic counterpart to the racing test above: rather than hoping two claims overlap, we
        // hold real row locks from a separate still-open transaction, then claim. This forces the exact
        // interleaving the transient handover window relies on (LLD-jdbc §3.2): the claim's FOR UPDATE
        // SKIP LOCKED must hand the claimer only the un-locked rows, never a row another holds.
        for (int a = 0; a < 10; a++) {
            insert("order-" + a, 1);   // heads, ids 1..10, one per aggregate → all independently claimable
        }
        List<Long> lockedIds = List.of(1L, 3L, 5L, 7L, 9L);

        try (Connection holder = DATA_SOURCE.getConnection()) {
            holder.setAutoCommit(false);
            try (PreparedStatement ps = holder.prepareStatement(
                    "SELECT id FROM tandem_outbox WHERE id = ANY(?) FOR UPDATE")) {
                ps.setArray(1, holder.createArrayOf("bigint", lockedIds.toArray()));
                ps.executeQuery().close();   // locks held open until holder rolls back
            }

            // SKIP LOCKED never waits, so this returns immediately with only the un-locked heads.
            List<Long> claimed = store.claimBatch(allBuckets(), "worker-B", LEASE, 100)
                    .stream().map(OutboxRecord::id).toList();
            assertThat(claimed).containsExactlyInAnyOrder(2L, 4L, 6L, 8L, 10L);
            assertThat(claimed).doesNotContainAnyElementsOf(lockedIds);

            holder.rollback();   // release the locks
        }

        // Nothing was lost: the previously-locked heads were never claimed and are now claimable.
        assertThat(claim(100)).extracting(OutboxRecord::id).containsExactlyInAnyOrder(1L, 3L, 5L, 7L, 9L);
    }

    @Test
    void GIVEN_a_long_chain_with_its_head_in_flight_WHEN_the_relay_claims_THEN_the_head_of_an_aggregate_queued_behind_it_is_claimed() {
        JdbcOutboxStore claims = store;
        int chain = LONG_CHAIN + 10;
        insertChain("hot", 1, chain);   // ids 1..chain
        insert("cold", 1);      // id chain + 1: queued behind the whole chain
        assertThat(claims.claimBatch(allBuckets(), WORKER, LEASE, 1)).extracting(OutboxRecord::id)
                .containsExactly(1L);   // the hot head goes in flight

        assertThat(claims.claimBatch(allBuckets(), WORKER, LEASE, 10)).extracting(OutboxRecord::id)
                .containsExactly(chain + 1L);
    }

    @Test
    void GIVEN_a_long_chain_WHEN_the_relay_claims_THEN_heads_queued_behind_it_still_respect_their_chain() {
        JdbcOutboxStore claims = store;
        insert("cold", 1);      // id 1
        int chain = LONG_CHAIN + 10;
        insertChain("hot", 1, chain);   // ids 2..chain + 1
        insert("cold", 2);      // id chain + 2, gated by id 1
        insert("gated", 1);     // id chain + 3, FAILED: gates its successor
        insert("gated", 2);     // id chain + 4
        insert("retrying", 1);  // id chain + 5, due only in an hour
        insert("retrying", 2);  // id chain + 6
        setStatus(chain + 3L, OutboxStatus.FAILED.code());
        OutboxRecord retrying = claims.claimBatch(allBuckets(), WORKER, LEASE, 10).stream()
                .filter(r -> r.id() == chain + 5L).findFirst().orElseThrow();
        claims.markForRetry(retrying, "transient", Duration.ofHours(1));
        // In flight now: the cold head (1) and the hot head (2).

        assertThat(claims.claimBatch(allBuckets(), WORKER, LEASE, 10)).isEmpty();
    }

    @Test
    void GIVEN_heads_in_several_buckets_WHEN_a_worker_claims_its_own_buckets_THEN_only_their_heads_are_claimed() {
        JdbcOutboxStore claims = store;
        for (int a = 0; a < 40; a++) {
            insert("order-" + a, 1);
        }
        Set<Integer> evenBuckets = new HashSet<>();
        for (int b = 0; b < BUCKETS; b += 2) {
            evenBuckets.add(b);
        }

        List<OutboxRecord> claimed = claims.claimBatch(evenBuckets, WORKER, LEASE, 100);

        assertThat(claimed).isNotEmpty().allSatisfy(r -> assertThat(evenBuckets).contains(bucketOf(r.id())));
        assertThat(claimed).hasSize(countInBuckets(evenBuckets));
    }

    @Test
    void GIVEN_long_interleaved_chains_and_workers_racing_on_the_same_buckets_WHEN_they_deliver_everything_THEN_each_aggregate_is_delivered_once_and_in_order() throws Exception {
        JdbcOutboxStore claims = store;
        int aggregates = 20;
        int perAggregate = 60;   // 1200 interleaved rows
        List<OutboxMessage> rows = new ArrayList<>();
        for (int s = 1; s <= perAggregate; s++) {
            for (int a = 0; a < aggregates; a++) {
                rows.add(message("agg-" + a, s));
            }
        }
        for (int s = 1; s <= LONG_CHAIN; s++) {
            rows.add(message("agg-0", perAggregate + s));   // a long tail on one aggregate, ahead of later rows
        }
        for (int a = 1; a < aggregates; a++) {
            rows.add(message("agg-" + a, perAggregate + 1));
        }
        repository.insertAll(rows);
        int total = aggregates * perAggregate + LONG_CHAIN + (aggregates - 1);

        int workers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Long> delivered = java.util.Collections.synchronizedList(new ArrayList<>());
        List<Future<?>> futures = new ArrayList<>();
        for (int w = 0; w < workers; w++) {
            String workerId = "worker-" + w;
            futures.add(pool.submit(() -> {
                start.await();
                int idle = 0;
                while (idle < 20) {
                    List<OutboxRecord> batch = claims.claimBatch(allBuckets(), workerId, LEASE, 7);
                    if (batch.isEmpty()) {
                        idle++;
                        Thread.sleep(5);
                        continue;
                    }
                    idle = 0;
                    // Recorded before the ack: a successor can only be claimed after this mark-DONE commits.
                    batch.forEach(r -> delivered.add(r.id()));
                    claims.markDoneBatch(batch);
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : futures) {
            f.get(120, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(delivered).hasSize(total).doesNotHaveDuplicates();
        java.util.Map<String, List<Long>> byAggregate = aggregateOfEachRow();
        byAggregate.forEach((aggregate, ids) -> assertThat(delivered.stream().filter(ids::contains).toList())
                .as("delivery order of %s", aggregate)
                .isSorted());
    }

    // --- helpers ---

    private static int bucketOf(long id) {
        return intColumn("SELECT bucket FROM tandem_outbox WHERE id = ?", id);
    }

    private static int countInBuckets(Set<Integer> buckets) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM tandem_outbox WHERE bucket = ANY(?)")) {
            ps.setArray(1, conn.createArrayOf("integer", buckets.toArray()));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static java.util.Map<String, List<Long>> aggregateOfEachRow() {
        java.util.Map<String, List<Long>> rows = new java.util.HashMap<>();
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT aggregate_id, id FROM tandem_outbox");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                rows.computeIfAbsent(rs.getString(1), k -> new ArrayList<>()).add(rs.getLong(2));
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return rows;
    }

    private long repoFirstId() {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT min(id) FROM tandem_outbox");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int statusOf(long id) {
        return intColumn("SELECT status FROM tandem_outbox WHERE id = ?", id);
    }

    private static int attemptsOf(long id) {
        return intColumn("SELECT attempts FROM tandem_outbox WHERE id = ?", id);
    }

    /** Sets the raw status code directly — stands in for an Admin API transition not yet built (Q24). */
    private static void setStatus(long id, int statusCode) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("UPDATE tandem_outbox SET status = ? WHERE id = ?")) {
            ps.setInt(1, statusCode);
            ps.setLong(2, id);
            ps.executeUpdate();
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

    private static boolean holdsALease(long id) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT locked_by IS NOT NULL OR locked_until IS NOT NULL FROM tandem_outbox WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean rowExists(long id) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM tandem_outbox WHERE id = ?")) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Set<String> indexNames() {
        Set<String> names = new HashSet<>();
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT indexname FROM pg_indexes WHERE tablename = 'tandem_outbox'");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return names;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
