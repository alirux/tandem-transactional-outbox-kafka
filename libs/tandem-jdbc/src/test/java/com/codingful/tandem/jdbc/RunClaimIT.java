package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.RecordingDispatcher;
import com.codingful.tandem.test.RecordingMetrics;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The run claim ({@code RelayConfig.maxRowsPerAggregate}): several consecutive rows of one aggregate claimed together, sent one
 * after another and marked DONE together; a run of one claiming the heads alone; and the relay's default run length.
 */
class RunClaimIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final String WORKER = "worker-1";
    private static final String OTHER_WORKER = "worker-2";
    private static final String HOT = "order-hot";
    private static final String COLD = "order-cold";
    private static final Duration LEASE = Duration.ofSeconds(60);
    private static final int MAX_RUN = 16;

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);

    private static JdbcOutboxStore store() {
        return new JdbcOutboxStore(DATA_SOURCE, 10);
    }

    private List<Long> insertChain(String aggregateId, int rows) {
        List<Long> ids = new ArrayList<>();
        for (int seq = 1; seq <= rows; seq++) {
            repository.insert(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").seq((long) seq)
                    .payload("{}".getBytes(StandardCharsets.UTF_8)).build());
            ids.add(queryLong("SELECT max(id) FROM tandem_outbox"));
        }
        return ids;
    }

    private static Set<Integer> allBuckets() {
        Set<Integer> buckets = new HashSet<>();
        for (int b = 0; b < BUCKETS; b++) {
            buckets.add(b);
        }
        return buckets;
    }

    private static long queryLong(String sql) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int status(long id) {
        return (int) queryLong("SELECT status FROM tandem_outbox WHERE id = " + id);
    }

    private static int attempts(long id) {
        return (int) queryLong("SELECT attempts FROM tandem_outbox WHERE id = " + id);
    }

    private static boolean dueLater(long id) {
        return queryLong("SELECT count(*) FROM tandem_outbox WHERE id = " + id + " AND next_attempt_at > now()") == 1;
    }

    private static List<Long> ids(List<OutboxRecord> records) {
        return records.stream().map(OutboxRecord::id).sorted().toList();
    }

    // --- the claim ---

    /** What holds for both forms of the claim. */
    @Nested
    @ParameterizedClass(name = "the claim tells the rows put off from the others: {0}")
    @ValueSource(booleans = {false, true})
    class TheClaim {

        @Parameter
        boolean twoGroups;

        private int share(int batchSize) {
            return twoGroups ? batchSize / JdbcOutboxStore.PUT_OFF_PART : JdbcOutboxStore.ONE_GROUP;
        }

        @Test
        void GIVEN_a_long_chain_WHEN_a_run_is_claimed_THEN_it_holds_the_head_and_the_rows_after_it_up_to_the_run_length() {
            List<Long> chain = insertChain(HOT, 5);

            List<OutboxRecord> run = store().claimRuns(allBuckets(), WORKER, LEASE, 100, 3, share(100));

            assertThat(ids(run)).containsExactlyElementsOf(chain.subList(0, 3));
            assertThat(RelayWorker.runsOf(run)).singleElement().extracting(r -> r.stream().map(OutboxRecord::seq).toList())
                    .isEqualTo(List.of(1L, 2L, 3L));
            assertThat(chain.subList(0, 3)).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
            assertThat(chain.subList(3, 5)).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code()));
            assertThat(run).extracting(OutboxRecord::lockedUntil).containsOnly(run.get(0).lockedUntil());
        }

        @Test
        void GIVEN_a_row_of_the_chain_not_due_yet_WHEN_a_run_is_claimed_THEN_the_run_stops_before_it() {
            List<Long> chain = insertChain(HOT, 5);
            execute("UPDATE tandem_outbox SET next_attempt_at = now() + interval '1 hour' WHERE id = " + chain.get(2));

            List<OutboxRecord> run = store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(run)).containsExactlyElementsOf(chain.subList(0, 2));
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 3})
        void GIVEN_a_row_of_the_chain_in_flight_or_failed_WHEN_a_run_is_claimed_THEN_the_run_stops_before_it(int status) {
            List<Long> chain = insertChain(HOT, 5);
            execute("UPDATE tandem_outbox SET status = " + status + ", locked_until = now() + interval '1 hour' WHERE id = "
                    + chain.get(2));

            List<OutboxRecord> run = store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(run)).containsExactlyElementsOf(chain.subList(0, 2));
        }

        @Test
        void GIVEN_a_delivered_row_between_two_pending_ones_WHEN_a_run_is_claimed_THEN_the_run_goes_on_past_it_as_the_head_gate_does() {
            List<Long> chain = insertChain(HOT, 3);
            execute("UPDATE tandem_outbox SET status = 2 WHERE id = " + chain.get(1));

            List<OutboxRecord> run = store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(run)).containsExactly(chain.get(0), chain.get(2));
        }

        @Test
        void GIVEN_two_long_chains_WHEN_the_claim_has_less_room_than_both_runs_THEN_it_stays_within_the_batch_size_with_every_head_first() {
            List<Long> hot = insertChain(HOT, 5);
            List<Long> cold = insertChain(COLD, 5);

            List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 5, MAX_RUN, share(5));

            // Both heads, both second rows, then the third row of the run whose head is older.
            assertThat(ids(claimed)).containsExactly(hot.get(0), hot.get(1), hot.get(2), cold.get(0), cold.get(1));
        }

        @Test
        void GIVEN_chains_in_two_buckets_WHEN_a_worker_owns_one_bucket_THEN_it_claims_only_that_bucket_s_run() {
            insertChain(HOT, 3);
            List<Long> cold = insertChain(COLD, 3);
            assertThat(BucketHash.bucketFor(COLD, BUCKETS)).isNotEqualTo(BucketHash.bucketFor(HOT, BUCKETS));

            List<OutboxRecord> run = store()
                    .claimRuns(Set.of(BucketHash.bucketFor(COLD, BUCKETS)), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(run)).containsExactlyElementsOf(cold);
        }

        @Test
        void GIVEN_a_run_held_by_one_worker_WHEN_another_worker_claims_THEN_it_gets_no_row_of_that_aggregate_until_the_run_is_done() {
            JdbcOutboxStore store = store();
            List<Long> chain = insertChain(HOT, 5);
            List<OutboxRecord> run = store.claimRuns(allBuckets(), WORKER, LEASE, 100, 3, share(100));

            assertThat(store.claimRuns(allBuckets(), OTHER_WORKER, LEASE, 100, MAX_RUN, share(100))).isEmpty();
            assertThat(store.claimBatch(allBuckets(), OTHER_WORKER, LEASE, 100)).isEmpty();
            store.markDoneBatch(run.stream().filter(r -> r.seq() == 1L).toList());
            assertThat(store.claimRuns(allBuckets(), OTHER_WORKER, LEASE, 100, MAX_RUN, share(100)))
                    .as("The run's later rows are still in flight").isEmpty();

            store.markDoneBatch(run);
            assertThat(ids(store.claimRuns(allBuckets(), OTHER_WORKER, LEASE, 100, MAX_RUN, share(100))))
                    .containsExactlyElementsOf(chain.subList(3, 5));
        }

        @Test
        void GIVEN_a_run_length_of_one_WHEN_a_run_is_claimed_THEN_it_returns_the_heads_the_head_of_chain_claim_returns() {
            List<Long> hot = insertChain(HOT, 3);
            List<Long> cold = insertChain(COLD, 3);

            List<OutboxRecord> run = store().claimRuns(allBuckets(), WORKER, LEASE, 100, 1, share(100));

            assertThat(ids(run)).containsExactly(hot.get(0), cold.get(0));
        }

        @Test
        void GIVEN_an_acked_run_WHEN_its_mark_done_and_the_next_run_claim_share_a_transaction_THEN_the_claim_returns_the_next_run() {
            JdbcOutboxStore store = store();
            List<Long> chain = insertChain(HOT, 6);
            List<OutboxRecord> run = store.claimRuns(allBuckets(), WORKER, LEASE, 100, 3, share(100));

            List<OutboxRecord> next = store.markDoneAndClaim(run, allBuckets(), WORKER, LEASE, 100, 3, share(100));

            assertThat(chain.subList(0, 3)).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
            assertThat(ids(next)).containsExactlyElementsOf(chain.subList(3, 6));
        }

        @Test
        void GIVEN_claimed_rows_never_sent_WHEN_they_are_released_THEN_they_are_pending_again_with_no_attempt_counted() {
            JdbcOutboxStore store = store();
            List<Long> chain = insertChain(HOT, 3);
            List<OutboxRecord> run = store.claimRuns(allBuckets(), WORKER, LEASE, 100, 3, share(100));

            assertThat(store.release(run)).isEqualTo(3);

            assertThat(chain).allSatisfy(id -> {
                assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
                assertThat(attempts(id)).isZero();
                assertThat(dueLater(id)).isFalse();
            });
            assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE locked_by IS NOT NULL")).isZero();
        }

        @Test
        void GIVEN_a_run_whose_lease_was_reclaimed_and_claimed_again_WHEN_the_old_release_arrives_THEN_it_changes_nothing() {
            JdbcOutboxStore store = store();
            List<Long> chain = insertChain(HOT, 3);
            List<OutboxRecord> old = store.claimRuns(allBuckets(), WORKER, LEASE, 100, 3, share(100));
            execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second'");
            assertThat(store.reclaimExpiredLeases()).isEqualTo(3);
            assertThat(store.claimRuns(allBuckets(), OTHER_WORKER, LEASE, 100, 3, share(100))).hasSize(3);

            assertThat(store.release(old)).isZero();

            assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 3})
        void GIVEN_a_head_in_flight_or_failed_WHEN_the_relay_claims_THEN_it_takes_the_other_aggregates_and_nothing_behind_that_head(
                int status) {
            List<Long> blocked = insertChain(HOT, 3);
            List<Long> free = insertChain(COLD, 2);
            execute("UPDATE tandem_outbox SET status = " + status + ", locked_until = now() + interval '1 hour' WHERE id = "
                    + blocked.get(0));

            List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(claimed)).containsExactlyElementsOf(free);
        }

        @Test
        void GIVEN_a_head_waiting_for_its_next_attempt_WHEN_it_becomes_due_THEN_its_whole_chain_is_claimable_again() {
            List<Long> waiting = insertChain(HOT, 3);
            List<Long> free = insertChain(COLD, 2);
            execute("UPDATE tandem_outbox SET attempts = 1, next_attempt_at = now() + interval '1 hour' WHERE id = "
                    + waiting.get(0));

            assertThat(ids(store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100)))).containsExactlyElementsOf(free);

            execute("UPDATE tandem_outbox SET next_attempt_at = now() - interval '1 second' WHERE id = " + waiting.get(0));
            assertThat(ids(store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100)))).containsExactlyElementsOf(waiting);
        }

        @ParameterizedTest
        @ValueSource(strings = {"status = 3", "status = 1", "next_attempt_at = now() + interval '1 hour'"})
        void GIVEN_a_replayed_event_ahead_of_one_that_cannot_move_WHEN_the_relay_claims_THEN_the_replayed_event_goes_out(
                String cannotMove) {
            List<Long> chain = insertChain(HOT, 3);
            // The first event was delivered and an operator replayed it: it heads the chain again, before the blocked one.
            execute("UPDATE tandem_outbox SET " + cannotMove + " WHERE id = " + chain.get(1));

            List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100));

            assertThat(ids(claimed)).containsExactly(chain.get(0));
        }

        @ParameterizedTest
        @ValueSource(strings = {"status = 3", "status = 1", "next_attempt_at = now() + interval '1 hour'"})
        void GIVEN_a_long_queue_behind_a_head_that_cannot_move_WHEN_the_relay_claims_THEN_it_does_not_examine_the_queue_row_by_row(
                String cannotMove) {
            int queued = 2_000;
            execute("INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, payload)"
                            + " SELECT '" + HOT + "', 'Order', " + BucketHash.bucketFor(HOT, BUCKETS) + ", '{}'"
                            + " FROM generate_series(1, " + queued + ")",
                    "UPDATE tandem_outbox SET " + cannotMove + " WHERE id = (SELECT min(id) FROM tandem_outbox)",
                    "ANALYZE tandem_outbox");
            List<Long> free = insertChain(COLD, 1);
            long before = chainLookups();

            assertThat(ids(store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, share(100)))).containsExactlyElementsOf(free);

            // One lookup for the blocked head, and a few for the head claimed and its run.
            assertThat(chainLookups() - before).isLessThan(20);
        }
    }

    // --- the rows put off for a stopped destination, and the others ---

    /** One event for each of {@code count} aggregates, in {@code id} order. */
    private static List<Long> insertSingles(String prefix, int count) {
        execute("INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, payload)"
                + " SELECT '" + prefix + "-' || i, 'Order', i % " + BUCKETS + ", '{}' FROM generate_series(1, " + count
                + ") i ORDER BY i");
        return idsWhere("aggregate_id LIKE '" + prefix + "-%'");
    }

    private static List<Long> idsWhere(String condition) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT id FROM tandem_outbox WHERE " + condition + " ORDER BY id")) {
            List<Long> ids = new ArrayList<>();
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
            return ids;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void putOffAndDue(List<Long> ids) {
        // The higher the id, the longer it has been due.
        execute("UPDATE tandem_outbox SET next_attempt_at = now() - id * interval '1 second' WHERE id BETWEEN "
                + ids.get(0) + " AND " + ids.get(ids.size() - 1));
    }

    @Test
    void GIVEN_many_older_rows_put_off_and_due_WHEN_the_relay_claims_THEN_new_events_get_every_place_but_their_share() {
        List<Long> putOff = insertSingles("put-off", 50);
        List<Long> fresh = insertSingles("new", 50);
        putOffAndDue(putOff);

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 2);

        List<Long> expected = new ArrayList<>(putOff.subList(48, 50));   // those due for longest
        expected.addAll(fresh.subList(0, 8));                            // the oldest
        assertThat(ids(claimed)).containsExactlyElementsOf(expected);
    }

    @Test
    void GIVEN_few_new_events_WHEN_the_relay_claims_THEN_the_rows_put_off_take_the_places_left_free() {
        List<Long> putOff = insertSingles("put-off", 50);
        List<Long> fresh = insertSingles("new", 3);
        putOffAndDue(putOff);

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 2);

        List<Long> expected = new ArrayList<>(putOff.subList(43, 50));
        expected.addAll(fresh);
        assertThat(ids(claimed)).containsExactlyElementsOf(expected);
    }

    @Test
    void GIVEN_few_rows_put_off_WHEN_the_relay_claims_THEN_new_events_take_the_rest_of_their_share() {
        List<Long> putOff = insertSingles("put-off", 1);
        List<Long> fresh = insertSingles("new", 50);
        putOffAndDue(putOff);

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 5);

        assertThat(claimed).hasSize(10);
        assertThat(ids(claimed)).containsAll(putOff).containsAll(fresh.subList(0, 9));
    }

    @Test
    void GIVEN_a_row_put_off_behind_a_failed_event_WHEN_the_relay_claims_THEN_its_place_goes_to_a_new_event() {
        List<Long> blocked = insertChain(HOT, 2);
        List<Long> fresh = insertSingles("new", 20);
        execute("UPDATE tandem_outbox SET status = 3 WHERE id = " + blocked.get(0));
        putOffAndDue(blocked.subList(1, 2));

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 2);

        assertThat(ids(claimed)).containsExactlyElementsOf(fresh.subList(0, 10));
    }

    @Test
    void GIVEN_a_retry_due_after_many_rows_put_off_WHEN_the_relay_claims_THEN_the_retry_goes_out_with_the_new_events() {
        List<Long> putOff = insertSingles("put-off", 50);
        List<Long> retry = insertSingles("retry", 1);
        List<Long> fresh = insertSingles("new", 50);
        putOffAndDue(putOff);
        execute("UPDATE tandem_outbox SET attempts = 1, next_attempt_at = now() WHERE id = " + retry.get(0));

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 0);

        List<Long> expected = new ArrayList<>(retry);
        expected.addAll(fresh.subList(0, 9));
        assertThat(ids(claimed)).containsExactlyElementsOf(expected);
    }

    @Test
    void GIVEN_a_busy_healthy_aggregate_and_many_rows_put_off_WHEN_the_relay_claims_THEN_its_run_comes_before_the_places_left_free() {
        List<Long> putOff = insertSingles("put-off", 50);
        List<Long> chain = insertChain(HOT, 5);
        putOffAndDue(putOff);

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 2);

        List<Long> expected = new ArrayList<>(putOff.subList(45, 50));   // those due for longest
        expected.addAll(chain);
        assertThat(ids(claimed)).containsExactlyElementsOf(expected);
    }

    @Test
    void GIVEN_a_row_put_off_with_events_behind_it_WHEN_it_is_claimed_THEN_it_goes_alone() {
        List<Long> chain = insertChain(HOT, 5);
        putOffAndDue(chain.subList(0, 1));

        assertThat(ids(store().claimRuns(allBuckets(), WORKER, LEASE, 100, MAX_RUN, 20))).containsExactly(chain.get(0));
    }

    @Test
    void GIVEN_more_blocked_events_than_the_claim_looks_at_first_WHEN_the_relay_claims_THEN_it_still_reaches_the_new_ones_behind_them() {
        List<Long> heads = insertSingles("blocked", 30);
        execute("UPDATE tandem_outbox SET next_attempt_at = now() + interval '1 hour'");
        execute("INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, payload)"
                + " SELECT 'blocked-' || (1 + i % 30), 'Order', (1 + i % 30), '{}' FROM generate_series(1, 3000) i");
        List<Long> fresh = insertSingles("new", 20);

        List<OutboxRecord> claimed = store().claimRuns(allBuckets(), WORKER, LEASE, 10, 1, 2);

        assertThat(heads).hasSize(30);
        assertThat(ids(claimed)).containsExactlyElementsOf(fresh.subList(0, 10));
    }

    @Test
    void GIVEN_rows_put_off_WHEN_the_relay_claims_THEN_the_database_does_not_compile_the_claim_and_the_connection_is_left_as_it_was()
            throws SQLException {
        putOffAndDue(insertSingles("put-off", 1));
        recordTheJitSettingOfEachUpdate();
        HikariConfig config = new HikariConfig();
        config.setDataSource(DATA_SOURCE);
        config.setMaximumPoolSize(1);
        try (HikariDataSource pool = new HikariDataSource(config)) {
            assertThat(new JdbcOutboxStore(pool, 10).claimRuns(allBuckets(), WORKER, LEASE, 10, MAX_RUN, 2)).hasSize(1);

            assertThat(settings(DATA_SOURCE, "SELECT jit FROM claim_settings")).containsExactly("off");
            assertThat(settings(pool, "SHOW jit")).as("the same connection, after the claim")
                    .isEqualTo(settings(DATA_SOURCE, "SHOW jit")).containsExactly("on");
        } finally {
            stopRecordingTheJitSetting();
        }
    }

    private static void recordTheJitSettingOfEachUpdate() {
        execute("CREATE TABLE claim_settings (jit text)",
                "CREATE FUNCTION record_jit() RETURNS trigger LANGUAGE plpgsql AS"
                        + " $$BEGIN INSERT INTO claim_settings VALUES (current_setting('jit')); RETURN NULL; END$$",
                "CREATE TRIGGER record_jit AFTER UPDATE ON tandem_outbox FOR EACH STATEMENT EXECUTE FUNCTION record_jit()");
    }

    private static void stopRecordingTheJitSetting() {
        execute("DROP TRIGGER record_jit ON tandem_outbox", "DROP FUNCTION record_jit()", "DROP TABLE claim_settings");
    }

    @Test
    void GIVEN_a_large_backlog_of_rows_put_off_and_due_WHEN_a_worker_of_few_buckets_claims_THEN_it_examines_only_the_few_it_takes() {
        execute("INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, payload)"
                        + " SELECT 'put-off-' || i, 'Order', i % " + BUCKETS + ", '{}' FROM generate_series(1, 60000) i",
                "UPDATE tandem_outbox SET next_attempt_at = now() - id * interval '1 millisecond'",
                "VACUUM ANALYZE tandem_outbox");
        long before = chainLookups();

        assertThat(store().claimRuns(Set.of(0, 1, 2, 3, 4, 5, 6, 7), WORKER, LEASE, 20, MAX_RUN, 4)).hasSize(20);

        // One lookup for each row taken, against the 1 875 of these buckets.
        assertThat(chainLookups() - before).isLessThan(100);
    }

    @Test
    void GIVEN_events_waiting_WHEN_the_relay_asks_whether_some_were_put_off_THEN_those_waiting_for_a_retry_do_not_count() {
        long waiting = insertSingles("waiting", 1).get(0);
        assertThat(store().anyRowPutOff()).as("a new event").isFalse();

        execute("UPDATE tandem_outbox SET attempts = 1, next_attempt_at = now() + interval '1 minute' WHERE id = " + waiting);
        assertThat(store().anyRowPutOff()).as("an event waiting for its retry").isFalse();

        execute("UPDATE tandem_outbox SET attempts = 0 WHERE id = " + waiting);
        assertThat(store().anyRowPutOff()).as("an event put off").isTrue();
    }

    @Test
    void GIVEN_the_last_row_put_off_delivered_WHEN_a_second_has_passed_THEN_the_relay_no_longer_tells_the_two_groups_apart()
            throws SQLException {
        putOffAndDue(insertSingles("put-off", 1));
        AtomicLong nanos = new AtomicLong();
        RelayWorker worker = new RelayWorker(store(), record -> CompletableFuture.completedFuture(null),
                RelayConfig.builder().bucketCount(BUCKETS).batchSize(10).build(), attempts -> Duration.ZERO,
                TandemMetrics.NOOP, Clock.systemUTC(), WORKER, RunClaimIT::allBuckets, nanos::get);
        recordTheJitSettingOfEachUpdate();
        try {
            worker.cycle(true);
            assertThat(settings(DATA_SOURCE, "SELECT jit FROM claim_settings")).as("the form with two groups").contains("off");

            nanos.addAndGet(Duration.ofSeconds(1).toNanos());
            execute("TRUNCATE claim_settings");
            worker.cycle(true);

            assertThat(settings(DATA_SOURCE, "SELECT jit FROM claim_settings")).as("the simple form").isNotEmpty()
                    .containsOnly("on");
        } finally {
            stopRecordingTheJitSetting();
        }
    }

    private static List<String> settings(DataSource dataSource, String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            List<String> values = new ArrayList<>();
            while (rs.next()) {
                values.add(rs.getString(1));
            }
            return values;
        }
    }

    @Test
    void GIVEN_a_few_places_at_a_time_WHEN_the_worker_keeps_claiming_THEN_one_in_five_goes_to_the_rows_put_off() {
        List<Long> putOff = insertSingles("put-off", 50);
        insertSingles("new", 50);
        putOffAndDue(putOff);
        Set<Long> sent = new HashSet<>();
        // One place per claim: the window holds one row, and each is acknowledged before the next claim.
        RelayWorker worker = new RelayWorker(store(), record -> {
            sent.add(record.id());
            return CompletableFuture.completedFuture(null);
        }, RelayConfig.builder().bucketCount(BUCKETS).batchSize(1).build(), attempts -> Duration.ZERO, TandemMetrics.NOOP,
                Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);

        for (int i = 0; i < 20; i++) {
            worker.cycle(true);
        }

        assertThat(sent).hasSize(20);
        assertThat(sent.stream().filter(putOff::contains)).hasSize(4);
    }

    @Test
    void GIVEN_no_row_put_off_WHEN_another_relay_puts_some_off_THEN_within_a_second_they_no_longer_take_the_places_of_new_events() {
        List<Long> old = insertSingles("put-off", 40);
        List<Long> fresh = insertSingles("new", 40);
        AtomicLong nanos = new AtomicLong();
        List<Long> sent = new ArrayList<>();
        RelayWorker worker = new RelayWorker(store(), record -> {
            sent.add(record.id());
            return CompletableFuture.completedFuture(null);
        }, RelayConfig.builder().bucketCount(BUCKETS).batchSize(10).build(), attempts -> Duration.ZERO,
                TandemMetrics.NOOP, Clock.systemUTC(), WORKER, RunClaimIT::allBuckets, nanos::get);
        worker.cycle(true);
        assertThat(sent).containsExactlyInAnyOrderElementsOf(old.subList(0, 10));

        putOffAndDue(old.subList(10, 40));
        nanos.addAndGet(Duration.ofSeconds(1).toNanos());
        sent.clear();
        worker.cycle(true);

        assertThat(sent).hasSize(10);
        assertThat(sent.stream().filter(fresh::contains)).hasSize(8);
    }

    /** How many times the index that finds a row's place in its aggregate's chain was searched so far. */
    private static long chainLookups() {
        // Another session's counters reach the statistics shortly after its transaction ends: read until they settle.
        long previous = -1;
        long current = queryLong(CHAIN_LOOKUPS);
        while (current != previous) {
            LockSupport.parkNanos(Duration.ofMillis(1_200).toNanos());
            previous = current;
            current = queryLong(CHAIN_LOOKUPS);
        }
        return current;
    }

    private static final String CHAIN_LOOKUPS =
            "SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'idx_tandem_outbox_aggregate'";

    // --- the worker ---

    private RelayWorker runWorker(JdbcOutboxStore store, RecordingDispatcher dispatcher, RelayConfig cfg, String workerId) {
        RelayWorker worker = new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ofHours(1), TandemMetrics.NOOP,
                Clock.systemUTC(), workerId, RunClaimIT::allBuckets);
        worker.claimRun(MAX_RUN, Runnable::run);
        return worker;
    }

    private static RelayConfig config() {
        return RelayConfig.builder().bucketCount(BUCKETS).batchSize(100).build();
    }

    @Test
    void GIVEN_a_claimed_run_WHEN_the_worker_sends_it_THEN_each_row_goes_out_only_after_the_previous_one_was_acked() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher dispatcher = new RecordingDispatcher().manualCompletion();
        RelayWorker worker = runWorker(store, dispatcher, config(), WORKER);

        assertThat(worker.cycle(true).claimed()).isEqualTo(3);
        assertThat(dispatcher.dispatchedIds()).containsExactly(chain.get(0));
        dispatcher.completeNext();
        assertThat(dispatcher.dispatchedIds()).containsExactly(chain.get(0), chain.get(1));
        assertThat(worker.flushDone()).as("A run is marked DONE once it is over").isZero();
        dispatcher.completeNext();
        dispatcher.completeNext();

        assertThat(dispatcher.dispatchedIds()).containsExactlyElementsOf(chain);
        assertThat(worker.inFlight()).isZero();
        assertThat(worker.flushDone()).isEqualTo(3);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
    }

    @Test
    void GIVEN_runs_of_two_aggregates_WHEN_the_worker_sends_them_THEN_they_proceed_side_by_side() {
        JdbcOutboxStore store = store();
        List<Long> hot = insertChain(HOT, 2);
        List<Long> cold = insertChain(COLD, 2);
        RecordingDispatcher dispatcher = new RecordingDispatcher().manualCompletion();
        RelayWorker worker = runWorker(store, dispatcher, config(), WORKER);

        worker.cycle(true);

        assertThat(dispatcher.dispatchedIds()).containsExactly(hot.get(0), cold.get(0));
        dispatcher.completeAll();
        assertThat(dispatcher.dispatchedIds()).containsExactly(hot.get(0), cold.get(0), hot.get(1), cold.get(1));
    }

    @Test
    void GIVEN_a_run_whose_middle_row_fails_WHEN_the_outcomes_are_written_THEN_the_rest_is_released_without_an_attempt_and_the_chain_resumes_in_order() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher dispatcher = new RecordingDispatcher().failRecord(chain.get(1), true, 1);
        RelayWorker worker = runWorker(store, dispatcher, config(), WORKER);

        assertThat(worker.cycle(true).claimed()).isEqualTo(4);
        assertThat(dispatcher.dispatchedIds()).containsExactly(chain.get(0), chain.get(1));
        assertThat(worker.flushDone()).isEqualTo(1);
        assertThat(worker.flushFailures()).isEqualTo(3);   // the failed row, then the two rows never sent

        assertThat(status(chain.get(0))).isEqualTo(OutboxStatus.DONE.code());
        assertThat(attempts(chain.get(1))).isEqualTo(1);
        assertThat(dueLater(chain.get(1))).isTrue();
        assertThat(chain.subList(2, 4)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
            assertThat(dueLater(id)).isFalse();
        });
        assertThat(worker.cycle(true).claimed()).as("The chain waits for its failed row's retry").isZero();

        execute("UPDATE tandem_outbox SET next_attempt_at = now() WHERE id = " + chain.get(1));
        assertThat(worker.cycle(true).claimed()).isEqualTo(3);
        assertThat(worker.flushDone()).isEqualTo(3);
        assertThat(dispatcher.dispatchedIds()).containsExactly(chain.get(0), chain.get(1), chain.get(1), chain.get(2),
                chain.get(3));
    }

    @Test
    void GIVEN_a_run_whose_middle_row_is_given_up_WHEN_the_relay_goes_on_THEN_the_rest_of_the_chain_is_delivered_in_order() {
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher dispatcher = new RecordingDispatcher().failRecord(chain.get(1), false);
        RelayWorker worker = runWorker(store(), dispatcher, config(), WORKER);
        discardingUntil(worker, new AtomicBoolean());
        assertThat(worker.cycle(true).claimed()).isEqualTo(4);

        worker.flushDone();
        worker.flushFailures();
        assertThat(worker.cycle(true).claimed()).isEqualTo(2);
        worker.flushDone();

        assertThat(status(chain.get(1))).isEqualTo(OutboxStatus.DISCARDED.code());
        assertThat(dispatcher.dispatchedIds()).containsExactlyElementsOf(chain);
        assertThat(List.of(chain.get(0), chain.get(2), chain.get(3)))
                .allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
    }

    @Test
    void GIVEN_a_run_whose_middle_row_failed_WHEN_the_relay_stops_before_judging_it_THEN_it_goes_back_with_the_rest_of_its_run() {
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher dispatcher = new RecordingDispatcher().failRecord(chain.get(1), false);
        RelayWorker worker = runWorker(store(), dispatcher, config(), WORKER);
        AtomicBoolean stopBegun = new AtomicBoolean();
        discardingUntil(worker, stopBegun);
        worker.cycle(true);
        stopBegun.set(true);

        worker.flushDone();
        worker.flushFailures();

        assertThat(status(chain.get(0))).isEqualTo(OutboxStatus.DONE.code());
        assertThat(chain.subList(1, 4)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
        assertThat(ids(store().claimRuns(allBuckets(), OTHER_WORKER, LEASE, 100, MAX_RUN, JdbcOutboxStore.ONE_GROUP)))
                .as("The next relay takes the whole rest of the chain").containsExactlyElementsOf(chain.subList(1, 4));
    }

    private static void discardingUntil(RelayWorker worker, AtomicBoolean stopBegun) {
        worker.failureHandler(failure -> FailureDecision.discard("Given up"),
                new DiscardGuard("relay-a", 10, Duration.ofMinutes(1), System::nanoTime), stopBegun::get);
    }

    @Test
    void GIVEN_a_run_whose_lease_expires_mid_run_WHEN_another_worker_claims_it_again_THEN_the_old_worker_sends_no_more_and_redelivery_keeps_the_order()
            throws InterruptedException {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        // 300 ms of the lease are left for sends once a delivery timeout is set aside.
        RelayConfig shortLease = RelayConfig.builder().bucketCount(BUCKETS).batchSize(100)
                .rowLease(Duration.ofMillis(1300)).deliveryTimeoutMs(1000).build();
        RecordingDispatcher stalledDispatcher = new RecordingDispatcher().manualCompletion();
        RelayWorker stalled = runWorker(store, stalledDispatcher, shortLease, WORKER);
        assertThat(stalled.cycle(true).claimed()).isEqualTo(3);

        Thread.sleep(400);
        execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second'");
        assertThat(store.reclaimExpiredLeases()).isEqualTo(3);
        RecordingDispatcher successorDispatcher = new RecordingDispatcher();
        RelayWorker successor = runWorker(store, successorDispatcher, config(), OTHER_WORKER);
        assertThat(successor.cycle(true).claimed()).isEqualTo(3);
        stalledDispatcher.completeNext();   // the old attempt's ack of the head arrives late

        assertThat(stalledDispatcher.dispatchedIds()).as("No row is sent past the lease's budget")
                .containsExactly(chain.get(0));
        assertThat(stalled.flushDone()).isEqualTo(1);
        assertThat(stalled.flushFailures()).isEqualTo(2);   // released, but fenced: the successor holds them
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
        assertThat(successorDispatcher.dispatchedIds()).containsExactlyElementsOf(chain);
        assertThat(successor.flushDone()).isEqualTo(3);
        assertThat(chain).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code());
            assertThat(attempts(id)).as("The reclaim counted the attempt, as for any expired lease").isEqualTo(1);
        });
    }

    @Test
    void GIVEN_a_run_being_sent_WHEN_the_worker_stops_THEN_no_further_row_is_sent_and_the_rest_is_released() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher dispatcher = new RecordingDispatcher().manualCompletion();
        RelayWorker worker = runWorker(store, dispatcher, config(), WORKER);
        worker.cycle(true);

        worker.stopSending(Duration.ZERO);
        dispatcher.completeNext();

        assertThat(dispatcher.dispatchedIds()).containsExactly(chain.get(0));
        assertThat(worker.flushDone()).isEqualTo(1);
        assertThat(worker.flushFailures()).isEqualTo(2);
        assertThat(chain.subList(1, 3)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
    }

    @Test
    void GIVEN_an_acked_run_WHEN_the_next_cycle_runs_THEN_it_marks_the_run_done_and_sends_the_next_run() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayWorker worker = new RelayWorker(store, dispatcher, config(), attempts -> Duration.ZERO, TandemMetrics.NOOP,
                Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);
        worker.claimRun(2, Runnable::run);

        assertThat(worker.cycle(true).claimed()).isEqualTo(2);
        RelayWorker.Cycle cycle = worker.cycle(true);

        assertThat(cycle.written()).isEqualTo(2);
        assertThat(cycle.claimed()).isEqualTo(2);
        assertThat(dispatcher.dispatchedIds()).containsExactlyElementsOf(chain);
    }

    @Test
    void GIVEN_a_run_of_one_row_WHEN_the_worker_cycles_THEN_it_sends_one_row_per_aggregate_and_the_next_only_once_the_previous_is_done() {
        JdbcOutboxStore store = store();
        List<Long> hot = insertChain(HOT, 3);
        List<Long> cold = insertChain(COLD, 2);
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        RelayWorker worker = new RelayWorker(store, dispatcher, config(), attempts -> Duration.ZERO, TandemMetrics.NOOP,
                Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);

        assertThat(worker.cycle(true).claimed()).isEqualTo(2);
        assertThat(dispatcher.dispatchedIds()).containsExactly(hot.get(0), cold.get(0));
        assertThat(status(hot.get(1))).isEqualTo(OutboxStatus.PENDING.code());
        RelayWorker.Cycle second = worker.cycle(true);

        assertThat(second.written()).isEqualTo(2);
        assertThat(second.claimed()).isEqualTo(2);
        assertThat(dispatcher.dispatchedIds()).containsExactly(hot.get(0), cold.get(0), hot.get(1), cold.get(1));
        assertThat(status(hot.get(2))).isEqualTo(OutboxStatus.PENDING.code());
    }

    @Test
    void GIVEN_a_relay_configured_with_a_run_length_WHEN_it_runs_on_a_hot_chain_THEN_it_claims_a_run_at_once_and_delivers_it_once_in_order()
            throws InterruptedException {
        assertPoolClaimsRunAndDeliversInOrder(RelayConfig.builder().maxRowsPerAggregate(3), 5, 3);
    }

    @Test
    void GIVEN_a_relay_with_default_settings_WHEN_it_runs_on_a_long_hot_chain_THEN_it_claims_sixteen_rows_of_the_aggregate_at_once()
            throws InterruptedException {
        assertPoolClaimsRunAndDeliversInOrder(RelayConfig.builder(), 20, 16);
    }

    @Test
    void GIVEN_a_relay_limited_to_one_row_per_aggregate_WHEN_it_runs_on_a_hot_chain_THEN_it_claims_the_head_alone_and_delivers_in_order()
            throws InterruptedException {
        assertPoolClaimsRunAndDeliversInOrder(RelayConfig.builder().maxRowsPerAggregate(1), 3, 1);
    }

    /** Starts a one-worker relay on a chain of {@code rows}, checks its first claim took {@code run} rows, then delivers. */
    private void assertPoolClaimsRunAndDeliversInOrder(RelayConfig.Builder settings, int rows, int run)
            throws InterruptedException {
        List<Long> chain = insertChain(HOT, rows);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        RelayConfig cfg = settings.bucketCount(BUCKETS).workersPerInstance(1).build();
        WorkerPool pool = new WorkerPool(store(), broker, cfg);
        try {
            pool.start();
            awaitSend(broker, 1);
            assertThat(chain.subList(0, run)).as("The run is claimed with its head")
                    .allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
            assertThat(status(chain.get(run))).isEqualTo(OutboxStatus.PENDING.code());

            for (int sent = 1; sent <= chain.size(); sent++) {
                awaitSend(broker, sent);
                broker.completeNext();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (queryLong("SELECT count(*) FROM tandem_outbox WHERE status = 2") < chain.size()
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
        } finally {
            pool.stop();
        }

        assertThat(broker.dispatchedIds()).as("Every row once, in the chain's order").containsExactlyElementsOf(chain);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
    }

    @Test
    void GIVEN_a_relay_sending_a_run_WHEN_it_stops_THEN_the_send_in_flight_is_recorded_and_the_rows_never_sent_are_ready_for_the_next_relay()
            throws InterruptedException {
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        String instance = "stops-mid-run";
        WorkerPool pool = new WorkerPool(store(), broker, RelayConfig.builder().bucketCount(BUCKETS)
                .workersPerInstance(1).instanceId(instance).build());
        pool.start();
        Thread stop = new Thread(pool::stop);
        try {
            awaitSend(broker, 1);
            broker.completeNext();
            awaitSend(broker, 2);   // sent by the run's own thread

            stop.start();
            awaitNoThread("tandem-relay-" + instance + "-w0-runs");   // the worker has stopped sending
            broker.completeNext();
            stop.join(Duration.ofSeconds(10).toMillis());
        } finally {
            pool.stop();
        }

        assertThat(stop.isAlive()).isFalse();
        assertThat(broker.dispatchedIds()).containsExactlyElementsOf(chain.subList(0, 2));
        assertThat(chain.subList(0, 2)).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
        assertThat(chain.subList(2, 4)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
    }

    @Test
    void GIVEN_a_relay_sending_a_run_WHEN_a_send_dies_of_a_fatal_error_THEN_the_relay_retries_that_row_and_delivers_the_chain_in_order()
            throws InterruptedException {
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher broker = new RecordingDispatcher();
        AtomicBoolean failed = new AtomicBoolean();
        // The second row, so that it is the run's own thread that dies and not the worker's.
        OutboxDispatcher producer = record -> {
            if (record.id() == chain.get(1) && failed.compareAndSet(false, true)) {
                throw new LinkageError("a class of the broker's client failed to load");
            }
            return broker.dispatch(record);
        };
        WorkerPool pool = new WorkerPool(store(), producer,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build());
        pool.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (queryLong("SELECT count(*) FROM tandem_outbox WHERE status = 2") < chain.size()
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
        } finally {
            pool.stop();
        }

        assertThat(failed).isTrue();
        assertThat(broker.dispatchedIds()).as("Every row once, in the chain's order").containsExactlyElementsOf(chain);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
        assertThat(chain).extracting(RunClaimIT::attempts).containsExactly(0, 1, 0, 0);
    }

    private static void awaitNoThread(String name) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(4).toNanos();   // under the wait for the send in flight
        while (Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.getName().equals(name))
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(Thread.getAllStackTraces().keySet()).extracting(Thread::getName).doesNotContain(name);
    }

    /** Waits until the broker has been handed {@code sends} rows in all, the last of them not yet answered. */
    private static void awaitSend(RecordingDispatcher broker, int sends) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while ((broker.dispatchCount() < sends || broker.pendingCount() == 0) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(broker.dispatchCount()).isEqualTo(sends);
        assertThat(broker.pendingCount()).isEqualTo(1);
    }

    // --- the paths a run can end on besides an acknowledgement or a failed one ---

    private RelayWorker runWorker(JdbcOutboxStore store, OutboxDispatcher dispatcher, String workerId, Executor sender) {
        RelayWorker worker = new RelayWorker(store, dispatcher, config(), attempts -> Duration.ofHours(1),
                TandemMetrics.NOOP, Clock.systemUTC(), workerId, RunClaimIT::allBuckets);
        worker.claimRun(MAX_RUN, sender);
        return worker;
    }

    /**
     * A producer that refuses one row on the spot, the send call itself throwing (a closed producer, a record it
     * cannot serialise), and hands every other row to the broker, here a {@link RecordingDispatcher}.
     */
    private static final class ProducerRefusingOneRow implements OutboxDispatcher {
        final RecordingDispatcher broker = new RecordingDispatcher();
        volatile long refused;

        ProducerRefusingOneRow(long refused) {
            this.refused = refused;
        }

        @Override
        public CompletableFuture<Void> dispatch(OutboxRecord record) {
            if (record.id() == refused) {
                throw new IllegalStateException("producer refused the record");
            }
            return broker.dispatch(record);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void GIVEN_a_run_whose_row_the_producer_refuses_on_the_spot_WHEN_the_worker_sends_it_THEN_no_later_row_is_sent_and_the_chain_resumes_in_order(
            int refusedPosition) {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 4);
        long refused = chain.get(refusedPosition);
        ProducerRefusingOneRow producer = new ProducerRefusingOneRow(refused);
        RelayWorker worker = runWorker(store, producer, WORKER, Runnable::run);

        assertThat(worker.cycle(true).claimed()).isEqualTo(4);

        assertThat(producer.broker.dispatchedIds()).containsExactlyElementsOf(chain.subList(0, refusedPosition));
        assertThat(worker.inFlight()).isZero();
        assertThat(worker.flushDone()).isEqualTo(refusedPosition);
        assertThat(worker.flushFailures()).as("The refused row, then the rows never sent")
                .isEqualTo(1 + chain.size() - refusedPosition - 1);
        assertThat(attempts(refused)).isEqualTo(1);
        assertThat(dueLater(refused)).isTrue();
        assertThat(chain.subList(refusedPosition + 1, chain.size())).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).as("No attempt for a row never sent").isZero();
        });

        producer.refused = -1;
        execute("UPDATE tandem_outbox SET next_attempt_at = now() WHERE id = " + refused);
        assertThat(worker.cycle(true).claimed()).isEqualTo(chain.size() - refusedPosition);
        assertThat(worker.flushDone()).isEqualTo(chain.size() - refusedPosition);
        assertThat(producer.broker.dispatchedIds()).as("Every row once, in the chain's order").containsExactlyElementsOf(chain);
    }

    @Test
    void GIVEN_a_run_whose_sender_no_longer_takes_work_WHEN_a_row_is_acknowledged_THEN_the_run_ends_there_and_its_unsent_rows_are_released() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        ExecutorService sender = Executors.newSingleThreadExecutor();
        RelayWorker worker = runWorker(store, broker, WORKER, sender);
        assertThat(worker.cycle(true).claimed()).isEqualTo(3);

        sender.shutdown();
        broker.completeNext();

        assertThat(broker.dispatchedIds()).containsExactly(chain.get(0));
        assertThat(worker.inFlight()).isZero();
        assertThat(worker.flushDone()).isEqualTo(1);
        assertThat(worker.flushFailures()).isEqualTo(2);
        assertThat(status(chain.get(0))).isEqualTo(OutboxStatus.DONE.code());
        assertThat(chain.subList(1, 3)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });

        RecordingDispatcher next = new RecordingDispatcher();
        RelayWorker successor = runWorker(store, next, OTHER_WORKER, Runnable::run);
        assertThat(successor.cycle(true).claimed()).isEqualTo(2);
        assertThat(next.dispatchedIds()).containsExactlyElementsOf(chain.subList(1, 3));
    }

    @Test
    void GIVEN_unsent_rows_whose_release_fails_WHEN_the_release_is_retried_THEN_they_go_back_to_pending_and_the_chain_resumes_in_order()
            throws SQLException {
        // A database that gives up on a row lock after 300 ms: the release waits on rows another session holds.
        DataSource impatient = dataSourceWith("options=-c%20lock_timeout%3D300");
        JdbcOutboxStore store = new JdbcOutboxStore(impatient, 10);
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher().failRecord(chain.get(0), true, 1);
        RelayWorker worker = runWorker(store, broker, WORKER, Runnable::run);
        assertThat(worker.cycle(true).claimed()).isEqualTo(3);

        try (Connection holder = DATA_SOURCE.getConnection()) {
            holder.setAutoCommit(false);
            try (Statement lock = holder.createStatement()) {
                lock.execute("SELECT id FROM tandem_outbox WHERE id IN (" + chain.get(1) + ", " + chain.get(2)
                        + ") FOR UPDATE");
            }
            assertThatThrownBy(worker::flushFailures).isInstanceOf(RuntimeException.class);
            assertThat(chain.subList(1, 3)).as("Not released, not lost: still leased to the worker")
                    .allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
            holder.rollback();
        }

        assertThat(worker.flushFailures()).as("The failed row was written already; only the release is retried")
                .isEqualTo(2);
        assertThat(attempts(chain.get(0))).isEqualTo(1);
        assertThat(chain.subList(1, 3)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
        execute("UPDATE tandem_outbox SET next_attempt_at = now() WHERE id = " + chain.get(0));
        assertThat(worker.cycle(true).claimed()).isEqualTo(3);
        assertThat(broker.dispatchedIds()).containsExactly(chain.get(0), chain.get(0), chain.get(1), chain.get(2));
    }

    @Test
    void GIVEN_a_run_with_a_send_in_flight_WHEN_the_worker_stops_and_that_send_is_acknowledged_THEN_the_acknowledged_rows_are_marked_done_and_the_rest_released()
            throws InterruptedException {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 4);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        RelayWorker worker = runWorker(store, broker, WORKER, Runnable::run);
        worker.cycle(true);
        broker.completeNext();   // the first row is acknowledged and the second is sent
        Thread acknowledgesLate = new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            broker.completeNext();
        });
        acknowledgesLate.start();

        assertThat(worker.stopSending(Duration.ofSeconds(5))).isTrue();
        // The final flush follows the stop at once, as it does in the worker's loop.
        assertThat(worker.flushDone()).as("Both acknowledged rows are written, none waits for its lease").isEqualTo(2);
        assertThat(worker.flushFailures()).isEqualTo(2);
        acknowledgesLate.join();

        assertThat(broker.dispatchedIds()).containsExactly(chain.get(0), chain.get(1));
        assertThat(chain.subList(0, 2)).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
        assertThat(chain.subList(2, 4)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
    }

    @Test
    void GIVEN_a_run_whose_send_never_gets_an_outcome_WHEN_the_worker_stops_THEN_it_waits_no_longer_than_its_bound_and_the_rows_keep_their_lease() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        ExecutorService sender = Executors.newSingleThreadExecutor();
        RelayWorker worker = runWorker(store, broker, WORKER, sender);
        worker.cycle(true);

        long start = System.nanoTime();
        assertThat(worker.stopSending(Duration.ofMillis(200))).isFalse();

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(2));
        assertThat(worker.flushDone()).isZero();
        assertThat(worker.flushFailures()).isZero();
        assertThat(chain).as("The reclaim of their lease returns them, as for any row in flight at stop")
                .allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT.code()));
        assertThat(sender.isShutdown()).as("A stopped worker leaves no sending thread behind").isTrue();
    }

    @Test
    void GIVEN_a_send_scheduled_before_the_worker_stops_WHEN_it_comes_to_run_after_the_stop_THEN_the_row_is_not_sent_and_is_released()
            throws Exception {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        Deque<Runnable> scheduled = new ArrayDeque<>();   // a sending thread that has not picked its task up yet
        RelayWorker worker = runWorker(store, broker, WORKER, scheduled::add);
        worker.cycle(true);
        broker.completeNext();
        assertThat(scheduled).hasSize(1);

        assertThat(worker.stopSending(Duration.ZERO)).isFalse();
        scheduled.poll().run();

        assertThat(broker.dispatchedIds()).containsExactly(chain.get(0));
        assertThat(worker.inFlight()).isZero();
        assertThat(worker.flushDone()).isEqualTo(1);
        assertThat(worker.flushFailures()).isEqualTo(2);
        assertThat(chain.subList(1, 3)).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
    }

    @Test
    void GIVEN_metrics_wired_WHEN_a_run_is_delivered_THEN_each_of_its_rows_counts_as_published_once() {
        JdbcOutboxStore store = store();
        insertChain(HOT, 3);
        RecordingMetrics metrics = new RecordingMetrics();
        RelayWorker worker = new RelayWorker(store, new RecordingDispatcher().failRecord(
                queryLong("SELECT max(id) FROM tandem_outbox"), true, 1), config(), attempts -> Duration.ofHours(1),
                metrics, Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);
        worker.claimRun(MAX_RUN, Runnable::run);

        worker.cycle(true);

        assertThat(metrics.published()).as("The two acknowledged rows; the failed one is not published").isEqualTo(2);
        assertThat(metrics.publishLatencies()).hasSize(2);
    }

    @Test
    void GIVEN_a_completion_signal_WHEN_a_run_is_delivered_THEN_the_worker_is_woken_once_when_the_run_is_ready_to_be_written() {
        JdbcOutboxStore store = store();
        insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher().manualCompletion();
        RelayWorker worker = runWorker(store, broker, WORKER, Runnable::run);
        List<Integer> inFlightAtSignal = new ArrayList<>();
        worker.onSettled(() -> inFlightAtSignal.add(worker.inFlight()));
        worker.cycle(true);

        broker.completeNext();
        broker.completeNext();
        assertThat(inFlightAtSignal).as("No wake while the run is still sending").isEmpty();
        broker.completeNext();

        assertThat(inFlightAtSignal).containsExactly(0);
        assertThat(worker.flushDone()).isEqualTo(3);
    }

    // --- a send that holds the worker up, as a producer waiting for the broker's metadata does ---

    /**
     * Hands every row to {@code broker}, after running {@code whileBlocked} on the caller's thread during the first
     * send: the other aggregates of the batch wait behind it.
     */
    private record FirstSendBlocks(RecordingDispatcher broker, Runnable whileBlocked) implements OutboxDispatcher {
        @Override
        public CompletableFuture<Void> dispatch(OutboxRecord record) {
            if (broker.dispatchCount() == 0) {
                whileBlocked.run();
            }
            return broker.dispatch(record);
        }
    }

    /** A worker whose lease leaves 300 ms for sends once a delivery timeout is set aside. */
    private RelayWorker shortLeaseWorker(JdbcOutboxStore store, OutboxDispatcher dispatcher, int maxRun) {
        RelayConfig shortLease = RelayConfig.builder().bucketCount(BUCKETS).batchSize(100).maxRowsPerAggregate(maxRun)
                .rowLease(Duration.ofMillis(1300)).deliveryTimeoutMs(1000).build();
        RelayWorker worker = new RelayWorker(store, dispatcher, shortLease, attempts -> Duration.ofHours(1),
                TandemMetrics.NOOP, Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);
        if (maxRun > 1) {   // as WorkerPool does
            worker.claimRun(maxRun, Runnable::run);
        }
        return worker;
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, MAX_RUN})
    void GIVEN_a_batch_held_up_by_its_first_send_WHEN_the_lease_no_longer_covers_a_delivery_THEN_the_other_aggregates_are_released_unsent(
            int maxRun) {
        JdbcOutboxStore store = store();
        List<Long> hot = insertChain(HOT, 1);
        List<Long> cold = insertChain(COLD, 3);
        RecordingDispatcher broker = new RecordingDispatcher();
        RelayWorker worker = shortLeaseWorker(store, new FirstSendBlocks(broker, () -> pause(400)), maxRun);

        worker.cycle(true);
        worker.flushDone();
        worker.flushFailures();

        assertThat(broker.dispatchedIds()).as("Only the send already under way").containsExactlyElementsOf(hot);
        assertThat(worker.inFlight()).isZero();
        assertThat(cold).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).as("No attempt for a row never sent").isZero();
            assertThat(dueLater(id)).isFalse();
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {1, MAX_RUN})
    void GIVEN_a_batch_held_up_past_its_lease_WHEN_another_worker_delivered_its_rows_meanwhile_THEN_they_are_not_sent_again_after_newer_events(
            int maxRun) {
        JdbcOutboxStore store = store();
        insertChain(HOT, 1);
        List<Long> cold = insertChain(COLD, 3);
        RecordingDispatcher broker = new RecordingDispatcher();
        RecordingDispatcher successorBroker = new RecordingDispatcher();
        RelayWorker successor = runWorker(store, successorBroker, config(), OTHER_WORKER);
        RelayWorker stalled = shortLeaseWorker(store, new FirstSendBlocks(broker, () -> {
            pause(400);
            execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second' WHERE status = 1");
            store.reclaimExpiredLeases();
            successor.cycle(true);
            successor.flushDone();
        }), maxRun);

        stalled.cycle(true);

        assertThat(successorBroker.dispatchedIds()).containsAll(cold);
        assertThat(broker.dispatchedIds()).as("An old event after newer ones of its aggregate")
                .doesNotContainAnyElementsOf(cold);
    }

    @Test
    void GIVEN_a_lease_that_leaves_no_time_to_send_WHEN_the_worker_keeps_cycling_THEN_the_chain_is_still_delivered_in_order() {
        JdbcOutboxStore store = store();
        List<Long> chain = insertChain(HOT, 3);
        RecordingDispatcher broker = new RecordingDispatcher();
        RelayConfig noRoom = RelayConfig.builder().bucketCount(BUCKETS)
                .rowLease(Duration.ofMillis(1001)).deliveryTimeoutMs(1000).build();
        RelayWorker worker = new RelayWorker(store, broker, noRoom, attempts -> Duration.ZERO, TandemMetrics.NOOP,
                Clock.systemUTC(), WORKER, RunClaimIT::allBuckets);
        worker.claimRun(MAX_RUN, Runnable::run);

        for (int cycle = 0; cycle < chain.size(); cycle++) {
            worker.cycle(true);
            worker.flushDone();
            worker.flushFailures();
        }

        assertThat(broker.dispatchedIds()).containsExactlyElementsOf(chain);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE.code()));
    }

    @Test
    void GIVEN_a_batch_whose_first_send_dies_of_a_fatal_error_WHEN_the_worker_goes_on_THEN_the_other_aggregates_are_released_unsent() {
        JdbcOutboxStore store = store();
        insertChain(HOT, 1);
        List<Long> cold = insertChain(COLD, 2);
        LinkageError fatal = new LinkageError("a class of the broker's client failed to load");
        OutboxDispatcher broken = record -> {
            throw fatal;
        };
        RelayWorker worker = runWorker(store, broken, WORKER, Runnable::run);

        assertThatThrownBy(() -> worker.cycle(true)).isSameAs(fatal);
        worker.flushFailures();

        assertThat(worker.inFlight()).isZero();
        assertThat(cold).allSatisfy(id -> {
            assertThat(status(id)).isEqualTo(OutboxStatus.PENDING.code());
            assertThat(attempts(id)).isZero();
        });
    }
}
