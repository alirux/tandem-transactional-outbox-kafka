package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.exception.TandemException;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.RecordingDispatcher;
import java.time.Clock;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** The worker's mark DONE and claim in one transaction. */
class MarkDoneAndClaimIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final String WORKER = "worker-1";
    private static final String HOT = "order-hot";
    private static final Duration LEASE = Duration.ofSeconds(60);
    // Too large for PostgreSQL's interval: the claim statement fails after the mark DONE ran.
    private static final Duration UNREPRESENTABLE_LEASE = Duration.ofMillis(Long.MAX_VALUE);

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);

    private static JdbcOutboxStore store() {
        return new JdbcOutboxStore(DATA_SOURCE, 10);
    }

    private void insert(String aggregateId, long seq) {
        repository.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(seq).payload("{}".getBytes()).build());
    }

    private static Set<Integer> allBuckets() {
        Set<Integer> buckets = new HashSet<>();
        for (int b = 0; b < BUCKETS; b++) {
            buckets.add(b);
        }
        return buckets;
    }

    private static int status(long id) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT status FROM tandem_outbox WHERE id = " + id)) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void GIVEN_an_aggregate_whose_head_was_acked_WHEN_its_mark_done_and_the_next_claim_share_a_transaction_THEN_the_claim_returns_the_next_row() {
        JdbcOutboxStore store = store();
        insert(HOT, 1);
        insert(HOT, 2);
        List<OutboxRecord> head = store.claimBatch(allBuckets(), WORKER, LEASE, 10);
        assertThat(head).extracting(OutboxRecord::seq).containsExactly(1L);

        List<OutboxRecord> next = store.markDoneAndClaim(head, allBuckets(), WORKER, LEASE, 10, 1, 2);

        assertThat(next).extracting(OutboxRecord::seq).containsExactly(2L);
        assertThat(status(head.get(0).id())).isEqualTo(2);
        assertThat(status(next.get(0).id())).isEqualTo(1);
    }

    @Test
    void GIVEN_an_ack_whose_lease_was_reclaimed_WHEN_it_is_marked_done_with_the_next_claim_THEN_the_row_is_not_marked_and_its_successor_stays_behind_it() {
        JdbcOutboxStore store = store();
        insert(HOT, 1);
        insert(HOT, 2);
        List<OutboxRecord> stale = store.claimBatch(allBuckets(), WORKER, LEASE, 10);
        execute("UPDATE tandem_outbox SET status = 0, locked_by = NULL, locked_until = NULL WHERE id = " + stale.get(0).id());
        List<OutboxRecord> reclaimed = store.claimBatch(allBuckets(), "worker-2", LEASE, 10);
        assertThat(reclaimed).extracting(OutboxRecord::id).containsExactly(stale.get(0).id());

        List<OutboxRecord> next = store.markDoneAndClaim(stale, allBuckets(), WORKER, LEASE, 10, 1, 2);

        assertThat(next).isEmpty();
        assertThat(status(stale.get(0).id())).isEqualTo(1);
    }

    @Test
    void GIVEN_a_worker_on_the_database_WHEN_it_cycles_THEN_a_hot_chain_goes_out_one_row_per_cycle_in_order() {
        JdbcOutboxStore store = store();
        int chain = 5;
        for (int seq = 1; seq <= chain; seq++) {
            insert(HOT, seq);
        }
        RecordingDispatcher dispatcher = new RecordingDispatcher().manualCompletion();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).batchSize(10).build();
        RelayWorker worker = new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ofSeconds(1),
                TandemMetrics.NOOP, Clock.systemUTC(), WORKER, MarkDoneAndClaimIT::allBuckets);
        assertThat(worker.cycle(true).claimed()).isEqualTo(1);

        for (int cycle = 1; cycle < chain; cycle++) {
            dispatcher.completeNext();
            RelayWorker.Cycle next = worker.cycle(true);
            assertThat(next.written()).as("cycle %d", cycle).isEqualTo(1);
            assertThat(next.claimed()).as("cycle %d", cycle).isEqualTo(1);
        }
        dispatcher.completeNext();
        assertThat(worker.cycle(true).written()).isEqualTo(1);

        assertThat(dispatcher.dispatched()).extracting(OutboxRecord::seq).containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void GIVEN_a_claim_the_database_rejects_WHEN_it_shares_a_transaction_with_a_mark_done_THEN_the_mark_done_is_rolled_back_too() {
        JdbcOutboxStore store = store();
        insert(HOT, 1);
        insert(HOT, 2);
        List<OutboxRecord> head = store.claimBatch(allBuckets(), WORKER, LEASE, 10);

        assertThatThrownBy(() -> store.markDoneAndClaim(head, allBuckets(), WORKER, UNREPRESENTABLE_LEASE, 10, 1, 2))
                .isInstanceOf(TandemException.class);

        assertThat(status(head.get(0).id())).isEqualTo(1);
        assertThat(store.markDoneAndClaim(head, allBuckets(), WORKER, LEASE, 10, 1, 2))
                .extracting(OutboxRecord::seq).containsExactly(2L);
    }

    @Test
    void GIVEN_a_claim_the_database_keeps_rejecting_WHEN_publishes_of_an_earlier_claim_settle_THEN_the_relay_still_records_them_delivered() {
        // The claim fails inside the transaction that also marks the acked rows DONE, so it takes that write
        // with it: the relay must write the deliveries again on their own, or they would sit IN_FLIGHT until
        // their lease hands them back for a second publish.
        insert("order-1", 1);
        insert("order-2", 1);
        RecordingDispatcher dispatcher = new RecordingDispatcher().manualCompletion();
        WorkerPool pool = WorkerPool.builder(store(), dispatcher,
                RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(1).build()).build();
        pool.start();
        try {
            awaitUpTo(Duration.ofSeconds(5), () -> "both rows dispatched, got " + dispatcher.dispatched().size(),
                    () -> dispatcher.dispatched().size() == 2);
            execute("CREATE FUNCTION reject_claims() RETURNS trigger LANGUAGE plpgsql"
                            + " AS 'BEGIN RAISE EXCEPTION ''simulated claim failure''; END'",
                    "CREATE TRIGGER reject_claims BEFORE UPDATE ON tandem_outbox FOR EACH ROW"
                            + " WHEN (NEW.status = 1) EXECUTE FUNCTION reject_claims()");
            insert("order-3", 1);   // something for every later claim to fail on

            dispatcher.completeNext();
            dispatcher.completeNext();

            awaitUpTo(Duration.ofSeconds(5), () -> "both delivered rows DONE",
                    () -> status(1) == 2 && status(2) == 2);
            assertThat(status(3)).isZero();
        } finally {
            pool.stop();
            execute("DROP TRIGGER IF EXISTS reject_claims ON tandem_outbox", "DROP FUNCTION IF EXISTS reject_claims()");
        }
    }

    private static void awaitUpTo(Duration timeout, Supplier<String> expected, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Timed out after " + timeout + " awaiting " + expected.get());
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting " + expected.get(), e);
            }
        }
    }
}
