package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.AggregateId;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.ReplayCriteria;
import com.codingful.tandem.core.ReplayResult;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * An operator's replay and the relay's claim on the same aggregate at the same time, interleaved on purpose: one of the
 * two runs inside the other's transaction, just before its commit, when its writes are not visible yet.
 */
class ReplayDuringClaimIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final Set<Integer> ALL_BUCKETS =
            IntStream.range(0, BUCKETS).boxed().collect(Collectors.toSet());
    private static final String ORDER = "order-1";
    private static final Duration LEASE = Duration.ofSeconds(60);

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);

    @Test
    void GIVEN_a_delivered_event_whose_successor_is_being_claimed_WHEN_it_is_replayed_THEN_it_is_not_queued_behind_that_successor() {
        insertRows(OutboxStatus.DONE, OutboxStatus.PENDING);
        AtomicReference<CompletableFuture<ReplayResult>> replay = new AtomicReference<>();

        List<OutboxRecord> claimed = claimOn(beforeCommit(() -> replay.set(startedReplay())));

        assertThat(claimed).extracting(OutboxRecord::id).containsExactly(2L);
        assertThat(resultOf(replay).replayed()).isZero();
        assertThat(statuses()).containsExactly(OutboxStatus.DONE, OutboxStatus.IN_FLIGHT);
    }

    @Test
    void GIVEN_a_delivered_event_between_two_that_are_being_claimed_together_WHEN_it_is_replayed_THEN_it_is_not_queued_behind_the_later_one() {
        insertRows(OutboxStatus.PENDING, OutboxStatus.DONE, OutboxStatus.PENDING);
        AtomicReference<CompletableFuture<ReplayResult>> replay = new AtomicReference<>();

        List<OutboxRecord> claimed = claimOn(beforeCommit(() -> replay.set(startedReplay())));

        assertThat(claimed).extracting(OutboxRecord::id).containsExactlyInAnyOrder(1L, 3L);
        assertThat(resultOf(replay).replayed()).isZero();
        assertThat(statuses())
                .containsExactly(OutboxStatus.IN_FLIGHT, OutboxStatus.DONE, OutboxStatus.IN_FLIGHT);
    }

    @Test
    void GIVEN_a_delivered_event_being_replayed_WHEN_the_relay_claims_work_THEN_its_successor_waits_for_it() {
        insertRows(OutboxStatus.DONE, OutboxStatus.PENDING);
        List<OutboxRecord> duringReplay = new ArrayList<>();

        ReplayResult result = replayOn(beforeCommit(() -> duringReplay.addAll(claimOn(DATA_SOURCE))));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(duringReplay).isEmpty();
        assertThat(claimOn(DATA_SOURCE)).extracting(OutboxRecord::id).containsExactly(1L);
    }

    @Test
    void GIVEN_a_delivered_event_between_two_waiting_ones_being_replayed_WHEN_the_relay_claims_work_THEN_none_goes_ahead_of_it() {
        insertRows(OutboxStatus.PENDING, OutboxStatus.DONE, OutboxStatus.PENDING);
        List<OutboxRecord> duringReplay = new ArrayList<>();

        ReplayResult result = replayOn(beforeCommit(() -> duringReplay.addAll(claimOn(DATA_SOURCE))));

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(duringReplay).isEmpty();
        assertThat(statuses()).containsOnly(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_claim_that_began_before_a_replay_ended_WHEN_it_reaches_the_successor_after_it_THEN_it_leaves_the_successor_waiting() {
        insertRows(OutboxStatus.DONE, OutboxStatus.PENDING);
        execute("UPDATE tandem_outbox SET next_attempt_at = now() - interval '1 minute' WHERE id = 2");
        AtomicReference<ReplayResult> replay = new AtomicReference<>();

        List<OutboxRecord> claimed = claimHeldAtTheDueTimeCheckWhile(() -> replay.set(replayOn(DATA_SOURCE)),
                heldClock -> new JdbcOutboxStore(heldClock, 5).claimBatch(ALL_BUCKETS, "worker-1", LEASE, 10));

        assertThat(replay.get().replayed()).isEqualTo(1);
        assertThat(claimed).isEmpty();
        assertThat(statuses()).containsExactly(OutboxStatus.PENDING, OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_claim_during_a_partial_outage_that_began_before_a_replay_ended_WHEN_it_reaches_the_successor_after_it_THEN_it_leaves_the_successor_waiting() {
        insertRows(OutboxStatus.DONE, OutboxStatus.PENDING);
        execute("UPDATE tandem_outbox SET next_attempt_at = now() - interval '1 minute' WHERE id = 2");
        AtomicReference<ReplayResult> replay = new AtomicReference<>();

        List<OutboxRecord> claimed = claimHeldAtTheDueTimeCheckWhile(() -> replay.set(replayOn(DATA_SOURCE)),
                ReplayDuringClaimIT::claimOn);

        assertThat(replay.get().replayed()).isEqualTo(1);
        assertThat(claimed).isEmpty();
        assertThat(statuses()).containsExactly(OutboxStatus.PENDING, OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_successor_that_waits_for_a_later_retry_WHEN_the_event_before_it_is_replayed_THEN_it_keeps_its_retry_time() {
        insertRows(OutboxStatus.DONE, OutboxStatus.PENDING);
        execute("UPDATE tandem_outbox SET attempts = 1, next_attempt_at = TIMESTAMPTZ '2999-01-01 00:00:00+00'"
                + " WHERE id = 2");

        replayOn(DATA_SOURCE);

        assertThat(count("SELECT count(*) FROM tandem_outbox"
                + " WHERE id = 2 AND next_attempt_at = TIMESTAMPTZ '2999-01-01 00:00:00+00'")).isEqualTo(1);
    }

    @Test
    void GIVEN_an_event_in_flight_WHEN_a_later_one_of_its_aggregate_is_replayed_THEN_its_ack_does_not_wait_for_the_replay() {
        insertRows(OutboxStatus.PENDING, OutboxStatus.DONE);
        JdbcOutboxStore store = new JdbcOutboxStore(DATA_SOURCE, 5);
        List<OutboxRecord> inFlight = store.claimBatch(ALL_BUCKETS, "worker-1", LEASE, 10);
        List<OutboxStatus> duringReplay = new ArrayList<>();

        replayOn(beforeCommit(() -> {
            CompletableFuture.runAsync(() -> store.markDoneAndClaim(inFlight, ALL_BUCKETS, "worker-1", LEASE, 10, 1, 0))
                    .orTimeout(10, TimeUnit.SECONDS).join();
            duringReplay.addAll(statuses());
        }));

        assertThat(duringReplay).containsExactly(OutboxStatus.DONE, OutboxStatus.DONE);
    }

    @Test
    void GIVEN_an_event_waiting_before_a_failed_one_WHEN_the_failed_one_is_replayed_THEN_the_relay_can_still_claim_the_waiting_one() {
        insertRows(OutboxStatus.PENDING, OutboxStatus.FAILED);
        List<OutboxRecord> duringReplay = new ArrayList<>();

        ReplayResult result = replayOn(beforeCommit(() -> duringReplay.addAll(claimOn(DATA_SOURCE))),
                OutboxStatus.FAILED);

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(duringReplay).extracting(OutboxRecord::id).containsExactly(1L);
    }

    private void insertRows(OutboxStatus... statuses) {
        for (int i = 0; i < statuses.length; i++) {
            repository.insert(OutboxMessage.builder().aggregateId(ORDER).aggregateType("Order").seq(i + 1)
                    .payload("{}".getBytes()).build());
            execute("UPDATE tandem_outbox SET status = " + statuses[i].code() + " WHERE id = " + (i + 1));
        }
    }

    /** The worker's claim while some rows are put off, which tells them apart from the others. */
    private static List<OutboxRecord> claimOn(DataSource dataSource) {
        return new JdbcOutboxStore(dataSource, 5)
                .markDoneAndClaim(List.of(), ALL_BUCKETS, "worker-1", LEASE, 10, 16, 0);
    }

    /**
     * What {@code claim} takes when {@code meanwhile} runs between the moment it reads the outbox and the moment it locks
     * the rows it found: its {@code now()} waits for an advisory lock the test holds until then.
     */
    private static List<OutboxRecord> claimHeldAtTheDueTimeCheckWhile(Runnable meanwhile,
            Function<DataSource, List<OutboxRecord>> claim) {
        execute("CREATE SCHEMA IF NOT EXISTS held_clock",
                "CREATE OR REPLACE FUNCTION held_clock.now() RETURNS timestamptz LANGUAGE plpgsql VOLATILE AS"
                        + " 'BEGIN PERFORM pg_advisory_xact_lock_shared(4711); RETURN pg_catalog.now(); END'");
        DataSource heldClock = dataSourceWith("currentSchema=held_clock,pg_catalog,public");
        try (Connection holder = DATA_SOURCE.getConnection(); Statement lock = holder.createStatement()) {
            lock.execute("SELECT pg_advisory_lock(4711)");
            CompletableFuture<List<OutboxRecord>> claimed = untilDoneOrWaiting(
                    CompletableFuture.supplyAsync(() -> claim.apply(heldClock)));
            assertThat(claimed).isNotDone();
            meanwhile.run();
            lock.execute("SELECT pg_advisory_unlock(4711)");
            return claimed.orTimeout(10, TimeUnit.SECONDS).join();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ReplayResult replayOn(DataSource dataSource) {
        return replayOn(dataSource, OutboxStatus.DONE);
    }

    private static ReplayResult replayOn(DataSource dataSource, OutboxStatus status) {
        return new JdbcReplayService(dataSource).replay(ReplayCriteria.builder()
                .aggregateId(AggregateId.of(ORDER)).statuses(Set.of(status)).build());
    }

    /** A replay on another connection, returned once it has either finished or stopped to wait for a lock. */
    private static CompletableFuture<ReplayResult> startedReplay() {
        return untilDoneOrWaiting(CompletableFuture.supplyAsync(() -> replayOn(DATA_SOURCE)));
    }

    private static <T> CompletableFuture<T> untilDoneOrWaiting(CompletableFuture<T> operation) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            while (!operation.isDone() && !blockedOnALock()) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("the operation neither finished nor waited");
                }
                Thread.sleep(10);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        return operation;
    }

    private static ReplayResult resultOf(AtomicReference<CompletableFuture<ReplayResult>> replay) {
        return replay.get().orTimeout(10, TimeUnit.SECONDS).join();
    }

    /** The test database, on connections that commit explicitly and run {@code action} just before they do. */
    private static DataSource beforeCommit(Runnable action) {
        return proxy(DataSource.class, DATA_SOURCE, (method, result) -> {
            if (!method.equals("getConnection")) {
                return result;
            }
            Connection real = (Connection) result;
            real.setAutoCommit(false);
            return proxy(Connection.class, real, (called, value) -> value, called -> {
                if (called.equals("commit")) {
                    action.run();
                }
            });
        }, called -> { });
    }

    @FunctionalInterface
    private interface After {
        Object apply(String method, Object result) throws SQLException;
    }

    private static <T> T proxy(Class<T> type, T real, After after, Consumer<String> before) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (self, method, args) -> {
            before.accept(method.getName());
            try {
                return after.apply(method.getName(), method.invoke(real, args));
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
    }

    private static List<OutboxStatus> statuses() {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT status FROM tandem_outbox ORDER BY id")) {
            List<OutboxStatus> statuses = new ArrayList<>();
            while (rs.next()) {
                statuses.add(OutboxStatus.fromCode(rs.getInt(1)));
            }
            return statuses;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int count(String sql) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
