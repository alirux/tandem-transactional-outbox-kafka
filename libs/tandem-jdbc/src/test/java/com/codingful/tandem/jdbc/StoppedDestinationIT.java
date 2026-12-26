package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.core.port.StoppedDestination;
import com.codingful.tandem.core.port.TandemMetrics;
import com.codingful.tandem.test.RecordingMetrics;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * A destination that stops answering must not hold the others (LLD-jdbc §3.4): a slow send gives its slot back, within
 * a ceiling, and a row for a stopped destination is put off unsent. Neither may change the order, count an attempt
 * that was not made, or touch a row another worker has taken over.
 */
class StoppedDestinationIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final int MAX_RUN = 16;
    private static final String WORKER = "worker-1";
    private static final String STOPPED = "order-on-a-stopped-destination";
    private static final String HEALTHY = "order-on-a-healthy-destination";
    private static final Set<Integer> ALL_BUCKETS = IntStream.range(0, BUCKETS).boxed().collect(Collectors.toSet());
    private static final Duration LONGER_THAN_A_SECOND = Duration.ofMillis(1_001);

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);
    private final JdbcOutboxStore store = new JdbcOutboxStore(DATA_SOURCE, 10);
    private final AtomicLong nanos = new AtomicLong();
    private final Broker broker = new Broker();
    private Set<Integer> buckets = ALL_BUCKETS;   // those the worker may claim from

    /**
     * Holds every send until the test settles it, and says which destinations have stopped, and since when. An aggregate
     * has a destination of its own, or the one its id names before a slash.
     */
    private static class Broker implements OutboxDispatcher {
        final List<Long> sent = new ArrayList<>();
        final Map<Long, CompletableFuture<Void>> waiting = new LinkedHashMap<>();
        final Map<String, Duration> stopped = new LinkedHashMap<>();
        /** Those to try again although nothing has answered yet: the last attempt failed. */
        final Set<String> failing = new HashSet<>();
        final List<String> askedAbout = new ArrayList<>();

        @Override
        public CompletableFuture<Void> dispatch(OutboxRecord record) {
            sent.add(record.id());
            CompletableFuture<Void> outcome = new CompletableFuture<>();
            waiting.put(record.id(), outcome);
            return outcome;
        }

        @Override
        public Optional<StoppedDestination> stopped(OutboxRecord record) {
            String destination = record.aggregateId().value().split("/")[0];
            return Optional.ofNullable(stopped.get(destination)).map(since -> StoppedDestination.of(destination, since));
        }

        @Override
        public boolean isStopped(String destination) {
            askedAbout.add(destination);
            return stopped.containsKey(destination) || failing.contains(destination);
        }

        void failsItsProbe(String destination) {
            stopped.remove(destination);
            failing.add(destination);
        }

        void answersAgain(String destination) {
            stopped.remove(destination);
            failing.remove(destination);
        }

        void acknowledge(long id) {
            waiting.remove(id).complete(null);
        }

        void fail(long id) {
            waiting.remove(id).completeExceptionally(new OutboxDispatchException("not delivered in time", true));
        }
    }

    private RelayWorker worker(JdbcOutboxStore store, OutboxDispatcher dispatcher, RelayConfig cfg, Executor sender) {
        RelayWorker worker = new RelayWorker(store, dispatcher, cfg, attempts -> Duration.ZERO, TandemMetrics.NOOP,
                Clock.systemUTC(), WORKER, () -> buckets, nanos::get);
        worker.claimRun(MAX_RUN, sender);
        return worker;
    }

    private RelayWorker worker(int batchSize) {
        return worker(store, broker, RelayConfig.builder().bucketCount(BUCKETS).batchSize(batchSize).build(),
                Runnable::run);
    }

    private static int cycle(RelayWorker worker) {
        int claimed = worker.cycle(true).claimed();
        worker.flushFailures();
        return claimed;
    }

    private void pass(Duration time) {
        nanos.addAndGet(time.toNanos());
    }

    private List<Long> insertChain(String aggregateId, int rows) {
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            repository.insert(OutboxMessage.builder().aggregateId(aggregateId).aggregateType("Order").unsequenced()
                    .payload("{}".getBytes(StandardCharsets.UTF_8)).build());
            ids.add(queryLong("SELECT max(id) FROM tandem_outbox"));
        }
        return ids;
    }

    private static long queryLong(String sql) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static OutboxStatus status(long id) {
        return OutboxStatus.fromCode((int) queryLong("SELECT status FROM tandem_outbox WHERE id = " + id));
    }

    private static void assertUntouchedAndPending(long id) {
        assertThat(status(id)).isEqualTo(OutboxStatus.PENDING);
        assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE attempts = 0 AND last_error IS NULL"
                + " AND next_attempt_at IS NULL AND locked_by IS NULL AND locked_until IS NULL AND id = " + id)).isOne();
    }

    /** Free to be claimed at once, although it was put off: no attempt was counted, and no other row put off is due before it. */
    private static void assertWoken(long id) {
        assertThat(status(id)).isEqualTo(OutboxStatus.PENDING);
        assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE attempts = 0 AND last_error IS NULL"
                + " AND next_attempt_at < now() - interval '23 hours' AND locked_by IS NULL AND locked_until IS NULL"
                + " AND id = " + id)).isOne();
    }

    private static long dueInMillis(long id) {
        return queryLong("SELECT extract(epoch FROM next_attempt_at - now()) * 1000 FROM tandem_outbox WHERE id = " + id);
    }

    private static void becomesDue(long id) {
        execute("UPDATE tandem_outbox SET next_attempt_at = now() WHERE id = " + id);
    }

    // --- a slow send gives its slot back ---

    @Test
    void GIVEN_every_slot_taken_by_sends_without_an_answer_WHEN_a_second_has_passed_THEN_other_aggregates_go_out() {
        insertChain("order-1", 1);
        insertChain("order-2", 1);
        List<Long> next = insertChain(HEALTHY, 1);
        RelayWorker worker = worker(2);
        assertThat(cycle(worker)).isEqualTo(2);

        pass(Duration.ofSeconds(1));
        assertThat(cycle(worker)).isZero();

        pass(Duration.ofMillis(1));
        assertThat(cycle(worker)).isEqualTo(1);
        assertThat(broker.sent).endsWith(next.get(0));
        assertThat(worker.inFlight()).isEqualTo(3);
    }

    @Test
    void GIVEN_no_send_is_ever_answered_WHEN_the_relay_keeps_claiming_THEN_it_stops_at_five_batches_in_flight() {
        int batch = 2;
        List<Long> heads = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            heads.addAll(insertChain("order-" + i, 1));
        }
        RelayWorker worker = worker(batch);
        for (int i = 0; i < 8; i++) {
            cycle(worker);
            pass(LONGER_THAN_A_SECOND);
        }
        assertThat(broker.sent).containsExactlyElementsOf(heads.subList(0, 5 * batch));

        broker.acknowledge(heads.get(0));
        assertThat(cycle(worker)).isEqualTo(1);
        assertThat(status(heads.get(0))).isEqualTo(OutboxStatus.DONE);
        assertThat(worker.inFlight()).isEqualTo(5 * batch);
    }

    @Test
    void GIVEN_a_run_whose_second_row_gets_no_answer_WHEN_a_second_has_passed_THEN_only_that_row_stays_in_flight_and_the_order_holds() {
        List<Long> chain = insertChain(STOPPED, 4);
        RelayWorker worker = worker(100);
        assertThat(cycle(worker)).isEqualTo(4);
        broker.acknowledge(chain.get(0));
        assertThat(cycle(worker)).isZero();
        assertThat(status(chain.get(0))).as("The run is still within its second").isEqualTo(OutboxStatus.IN_FLIGHT);

        pass(LONGER_THAN_A_SECOND);
        cycle(worker);

        assertThat(status(chain.get(0))).isEqualTo(OutboxStatus.DONE);
        assertThat(status(chain.get(1))).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertUntouchedAndPending(chain.get(2));
        assertUntouchedAndPending(chain.get(3));
        assertThat(worker.inFlight()).isEqualTo(1);
        assertThat(cycle(worker)).as("Nothing passes the row without an answer").isZero();

        broker.acknowledge(chain.get(1));
        assertThat(worker.inFlight()).isZero();
        assertThat(cycle(worker)).isEqualTo(2);
        broker.acknowledge(chain.get(2));
        broker.acknowledge(chain.get(3));
        cycle(worker);
        assertThat(broker.sent).containsExactlyElementsOf(chain);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE));
    }

    @Test
    void GIVEN_a_slow_row_that_finally_fails_WHEN_the_failure_is_recorded_THEN_it_counts_one_attempt_and_goes_out_again_before_its_successor() {
        List<Long> chain = insertChain(STOPPED, 2);
        RelayWorker worker = worker(100);
        cycle(worker);
        pass(LONGER_THAN_A_SECOND);
        cycle(worker);

        broker.fail(chain.get(0));
        worker.flushFailures();

        assertThat(worker.inFlight()).isZero();
        assertThat(queryLong("SELECT attempts FROM tandem_outbox WHERE id = " + chain.get(0))).isEqualTo(1);
        assertUntouchedAndPending(chain.get(1));
        cycle(worker);
        broker.acknowledge(chain.get(0));
        assertThat(broker.sent).containsExactly(chain.get(0), chain.get(0), chain.get(1));
    }

    @Test
    void GIVEN_a_run_whose_next_row_waits_for_a_busy_sender_WHEN_a_second_has_passed_THEN_the_run_ends_and_the_sender_sends_nothing_of_it() {
        List<Long> chain = insertChain(STOPPED, 3);
        Deque<Runnable> busySender = new ArrayDeque<>();
        RelayWorker worker = worker(store, broker, RelayConfig.builder().bucketCount(BUCKETS).build(), busySender::add);
        cycle(worker);
        broker.acknowledge(chain.get(0));

        pass(LONGER_THAN_A_SECOND);
        worker.cycle(false);
        worker.flushFailures();

        assertThat(status(chain.get(0))).isEqualTo(OutboxStatus.DONE);
        assertThat(worker.inFlight()).isZero();
        assertThat(cycle(worker)).isEqualTo(2);
        busySender.remove().run();
        assertThat(broker.sent).as("Sent once, by the claim that holds it now")
                .containsExactly(chain.get(0), chain.get(1));
    }

    // --- a row for a stopped destination is put off ---

    @Test
    void GIVEN_a_destination_that_has_stopped_WHEN_the_relay_claims_its_rows_THEN_the_head_waits_unsent_and_the_others_go_out() {
        List<Long> stopped = insertChain(STOPPED, 3);
        List<Long> healthy = insertChain(HEALTHY, 1);
        broker.stopped.put(STOPPED, Duration.ofSeconds(40));
        RelayWorker worker = worker(100);

        assertThat(cycle(worker)).isEqualTo(4);

        assertThat(broker.sent).containsExactlyElementsOf(healthy);
        assertThat(worker.inFlight()).isEqualTo(1);
        assertThat(dueInMillis(stopped.get(0))).isBetween(15_000L, 40_000L);
        assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE status = 0 AND attempts = 0 AND last_error IS NULL"
                + " AND locked_by IS NULL AND locked_until IS NULL AND id = " + stopped.get(0))).isOne();
        assertUntouchedAndPending(stopped.get(1));
        assertUntouchedAndPending(stopped.get(2));
        assertThat(cycle(worker)).as("The rows behind it wait for it").isZero();
    }

    @Test
    void GIVEN_a_row_put_off_WHEN_its_destination_answers_again_THEN_the_chain_is_delivered_in_order() {
        List<Long> chain = insertChain(STOPPED, 3);
        broker.stopped.put(STOPPED, Duration.ofSeconds(40));
        RelayWorker worker = worker(100);
        cycle(worker);
        broker.stopped.clear();
        becomesDue(chain.get(0));

        assertThat(cycle(worker)).as("The row put off goes alone").isOne();
        broker.acknowledge(chain.get(0));
        assertThat(cycle(worker)).as("Then the rows behind it, as a run").isEqualTo(2);
        broker.acknowledge(chain.get(1));
        broker.acknowledge(chain.get(2));
        cycle(worker);

        assertThat(broker.sent).containsExactlyElementsOf(chain);
        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.DONE));
    }

    @Test
    void GIVEN_a_retried_row_WHEN_it_is_put_off_THEN_its_attempts_and_its_last_error_stay_as_they_were() {
        long row = insertChain(STOPPED, 1).get(0);
        execute("UPDATE tandem_outbox SET attempts = 4, last_error = 'not delivered in time' WHERE id = " + row);
        broker.stopped.put(STOPPED, Duration.ofSeconds(40));

        cycle(worker(100));

        assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE status = 0 AND attempts = 4"
                + " AND last_error = 'not delivered in time' AND id = " + row)).isOne();
    }

    @Test
    void GIVEN_a_row_another_worker_took_over_WHEN_the_old_worker_puts_it_off_THEN_nothing_changes() {
        List<Long> chain = insertChain(STOPPED, 2);
        broker.stopped.put(STOPPED, Duration.ofSeconds(40));
        RelayWorker stalled = worker(100);
        stalled.cycle(true);   // the rows are to be put off, not written yet
        execute("UPDATE tandem_outbox SET locked_until = now() - interval '1 second'");
        assertThat(store.reclaimExpiredLeases()).isEqualTo(2);
        assertThat(store.claimRuns(ALL_BUCKETS, "worker-2", Duration.ofMinutes(1), 100, MAX_RUN)).hasSize(2);

        stalled.flushFailures();

        assertThat(chain).allSatisfy(id -> assertThat(status(id)).isEqualTo(OutboxStatus.IN_FLIGHT));
        assertThat(queryLong("SELECT count(*) FROM tandem_outbox WHERE locked_by = 'worker-2'")).isEqualTo(2);
    }

    // --- the rows put off go out as soon as a destination answers again ---

    @Test
    void GIVEN_rows_put_off_WHEN_their_destination_answers_again_THEN_they_go_out_at_once_and_in_order() {
        List<Long> chain = insertChain(STOPPED, 3);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);

        broker.answersAgain(STOPPED);
        assertThat(worker.flushFailures()).as("Work was freed, so the next claim is due").isEqualTo(1);

        assertWoken(chain.get(0));
        assertThat(cycle(worker)).isOne();
        broker.acknowledge(chain.get(0));
        assertThat(cycle(worker)).isEqualTo(2);
        broker.acknowledge(chain.get(1));
        broker.acknowledge(chain.get(2));
        assertThat(broker.sent).containsExactlyElementsOf(chain);
    }

    @Test
    void GIVEN_a_row_judged_just_before_the_recovery_WHEN_it_is_written_after_it_THEN_it_does_not_wait_either() {
        long row = insertChain(STOPPED, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        worker.cycle(true);

        broker.answersAgain(STOPPED);
        worker.flushFailures();

        assertWoken(row);
    }

    @Test
    void GIVEN_a_row_waiting_for_its_retry_WHEN_a_destination_answers_again_THEN_it_keeps_its_delay_but_a_failed_row_put_off_does_not() {
        long retried = insertChain(HEALTHY, 1).get(0);
        execute("UPDATE tandem_outbox SET attempts = 4, next_attempt_at = now() + interval '1 hour'");
        long putOff = insertChain(STOPPED, 1).get(0);
        execute("UPDATE tandem_outbox SET attempts = 2 WHERE id = " + putOff);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);
        assertThat(dueInMillis(putOff)).isPositive();

        broker.answersAgain(STOPPED);
        worker.flushFailures();

        assertThat(dueInMillis(retried)).isGreaterThan(3_000_000L);
        assertThat(cycle(worker)).isEqualTo(1);
        assertThat(broker.sent).containsExactly(putOff);
        assertThat(queryLong("SELECT attempts FROM tandem_outbox WHERE id = " + putOff)).isEqualTo(2);
    }

    @Test
    void GIVEN_two_stopped_destinations_WHEN_only_one_answers_again_THEN_the_rows_of_the_other_are_not_touched() {
        String stillStopped = "order-on-another-stopped-destination";
        List<Long> back = insertChain(STOPPED, 1);
        long waiting = insertChain(stillStopped, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        broker.stopped.put(stillStopped, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);
        String asPutOff = stateOf(waiting);

        broker.answersAgain(STOPPED);
        assertThat(worker.flushFailures()).isEqualTo(1);
        assertThat(cycle(worker)).isEqualTo(1);

        assertThat(broker.sent).containsExactlyElementsOf(back);
        assertThat(stateOf(waiting)).isEqualTo(asPutOff);
    }

    @Test
    void GIVEN_rows_put_off_WHEN_the_probe_of_their_destination_fails_THEN_they_keep_waiting_until_one_is_acknowledged() {
        long waiting = insertChain(STOPPED, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);

        broker.failsItsProbe(STOPPED);
        assertThat(worker.flushFailures()).isZero();
        assertThat(dueInMillis(waiting)).isPositive();

        broker.answersAgain(STOPPED);
        assertThat(worker.flushFailures()).isEqualTo(1);
        assertWoken(waiting);
    }

    /** One waiting row per aggregate, all on {@link #STOPPED}, already put off by the worker. */
    private RelayWorker workerThatPutOff(int aggregates) {
        execute("INSERT INTO tandem_outbox (aggregate_id, aggregate_type, bucket, seq, payload)"
                + " SELECT '" + STOPPED + "/' || n, 'Order', n % " + BUCKETS + ", 1, '{}'"
                + " FROM generate_series(1, " + aggregates + ") n");
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(aggregates);
        assertThat(cycle(worker)).isEqualTo(aggregates);
        assertThat(stillWaiting()).isEqualTo(aggregates);
        return worker;
    }

    private static long stillWaiting() {
        return queryLong("SELECT count(*) FROM tandem_outbox WHERE next_attempt_at > now()");
    }

    @Test
    void GIVEN_thousands_of_rows_put_off_WHEN_their_destination_answers_again_THEN_they_are_freed_in_chunks_the_soonest_due_first() {
        RelayWorker worker = workerThatPutOff(4_500);
        String firstChunk = "SELECT count(*) FROM tandem_outbox WHERE next_attempt_at > now() AND next_attempt_at <= to_timestamp("
                + queryLong("SELECT extract(epoch FROM next_attempt_at) * 1000000 FROM tandem_outbox"
                        + " ORDER BY next_attempt_at OFFSET 1999 LIMIT 1") + " / 1000000.0)";
        assertThat(queryLong(firstChunk)).isGreaterThanOrEqualTo(1_990);
        broker.answersAgain(STOPPED);

        assertThat(worker.flushFailures()).isEqualTo(2_000);
        assertThat(stillWaiting()).isEqualTo(2_500);
        assertThat(queryLong(firstChunk)).isLessThanOrEqualTo(10);

        assertThat(worker.flushFailures()).isEqualTo(2_000);
        assertThat(worker.flushFailures()).isEqualTo(500);
        assertThat(stillWaiting()).isZero();
        assertThat(worker.flushFailures()).as("Nothing is left").isZero();
    }

    @Test
    void GIVEN_a_long_wake_under_way_WHEN_the_destination_goes_silent_again_THEN_the_rest_of_its_rows_wait_for_the_next_answer() {
        RelayWorker worker = workerThatPutOff(4_500);
        broker.answersAgain(STOPPED);
        worker.flushFailures();

        broker.stopped.put(STOPPED, Duration.ofSeconds(1));
        assertThat(worker.flushFailures()).isZero();
        assertThat(stillWaiting()).isEqualTo(2_500);

        broker.answersAgain(STOPPED);
        assertThat(worker.flushFailures()).isEqualTo(2_000);
        assertThat(worker.flushFailures()).isEqualTo(500);
        assertThat(stillWaiting()).isZero();
    }

    private static String stateOf(long id) {
        try (Connection c = DATA_SOURCE.getConnection(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT concat_ws(',', status, attempts, next_attempt_at, locked_by,"
                     + " locked_until, last_error) FROM tandem_outbox WHERE id = " + id)) {
            rs.next();
            return rs.getString(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void GIVEN_a_destination_that_comes_and_goes_WHEN_its_rows_are_woken_THEN_they_go_ahead_of_the_other_rows_put_off_but_not_of_new_events() {
        List<Long> stillStopped = insertChain("silent/1", 1);
        List<Long> back = insertChain(STOPPED + "/1", 1);
        broker.stopped.put("silent", Duration.ofMinutes(1));
        broker.stopped.put(STOPPED, Duration.ofMinutes(1));
        RelayWorker worker = worker(10);
        cycle(worker);
        execute("UPDATE tandem_outbox SET next_attempt_at = now() - interval '10 minutes' WHERE id = " + stillStopped.get(0));
        broker.answersAgain(STOPPED);
        worker.flushFailures();
        List<Long> fresh = insertChain(HEALTHY, 1);

        assertThat(claimOne(0)).isEqualTo(fresh.get(0));
        assertThat(claimOne(1)).isEqualTo(back.get(0));
        assertThat(claimOne(1)).isEqualTo(stillStopped.get(0));
    }

    private long claimOne(int putOffShare) {
        return store.claimRuns(ALL_BUCKETS, "worker-2", Duration.ofMinutes(1), 1, 1, putOffShare).get(0).id();
    }

    @Test
    void GIVEN_rows_put_off_that_have_moved_on_since_WHEN_their_destination_answers_again_THEN_only_the_one_still_waiting_is_woken() {
        long claimed = insertChain(STOPPED + "/claimed", 1).get(0);
        long retried = insertChain(STOPPED + "/retried", 1).get(0);
        long putOffElsewhere = insertChain(STOPPED + "/put-off-by-another-worker", 1).get(0);
        long discarded = insertChain(STOPPED + "/discarded", 1).get(0);
        long replayed = insertChain(STOPPED + "/replayed", 1).get(0);
        long stillWaiting = insertChain(STOPPED + "/still-waiting", 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        assertThat(cycle(worker)).isEqualTo(6);

        List.of(claimed, retried, putOffElsewhere).forEach(StoppedDestinationIT::becomesDue);
        Map<Long, OutboxRecord> byAnother = store.claimRuns(ALL_BUCKETS, "worker-2", Duration.ofMinutes(1), 100, MAX_RUN)
                .stream().collect(Collectors.toMap(OutboxRecord::id, row -> row));
        assertThat(byAnother).containsOnlyKeys(claimed, retried, putOffElsewhere);
        store.markForRetry(byAnother.get(retried), "not delivered in time", Duration.ofHours(1));
        store.putOff(List.of(new JdbcOutboxStore.PutOff(byAnother.get(putOffElsewhere), Duration.ofHours(1), STOPPED)));
        execute("UPDATE tandem_outbox SET status = " + OutboxStatus.DISCARDED.code() + " WHERE id = " + discarded);
        execute("UPDATE tandem_outbox SET next_attempt_at = NULL, replays = 1 WHERE id = " + replayed);
        List<Long> movedOn = List.of(claimed, retried, putOffElsewhere, discarded, replayed);
        List<String> before = movedOn.stream().map(StoppedDestinationIT::stateOf).toList();

        broker.answersAgain(STOPPED);
        worker.flushFailures();

        assertThat(movedOn.stream().map(StoppedDestinationIT::stateOf)).containsExactlyElementsOf(before);
        assertWoken(stillWaiting);
    }

    @Test
    void GIVEN_a_row_put_off_that_another_transaction_holds_WHEN_its_destination_answers_again_THEN_it_keeps_its_delay_and_blocks_nothing()
            throws SQLException {
        long held = insertChain(STOPPED + "/held", 1).get(0);
        long free = insertChain(STOPPED + "/free", 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);
        broker.answersAgain(STOPPED);

        try (Connection other = DATA_SOURCE.getConnection(); Statement s = other.createStatement()) {
            other.setAutoCommit(false);
            s.execute("SELECT id FROM tandem_outbox WHERE id = " + held + " FOR UPDATE");
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> worker.flushFailures());
            other.rollback();
        }

        assertWoken(free);
        assertThat(dueInMillis(held)).isPositive();
        assertThat(worker.flushFailures()).as("It is not tried again").isZero();
    }

    @Test
    void GIVEN_a_destination_that_answers_again_WHEN_the_database_refuses_the_wake_once_THEN_the_next_cycle_wakes_the_rows() {
        long row = insertChain(STOPPED, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);
        broker.answersAgain(STOPPED);

        execute("ALTER TABLE tandem_outbox RENAME TO briefly_unreachable");
        try {
            assertThatThrownBy(worker::flushFailures).isInstanceOf(RuntimeException.class);
        } finally {
            execute("ALTER TABLE briefly_unreachable RENAME TO tandem_outbox");
        }
        assertThat(dueInMillis(row)).isPositive();

        assertThat(worker.flushFailures()).isEqualTo(1);
        assertWoken(row);
    }

    @Test
    void GIVEN_a_row_whose_delay_has_passed_WHEN_nothing_more_is_put_off_THEN_the_worker_no_longer_asks_about_its_destination() {
        insertChain(STOPPED, 1);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);
        assertThat(broker.askedAbout).containsExactly(STOPPED);

        pass(Duration.ofMinutes(5));
        worker.flushFailures();

        assertThat(broker.askedAbout).hasSize(1);
    }

    @Test
    void GIVEN_a_paused_relay_WHEN_the_destination_answers_again_meanwhile_THEN_the_rows_put_off_go_out_once_it_resumes() {
        List<Long> chain = insertChain(STOPPED, 2);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        cycle(worker);

        buckets = Set.of();
        broker.answersAgain(STOPPED);
        cycle(worker);
        assertThat(cycle(worker)).isZero();
        assertThat(broker.sent).isEmpty();

        buckets = ALL_BUCKETS;
        assertThat(cycle(worker)).isOne();
        assertThat(broker.sent).containsExactly(chain.get(0));
    }

    @Test
    void GIVEN_a_relay_that_is_stopping_WHEN_a_destination_answers_again_THEN_the_rows_put_off_are_written_and_none_is_woken() {
        long row = insertChain(STOPPED, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofMinutes(5));
        RelayWorker worker = worker(100);
        worker.cycle(true);
        broker.answersAgain(STOPPED);

        worker.stopSending(Duration.ZERO);
        worker.flushFailures();

        assertThat(status(row)).isEqualTo(OutboxStatus.PENDING);
        assertThat(dueInMillis(row)).isPositive();
        assertThat(broker.askedAbout).isEmpty();
    }

    @Test
    void GIVEN_a_dispatcher_that_fails_to_say_whether_one_destination_is_still_stopped_WHEN_the_relay_keeps_asking_THEN_it_does_so_once_a_second_and_the_others_are_woken() {
        long unknown = insertChain(STOPPED, 1).get(0);
        long back = insertChain(HEALTHY, 1).get(0);
        AtomicBoolean broken = new AtomicBoolean(true);
        Broker cannotTell = new Broker() {
            @Override
            public boolean isStopped(String destination) {
                boolean stopped = super.isStopped(destination);
                if (broken.get() && destination.equals(STOPPED)) {
                    throw new IllegalStateException("not known");
                }
                return stopped;
            }
        };
        cannotTell.stopped.put(STOPPED, Duration.ofMinutes(5));
        cannotTell.stopped.put(HEALTHY, Duration.ofMinutes(5));
        RelayWorker worker = worker(store, cannotTell, RelayConfig.builder().bucketCount(BUCKETS).build(), Runnable::run);
        worker.cycle(true);
        cannotTell.stopped.clear();

        List<String> warnings = new ArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord line) {
                if (line.getLevel() == Level.WARNING) {
                    warnings.add(line.getMessage());
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger workerLog = Logger.getLogger(RelayWorker.class.getName());
        workerLog.addHandler(capture);
        try {
            for (int i = 0; i < 5; i++) {
                worker.flushFailures();
            }
        } finally {
            workerLog.removeHandler(capture);
        }
        assertThat(warnings).singleElement().asString()
                .contains("workerId:" + WORKER, "destination:" + STOPPED);
        assertWoken(back);
        assertThat(dueInMillis(unknown)).isPositive();
        assertThat(cannotTell.askedAbout).containsExactly(STOPPED, HEALTHY);

        pass(Duration.ofSeconds(1));
        worker.flushFailures();
        worker.flushFailures();
        assertThat(cannotTell.askedAbout).containsExactly(STOPPED, HEALTHY, STOPPED);

        broken.set(false);
        pass(Duration.ofSeconds(1));
        assertThat(worker.flushFailures()).isEqualTo(1);
        assertWoken(unknown);
    }

    @Test
    void GIVEN_a_lease_with_no_time_left_to_send_WHEN_the_first_aggregate_is_put_off_THEN_the_next_one_still_goes_out() {
        insertChain(STOPPED, 1);
        List<Long> healthy = insertChain(HEALTHY, 1);
        List<Long> last = insertChain("order-behind-both", 1);
        Broker slowToAnswer = new Broker() {
            @Override
            public Optional<StoppedDestination> stopped(OutboxRecord record) {
                pass(LONGER_THAN_A_SECOND);   // past the budget from the first row on
                return super.stopped(record);
            }
        };
        slowToAnswer.stopped.put(STOPPED, Duration.ofSeconds(40));
        RelayWorker worker = worker(store, slowToAnswer, RelayConfig.builder().bucketCount(BUCKETS)
                .rowLease(Duration.ofMillis(1_100)).deliveryTimeoutMs(1_000).build(), Runnable::run);

        cycle(worker);

        assertThat(slowToAnswer.sent).containsExactlyElementsOf(healthy);
        assertUntouchedAndPending(last.get(0));
    }

    @Test
    void GIVEN_rows_put_off_WHEN_the_database_refuses_the_write_once_THEN_the_next_cycle_writes_it() {
        long row = insertChain(STOPPED, 1).get(0);
        broker.stopped.put(STOPPED, Duration.ofSeconds(40));
        RelayWorker worker = worker(100);
        worker.cycle(true);

        execute("ALTER TABLE tandem_outbox RENAME TO briefly_unreachable");
        try {
            assertThatThrownBy(worker::flushFailures).isInstanceOf(RuntimeException.class);
        } finally {
            execute("ALTER TABLE briefly_unreachable RENAME TO tandem_outbox");
        }
        assertThat(status(row)).isEqualTo(OutboxStatus.IN_FLIGHT);
        assertThat(worker.flushFailures()).isEqualTo(1);

        assertThat(status(row)).isEqualTo(OutboxStatus.PENDING);
        assertThat(dueInMillis(row)).isPositive();
        assertThat(worker.flushFailures()).isZero();
    }

    @Test
    void GIVEN_a_dispatcher_that_fails_to_say_whether_a_destination_has_stopped_WHEN_the_relay_asks_THEN_the_rows_are_sent() {
        List<Long> noAnswer = insertChain("order-1", 1);
        List<Long> failure = insertChain("order-2", 1);
        Broker broken = new Broker() {
            @Override
            public Optional<StoppedDestination> stopped(OutboxRecord record) {
                if (record.id() == noAnswer.get(0)) {
                    return null;
                }
                throw new IllegalStateException("not known");
            }
        };

        cycle(worker(store, broken, RelayConfig.builder().bucketCount(BUCKETS).build(), Runnable::run));

        assertThat(broken.sent).containsExactly(noAnswer.get(0), failure.get(0));
    }

    @Test
    void GIVEN_a_dispatcher_that_dies_of_an_error_when_asked_WHEN_the_worker_goes_on_THEN_every_row_not_sent_is_released() {
        long first = insertChain("order-1", 1).get(0);
        List<Long> chain = insertChain("order-2", 2);
        LinkageError fatal = new LinkageError("a class of the broker's client failed to load");
        Broker broken = new Broker() {
            @Override
            public Optional<StoppedDestination> stopped(OutboxRecord record) {
                if (record.id() == first) {
                    return Optional.empty();
                }
                throw fatal;
            }
        };
        RelayWorker worker = worker(store, broken, RelayConfig.builder().bucketCount(BUCKETS).build(), Runnable::run);

        assertThatThrownBy(() -> worker.cycle(true)).isSameAs(fatal);
        worker.flushFailures();

        assertThat(worker.inFlight()).isEqualTo(1);
        assertThat(status(first)).isEqualTo(OutboxStatus.IN_FLIGHT);
        chain.forEach(StoppedDestinationIT::assertUntouchedAndPending);
    }

    @Test
    void GIVEN_two_workers_holding_rows_back_for_the_same_destinations_WHEN_the_relay_reports_THEN_each_counts_once_until_it_answers()
            throws InterruptedException {
        for (int i = 0; i < 16; i++) {
            insertChain("first/" + i, 1);
            insertChain("second/" + i, 1);
            insertChain("healthy/" + i, 1);
        }
        Set<String> stopped = ConcurrentHashMap.newKeySet();
        stopped.addAll(Set.of("first", "second"));
        OutboxDispatcher dispatcher = new OutboxDispatcher() {
            @Override
            public CompletableFuture<Void> dispatch(OutboxRecord record) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public Optional<StoppedDestination> stopped(OutboxRecord record) {
                String destination = record.aggregateId().value().split("/")[0];
                return stopped.contains(destination)
                        ? Optional.of(StoppedDestination.of(destination, Duration.ofMinutes(5))) : Optional.empty();
            }

            @Override
            public boolean isStopped(String destination) {
                return stopped.contains(destination);
            }
        };
        RecordingMetrics metrics = new RecordingMetrics();
        WorkerPool relay = WorkerPool.builder(store, dispatcher, RelayConfig.builder().bucketCount(BUCKETS)
                .workersPerInstance(2).pollInterval(Duration.ofMillis(10)).metricsInterval(Duration.ofMillis(20)).build())
                .metrics(metrics).build();

        relay.start();
        try {
            awaitStoppedDestinations(metrics, 2);
            stopped.remove("first");
            awaitStoppedDestinations(metrics, 1);
            stopped.remove("second");
            awaitStoppedDestinations(metrics, 0);
        } finally {
            relay.stop();
        }
    }

    private static void awaitStoppedDestinations(RecordingMetrics metrics, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (metrics.stoppedDestinations() != expected && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(metrics.stoppedDestinations()).isEqualTo(expected);
    }
}
