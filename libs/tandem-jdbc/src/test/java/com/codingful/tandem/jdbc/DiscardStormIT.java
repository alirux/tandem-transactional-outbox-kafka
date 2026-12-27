package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import com.codingful.tandem.core.port.OutboxDispatcher;
import com.codingful.tandem.test.RecordingMetrics;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

/** A burst of events nobody can deliver, from the discards it suspends to those allowed again (HLD-failure-handler §5). */
class DiscardStormIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;
    private static final int AGGREGATES = 20;
    private static final int LIMIT = 5;
    private static final String TYPE = "ActivityNote";
    private static final String UNDELIVERABLE = "com.acme.note.too-large";
    private static final String GOOD = "com.acme.note.added";

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);

    @Test
    void GIVEN_a_storm_of_undeliverable_events_WHEN_it_passes_THEN_the_relay_discards_again() {
        OutboxDispatcher dispatcher = record -> UNDELIVERABLE.equals(record.type())
                ? CompletableFuture.failedFuture(OutboxDispatchException.messageFault("too large"))
                : CompletableFuture.completedFuture(null);
        RecordingMetrics metrics = new RecordingMetrics();
        RelayConfig cfg = RelayConfig.builder().bucketCount(BUCKETS).workersPerInstance(4)
                .pollInterval(Duration.ofMillis(20)).reclaimInterval(Duration.ofMillis(100))
                .metricsInterval(Duration.ofMillis(50))
                .discardGuardLimit(LIMIT).discardGuardWindow(Duration.ofSeconds(1)).build();
        WorkerPool pool = WorkerPool.builder(new JdbcOutboxStore(DATA_SOURCE, cfg.maxAttempts()), dispatcher, cfg)
                .metrics(metrics).failureHandler(FailureHandler.discardMessageFaults(List.of(TYPE))).build();
        // Written before the relay starts, so the whole storm falls in one window.
        List<OutboxMessage> storm = new ArrayList<>();
        for (int i = 0; i < AGGREGATES; i++) {
            storm.add(event("storm-" + i, 1, UNDELIVERABLE));
            storm.add(event("storm-" + i, 2, GOOD));
        }
        repository.insertAll(storm);

        pool.start();
        try {
            await("the storm settled", () -> count(UNDELIVERABLE, OutboxStatus.DISCARDED)
                    + count(UNDELIVERABLE, OutboxStatus.FAILED) == AGGREGATES && count(GOOD, OutboxStatus.DONE) >= LIMIT);
            assertThat(count(UNDELIVERABLE, OutboxStatus.DISCARDED)).isEqualTo(LIMIT);
            assertBlockedAggregatesWait();
            await("the discards reported as suspended", metrics::discardSuspended);

            repository.insert(event("during-the-suspension", 1, UNDELIVERABLE));
            await("the event of the suspension settled",
                    () -> statusOfHead("during-the-suspension") != OutboxStatus.PENDING.code()
                            && statusOfHead("during-the-suspension") != OutboxStatus.IN_FLIGHT.code());
            assertThat(statusOfHead("during-the-suspension")).isEqualTo(OutboxStatus.FAILED.code());

            await("the discards reported as allowed", () -> !metrics.discardSuspended());
            repository.insertAll(List.of(event("after-the-calm", 1, UNDELIVERABLE), event("after-the-calm", 2, GOOD)));
            await("the event after the calm discarded, and the next one delivered",
                    () -> statusOfHead("after-the-calm") == OutboxStatus.DISCARDED.code()
                            && count(GOOD, OutboxStatus.DONE) == LIMIT + 1);

            assertThat(count(UNDELIVERABLE, OutboxStatus.FAILED)).as("No blocked event is judged again")
                    .isEqualTo(AGGREGATES - LIMIT + 1);
            assertThat(count(GOOD, OutboxStatus.PENDING)).isEqualTo(AGGREGATES - LIMIT);
            assertThat(metrics.discarded()).isEqualTo(LIMIT + 1);
        } finally {
            pool.stop();
        }
    }

    /** Each blocked event holds its own aggregate, and each discarded one lets its own go on. */
    private static void assertBlockedAggregatesWait() {
        assertThat(queryInt("SELECT count(*) FROM tandem_outbox head JOIN tandem_outbox next USING (aggregate_id)"
                + " WHERE head.seq = 1 AND next.seq = 2 AND head.status = " + OutboxStatus.FAILED.code()
                + " AND next.status = " + OutboxStatus.PENDING.code())).isEqualTo(AGGREGATES - LIMIT);
        assertThat(count(GOOD, OutboxStatus.DONE)).isEqualTo(LIMIT);
    }

    private static OutboxMessage event(String aggregateId, long seq, String type) {
        return OutboxMessage.builder().aggregateId(aggregateId).aggregateType(TYPE).type(type).seq(seq)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
    }

    private static int count(String type, OutboxStatus status) {
        return queryInt("SELECT count(*) FROM tandem_outbox WHERE type = '" + type + "' AND status = " + status.code());
    }

    private static int statusOfHead(String aggregateId) {
        return queryInt("SELECT status FROM tandem_outbox WHERE seq = 1 AND aggregate_id = '" + aggregateId + "'");
    }

    private static int queryInt(String sql) {
        try (Connection conn = DATA_SOURCE.getConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException("test SQL failed", e);
        }
    }

    private static void await(String expected, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("Timed out awaiting " + expected);
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting " + expected, e);
            }
        }
    }
}
