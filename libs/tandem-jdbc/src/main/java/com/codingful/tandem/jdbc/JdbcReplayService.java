package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.ReplayCriteria;
import com.codingful.tandem.core.ReplayResult;
import com.codingful.tandem.core.port.ReplayService;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.sql.DataSource;

/**
 * Replays matching rows back to {@code PENDING} so the relay re-publishes them (LLD-core §2.6, HLD §8).
 * {@code DONE}, {@code FAILED} and {@code DISCARDED} rows are replayable, the only backward transitions;
 * a {@code DISCARDED} one only when the criteria list its status. Reset mirrors HLD §8:
 * {@code status=PENDING, attempts=0, next_attempt_at=NULL} (and clears any stale lease), with
 * {@code discard_reason=NULL}, since a reason belongs to a {@code DISCARDED} row only.
 * {@code last_error} is deliberately <em>kept</em> — nothing branches on it, so clearing it would only
 * destroy the operator's answer to "why did this fail?" at the moment they are acting on it; a
 * {@code PENDING} row carrying a {@code last_error} is the same state {@code markForRetry} produces.
 * {@code replays} is <em>incremented</em>, so the replay leaves a trace on the row rather than only in
 * the admin log: {@code attempts} is the budget of the current delivery round and must reset, while
 * the lifetime count of operator replays survives (HLD §8).
 * A row with a later row of its aggregate still {@code IN_FLIGHT} is skipped, and not counted: replayed, it
 * would be published after that successor (HLD-admin-api §6.2). Replay it once the successor has settled.
 * That holds for a claim under way too: replaying a {@code DONE} or {@code DISCARDED} row keeps the relay from
 * claiming the waiting rows of its aggregate until the replay has committed, and for up to a second after.
 * A row inserted while the replay runs is not held back, and may be published before the replayed ones: pause the
 * relay for a bulk replay of such rows (HLD-admin-api §6.2).
 * Honours {@code dryRun}.
 *
 * <p>Each call is a transaction of its own, committed even on a pool that hands out connections with
 * autocommit off (LLD-jdbc §3.1). Do not call it inside a transaction of yours: on a {@code DataSource}
 * that hands back that transaction's connection, its commit would commit your work too.
 */
public final class JdbcReplayService implements ReplayService {

    private static final Set<OutboxStatus> REPLAYABLE = Set.of(OutboxStatus.DONE, OutboxStatus.FAILED,
            OutboxStatus.DISCARDED);

    /** What no statuses means: a discarded row is replayed only when it is named. */
    private static final Set<OutboxStatus> REPLAYED_BY_DEFAULT = Set.of(OutboxStatus.DONE, OutboxStatus.FAILED);

    /**
     * Skips a row with a later row of its aggregate in flight: the claim waits only on earlier rows, so the
     * replayed row would reach the broker after its successor. The in-flight rows are read through a derived
     * table so MySQL, which refuses a subquery on the table being updated, materialises them first.
     */
    private static final String BEHIND_NO_IN_FLIGHT_ROW = " AND NOT EXISTS (SELECT 1 FROM"
            + " (SELECT aggregate_id, id FROM tandem_outbox WHERE status = " + OutboxStatus.IN_FLIGHT.code() + ") f"
            + " WHERE f.aggregate_id = tandem_outbox.aggregate_id AND f.id > tandem_outbox.id)";

    /**
     * The lock alone does not stop a claim that read the outbox before the replay committed and reaches the row after:
     * it finds it free, and does not know of the replayed row before it. PostgreSQL checks the claim's conditions again
     * on a row that changed meanwhile, so a due time later than the commit makes that claim skip it: its {@code now()}
     * is older. The second is the room the commit has; the statement must be the transaction's last.
     */
    private static final String HOLD_BACK_SQL = "UPDATE tandem_outbox"
            + " SET next_attempt_at = GREATEST(next_attempt_at, clock_timestamp() + interval '1 second')"
            + " WHERE id = ANY(?)";

    private final DataSource dataSource;

    /** @param dataSource used for both the dry-run count query and the actual reset UPDATE */
    public JdbcReplayService(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public ReplayResult replay(ReplayCriteria criteria) {
        Objects.requireNonNull(criteria, "criteria");
        Set<OutboxStatus> effectiveStatuses = effectiveStatuses(criteria);
        if (effectiveStatuses.isEmpty()) {
            return new ReplayResult(0, 0, criteria.dryRun());   // nothing replayable was requested
        }

        List<Object> params = new ArrayList<>();
        String where = selection(criteria, effectiveStatuses, params) + BEHIND_NO_IN_FLIGHT_ROW;

        if (criteria.dryRun()) {
            return Jdbc.runCommitted(dataSource, "replay failed",
                    conn -> new ReplayResult(count(conn, where, params), 0, true));
        }
        return Jdbc.runInTransaction(dataSource, "replay failed", conn -> {
            List<Long> firstWaiting = lockWaitingRows(conn, criteria, effectiveStatuses);
            // A second statement, so that its snapshot shows the claims the first one waited for.
            int replayed = resetToPending(conn, where, params);
            if (replayed > 0 && !firstWaiting.isEmpty()) {
                holdBack(conn, firstWaiting);
            }
            return new ReplayResult(replayed, replayed, false);
        });
    }

    /** Requested statuses intersected with the replayable set; {@link #REPLAYED_BY_DEFAULT} when unset. */
    private static Set<OutboxStatus> effectiveStatuses(ReplayCriteria criteria) {
        if (criteria.statuses().isEmpty()) {
            return REPLAYED_BY_DEFAULT;
        }
        Set<OutboxStatus> effective = new LinkedHashSet<>(criteria.statuses());
        effective.retainAll(REPLAYABLE);
        return effective;
    }

    private static String selection(ReplayCriteria criteria, Set<OutboxStatus> statuses, List<Object> params) {
        StringBuilder where = new StringBuilder();
        StringBuilder statusIn = new StringBuilder();
        for (OutboxStatus status : statuses) {
            statusIn.append(statusIn.isEmpty() ? "" : ", ").append('?');
            params.add(status.code());
        }
        where.append("status IN (").append(statusIn).append(')');
        if (criteria.aggregateId() != null) {
            where.append(" AND aggregate_id = ?");
            params.add(criteria.aggregateId().value());
        }
        if (criteria.aggregateType() != null) {
            where.append(" AND aggregate_type = ?");
            params.add(criteria.aggregateType());
        }
        if (criteria.fromId() != null) {
            where.append(" AND id >= ?");
            params.add(criteria.fromId());
        }
        if (criteria.toId() != null) {
            where.append(" AND id <= ?");
            params.add(criteria.toId());
        }
        return where.toString();
    }

    /**
     * Locks the waiting rows of the aggregates to replay, so that no claim takes one while the replay is open: a claim
     * skips a locked head, and one that already holds it is waited for. Not needed for a {@code FAILED} row, which no
     * claim goes past. Locked in id order, and never a row in flight, whose ack would wait for the replay.
     *
     * @return the first waiting row of each aggregate, the only one a claim could start from
     */
    private static List<Long> lockWaitingRows(Connection conn, ReplayCriteria criteria, Set<OutboxStatus> statuses)
            throws SQLException {
        Set<OutboxStatus> passed = new LinkedHashSet<>(statuses);
        passed.remove(OutboxStatus.FAILED);
        if (passed.isEmpty()) {
            return List.of();
        }
        List<Object> params = new ArrayList<>();
        String sql = "SELECT min(held.id) FROM (SELECT w.id, w.aggregate_id FROM tandem_outbox w"
                + " WHERE w.status = " + OutboxStatus.PENDING.code()
                + "   AND w.aggregate_id IN (SELECT aggregate_id FROM tandem_outbox WHERE "
                + selection(criteria, passed, params) + ")"
                + " ORDER BY w.id FOR UPDATE) held GROUP BY held.aggregate_id";
        return Jdbc.withStatement(conn, sql, ps -> {
            bind(ps, params);
            return Jdbc.withResultSet(ps, rs -> {
                List<Long> first = new ArrayList<>();
                while (rs.next()) {
                    first.add(rs.getLong(1));
                }
                return first;
            });
        });
    }

    private static void holdBack(Connection conn, List<Long> firstWaiting) throws SQLException {
        Jdbc.exec(conn, HOLD_BACK_SQL, ps -> {
            ps.setArray(1, conn.createArrayOf("bigint", firstWaiting.toArray()));
            ps.executeUpdate();
        });
    }

    private static long count(Connection conn, String where, List<Object> params) throws SQLException {
        return Jdbc.withStatement(conn, "SELECT count(*) FROM tandem_outbox WHERE " + where, ps -> {
            bind(ps, params);
            return Jdbc.withResultSet(ps, rs -> {
                rs.next();
                return rs.getLong(1);
            });
        });
    }

    private static int resetToPending(Connection conn, String where, List<Object> params) throws SQLException {
        String sql = "UPDATE tandem_outbox"
                + "   SET status = 0, attempts = 0, replays = replays + 1, next_attempt_at = NULL,"
                + "       locked_by = NULL, locked_until = NULL, discard_reason = NULL"
                + " WHERE " + where;
        return Jdbc.withStatement(conn, sql, ps -> {
            bind(ps, params);
            return ps.executeUpdate();
        });
    }

    private static void bind(PreparedStatement ps, List<Object> params) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            ps.setObject(i + 1, params.get(i));
        }
    }
}
