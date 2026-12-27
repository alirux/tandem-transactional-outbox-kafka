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
        String where = buildWhere(criteria, effectiveStatuses, params);

        return Jdbc.runCommitted(dataSource, "replay failed", conn -> {
            if (criteria.dryRun()) {
                long matched = count(conn, where, params);
                return new ReplayResult(matched, 0, true);
            }
            int replayed = resetToPending(conn, where, params);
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

    private static String buildWhere(ReplayCriteria criteria, Set<OutboxStatus> statuses, List<Object> params) {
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
        where.append(BEHIND_NO_IN_FLIGHT_ROW);
        return where.toString();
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
