package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.LagSnapshot;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.port.OutboxStore;
import java.math.BigDecimal;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import javax.sql.DataSource;

/**
 * Relay-side JDBC persistence (LLD-jdbc §3.3–§3.7), PostgreSQL baseline. Each operation runs in its
 * own short transaction, committed even on a pool that hands out connections with autocommit off
 * ({@code Jdbc.runCommitted}) — exclusivity during publish is carried by
 * {@code status = IN_FLIGHT} + the {@code locked_until} lease, not an open transaction (Q9). Depends
 * only on {@code java.sql}.
 */
public final class JdbcOutboxStore implements OutboxStore {

    // The claim (§3.3), one statement. It takes only heads: PENDING and due rows of the worker's buckets with no earlier
    // unfinished (0/1/3) row of their aggregate, locked with SKIP LOCKED. It has two forms, with the same gate:
    //   - CLAIM_SQL takes the heads in id order. It stops at the last head it needs, so it is the cheaper one, and the
    //     worker uses it while no row is put off;
    //   - CLAIM_TWO_GROUPS_SQL is for a partial outage, when the rows put off are the oldest and would take the places
    //     of the events for the destinations that answer.
    // Each head may also bring up to "rows after the head" rows that follow it in its aggregate's chain, its run.

    // The head gate looks backwards: o is a head when the unfinished row just before it in (aggregate_id, id) order
    // belongs to another aggregate, or there is none. A descending scan of idx_tandem_outbox_aggregate from
    // (o.aggregate_id, o.id) finds that row: for a row behind its head it is the previous row of its chain, one entry
    // away. A NOT EXISTS gate would scan the aggregate's range upwards from its first entry instead, through every
    // entry of a row already DONE that vacuum has not removed yet, once per PENDING row. Both probes, here and in
    // the run, are written as row comparisons so that only that index can serve them: with statistics taken before an
    // aggregate turned hot the planner estimated one row for it and chose the unique (aggregate_id, seq) index and a
    // sort, reading the whole aggregate, DONE rows included, once per probe (15 s for one claim in a benchmark run,
    // 21 million buffers).
    private static final String IS_HEAD = isHead("o");

    private static String isHead(String row) {
        return "(SELECT e.aggregate_id FROM tandem_outbox e"
                + "   WHERE e.status IN (0, 1, 3) AND (e.aggregate_id, e.id) < (" + row
                + ".aggregate_id, " + row + ".id)"
                + "   ORDER BY e.aggregate_id DESC, e.id DESC LIMIT 1) IS DISTINCT FROM " + row + ".aggregate_id";
    }

    // The aggregates whose head cannot move: IN_FLIGHT, FAILED, or waiting for its next attempt. The claim skips their
    // rows before the head gate probes them one by one, which is the claim's whole cost when most of the backlog waits
    // behind blocked heads (LLD-jdbc §3.3). It is an optimisation and the gate still decides, so the list may be
    // incomplete: the limits keep the planner's estimate small enough to hash it. Only the head of a chain puts its
    // aggregate on the list: a replayed row that precedes a FAILED one of its aggregate must stay claimable.
    private static final String BLOCKED_AGGREGATES =
            "SELECT o.aggregate_id FROM ("
                    + "   (SELECT i.aggregate_id, i.id FROM tandem_outbox i"
                    + "     WHERE i.status = 1 AND i.bucket = ANY(?) LIMIT 2000)"
                    + "   UNION ALL"
                    + "   (SELECT f.aggregate_id, f.id FROM tandem_outbox f WHERE f.status = 3 LIMIT 500)"
                    + "   UNION ALL"
                    + "   (SELECT b.aggregate_id, b.id FROM tandem_outbox b"
                    + "     WHERE b.status = 0 AND b.next_attempt_at IS NOT NULL AND b.next_attempt_at > now()"
                    + "       AND b.bucket = ANY(?) LIMIT 4000)) o"
                    + " WHERE " + IS_HEAD;

    // A run is the head's following rows in its chain, in id order, while they are PENDING and due, stopping at the
    // first row that is not (IN_FLIGHT, FAILED, PENDING but not due). The chain is the aggregate's unfinished rows, the
    // same rows the head gate looks at, so a run never skips a row the gate would wait for. A head's following rows need
    // no lock of their own: no other claim can take them while their head is PENDING or IN_FLIGHT, and the UPDATE below
    // locks them.
    private static String runsOf(String heads) {
        return "  SELECT c.id, r.pos, r.id"
                + "    FROM " + heads + " c"
                + "    CROSS JOIN LATERAL ("
                + "      SELECT q.id, q.pos FROM ("
                + "        SELECT n.id, row_number() OVER w AS pos,"
                + "               bool_and(n.aggregate_id = c.aggregate_id AND n.status = 0"
                + "                        AND (n.next_attempt_at IS NULL OR n.next_attempt_at <= now()))"
                + "                 OVER w AS unbroken"
                + "          FROM (SELECT t.aggregate_id, t.id, t.status, t.next_attempt_at FROM tandem_outbox t"
                + "                 WHERE t.status IN (0, 1, 3) AND (t.aggregate_id, t.id) > (c.aggregate_id, c.id)"
                + "                 ORDER BY t.aggregate_id, t.id LIMIT ?) n"
                + "        WINDOW w AS (ORDER BY n.aggregate_id, n.id)) q"
                + "       WHERE q.unbroken) r";
    }

    // "picked" keeps the whole claim within its capacity, breadth first: every head, then every run's second row, and so
    // on, so each aggregate gets a prefix of its run.
    private static final String PICK_BREADTH_FIRST = " picked AS (SELECT id FROM runs ORDER BY pos, head_id LIMIT ?)";

    private static final String LEASE_THE_PICKED =
            " UPDATE tandem_outbox o"
                    + "    SET status = 1, locked_by = ?, locked_until = now() + (? * interval '1 millisecond')"
                    + "   FROM picked p"
                    + "  WHERE o.id = p.id"
                    + " RETURNING " + OutboxRowMapper.COLUMNS;

    // Parameters: buckets three times (the claimable rows and the two lists by bucket of BLOCKED_AGGREGATES), heads
    // limit, rows after the head, total limit, workerId, leaseMs.
    private static final String CLAIM_SQL =
            "WITH claimed AS ("
                    + "  SELECT o.id, o.aggregate_id FROM tandem_outbox o"
                    + "   WHERE o.bucket = ANY(?)"
                    + "     AND o.status = 0"
                    + "     AND (o.next_attempt_at IS NULL OR o.next_attempt_at <= now())"
                    + "     AND o.aggregate_id NOT IN (" + BLOCKED_AGGREGATES + ")"
                    + "     AND " + IS_HEAD
                    + "   ORDER BY o.id"
                    + "   FOR UPDATE SKIP LOCKED"
                    + "   LIMIT ?),"
                    + " runs AS (SELECT id AS head_id, 0::bigint AS pos, id FROM claimed UNION ALL"
                    + runsOf("claimed") + "),"
                    + PICK_BREADTH_FIRST
                    + LEASE_THE_PICKED;

    // Whether any row is put off, whoever put it off. The order makes idx_tandem_outbox_backoff serve it, which holds
    // only the rows with a due time.
    private static final String ANY_ROW_PUT_OFF_SQL =
            "SELECT 1 FROM tandem_outbox o"
                    + " WHERE o.status = 0 AND o.next_attempt_at IS NOT NULL AND o.attempts = 0"
                    + " ORDER BY o.next_attempt_at LIMIT 1";

    // The two groups of CLAIM_TWO_GROUPS_SQL:
    //   - "again": rows put off, due by now, the one due soonest first, up to a share of the capacity the worker gives;
    //   - "fresh": every other row, in id order, in the capacity left, with its run.
    // The places neither fills go to more rows put off ("more"). A row put off has a due time and no failed attempt; one
    // that waits for its retry has an attempt, and is fresh: the wait for a stopped destination must not delay it.

    private static final String FRESH = "o.status = 0 AND (o.next_attempt_at IS NULL OR o.attempts > 0)"
            + " AND (o.next_attempt_at IS NULL OR o.next_attempt_at <= now())";

    private static final String PUT_OFF_AND_DUE =
            "o.status = 0 AND o.next_attempt_at IS NOT NULL AND o.next_attempt_at <= now() AND o.attempts = 0";

    /** The rows put off have one place in this many while other rows want the rest. */
    static final int PUT_OFF_PART = 5;

    /** In place of a share: a claim that does not tell the rows put off from the others. */
    static final int ONE_GROUP = -1;

    // How many fresh rows the claim looks at before it pays for BLOCKED_AGGREGATES: three times the rows it wants, so
    // that a window with nothing blocked fills the claim, and never fewer than this. A claim reads the whole window
    // however few rows it wants, and most want a few: the acks come back a few at a time.
    private static final int SMALLEST_WINDOW = 100;
    private static final int WINDOW_PER_ROW = 3;

    // The fresh heads are looked for in two steps. "near" looks at the oldest rows ("near_rows", a window of
    // a few hundred) and probes the first one of each aggregate, since no other can be the head; the gate is written on
    // the window's rows, or the planner may apply it to the whole table before the join. Only when the window was full
    // and gave too few heads does "far" go past it, and only then is the list of the blocked aggregates built: it costs
    // up to 6 500 probes, which skip nothing when the waiting aggregates have one row each. Beyond the window every row
    // of an aggregate seen in it is behind that row, so it cannot be a head, whatever the list says.
    //
    // A row put off is claimed alone: its destination may still be stopped, and then its run would only be handed back.
    // The runs are cut to the capacity before "more" is looked for, so that it takes, and locks, exactly the places left,
    // the rows due soonest first. Its inner limit is the claim's whole capacity: the planner does not know how many places
    // are left, and without a limit it can see it may sort every row put off of the worker's buckets.
    // Parameters: see claimTwoGroups.
    private static final String CLAIM_TWO_GROUPS_SQL =
            "WITH again AS MATERIALIZED ("
                    + "  SELECT o.id FROM tandem_outbox o"
                    + "   WHERE o.bucket = ANY(?) AND " + PUT_OFF_AND_DUE + " AND " + IS_HEAD
                    + "   ORDER BY o.next_attempt_at FOR UPDATE SKIP LOCKED LIMIT ?),"
                    + " room AS MATERIALIZED (SELECT ? - count(*) AS n FROM again),"
                    + " near_rows AS MATERIALIZED ("
                    + "  SELECT o.id, o.aggregate_id FROM tandem_outbox o"
                    + "   WHERE o.bucket = ANY(?) AND " + FRESH
                    + "   ORDER BY o.id LIMIT ?),"
                    + " near AS MATERIALIZED ("
                    + "  SELECT o.id, o.aggregate_id FROM (SELECT min(id) AS id, aggregate_id FROM near_rows"
                    + "         GROUP BY aggregate_id ORDER BY 1) w"
                    + "    JOIN tandem_outbox o ON o.id = w.id"
                    + "   WHERE " + FRESH + " AND " + isHead("w")
                    + "   ORDER BY w.id FOR UPDATE OF o SKIP LOCKED LIMIT (SELECT n FROM room)),"
                    + " far AS MATERIALIZED ("
                    + "  SELECT o.id, o.aggregate_id FROM tandem_outbox o"
                    + "   WHERE o.bucket = ANY(?) AND " + FRESH
                    + "     AND o.id > (SELECT max(id) FROM near_rows)"
                    + "     AND o.aggregate_id NOT IN (SELECT aggregate_id FROM near_rows)"
                    + "     AND o.aggregate_id NOT IN (" + BLOCKED_AGGREGATES + ")"
                    + "     AND " + IS_HEAD
                    + "   ORDER BY o.id FOR UPDATE SKIP LOCKED"
                    + "   LIMIT (SELECT CASE WHEN (SELECT count(*) FROM near_rows) = ?"
                    + "                      THEN n - (SELECT count(*) FROM near) ELSE 0 END FROM room)),"
                    + " fresh AS MATERIALIZED (SELECT * FROM near UNION ALL SELECT * FROM far),"
                    + " fresh_runs AS MATERIALIZED ("
                    + "  SELECT id FROM (SELECT id AS head_id, 0::bigint AS pos, id FROM fresh UNION ALL"
                    + runsOf("fresh") + ") r"
                    + "   ORDER BY pos, head_id LIMIT (SELECT n FROM room)),"
                    + " more AS MATERIALIZED ("
                    + "  SELECT id FROM (SELECT o.id FROM tandem_outbox o"
                    + "   WHERE o.bucket = ANY(?) AND " + PUT_OFF_AND_DUE + " AND " + IS_HEAD
                    + "     AND o.id NOT IN (SELECT id FROM again)"
                    + "   ORDER BY o.next_attempt_at FOR UPDATE SKIP LOCKED LIMIT ?) m"
                    + "   LIMIT (SELECT n - (SELECT count(*) FROM fresh_runs) FROM room)),"
                    + " picked AS (SELECT id FROM again UNION ALL SELECT id FROM fresh_runs UNION ALL SELECT id FROM more)"
                    + LEASE_THE_PICKED;

    // With many rows put off the planner's estimate for the claim above passes jit_above_cost, whatever the claim really
    // costs, and PostgreSQL then compiles it at every execution: about 0.3 s for a claim of a few milliseconds. For the
    // claim's transaction only: the connection may be the application's.
    private static final String NO_JIT_SQL = "SET LOCAL jit = off";

    // The rows of a run that were never sent go back to PENDING as they were claimed, without an attempt and without a
    // retry delay: no publish of theirs failed. Fenced to their claim's lease like every other way out of IN_FLIGHT, so
    // a release that arrives after the lease was reclaimed (and the row perhaps claimed again) updates nothing.
    private static final String RELEASE_UNSENT_SQL =
            "UPDATE tandem_outbox o SET status = 0, locked_by = NULL, locked_until = NULL"
                    + "  FROM unnest(?::bigint[], ?::timestamptz[]) AS unsent(id, lease)"
                    + " WHERE o.id = unsent.id AND o.locked_until = unsent.lease";

    // A row whose destination has stopped answering goes back unsent like the ones above, and waits: its due time moves,
    // on the database's clock, while attempts and last_error stay as they were. Fenced the same way.
    private static final String PUT_OFF_SQL =
            "UPDATE tandem_outbox o SET status = 0, locked_by = NULL, locked_until = NULL,"
                    + "       next_attempt_at = now() + (put_off.delay_ms * interval '1 millisecond')"
                    + "  FROM unnest(?::bigint[], ?::timestamptz[], ?::bigint[]) AS put_off(id, lease, delay_ms)"
                    + " WHERE o.id = put_off.id AND o.locked_until = put_off.lease"
                    + " RETURNING o.id, o.next_attempt_at, now()";

    // Fenced to the wait: the due time a row was put off to identifies it, so a row claimed since, waiting for a retry,
    // replayed or discarded is left alone. Locked in id order, skipping the rows another transaction holds, so it can
    // neither wait for one nor deadlock with it. The new due time is a day in the past, not NULL and not now(): the row
    // stays among the rows put off, where it cannot take the places of the fresh ones, and goes ahead of those whose
    // destination is still stopped, in the order the rows woken had.
    private static final String WAKE_SQL =
            "WITH waiting AS ("
                    + "SELECT o.id FROM tandem_outbox o"
                    + "  JOIN unnest(?::bigint[], ?::timestamptz[]) AS put_off(id, due) ON o.id = put_off.id"
                    + " WHERE o.status = 0 AND o.next_attempt_at = put_off.due"
                    + " ORDER BY o.id FOR UPDATE OF o SKIP LOCKED)"
                    + " UPDATE tandem_outbox o SET next_attempt_at = o.next_attempt_at - interval '1 day'"
                    + "  FROM waiting WHERE o.id = waiting.id";

    // Also clears the lease columns: a DONE row keeping a stale locked_by/locked_until would read as
    // still-owned in the table (and later in the Admin API), and clearing keeps parity with InMemoryOutbox.
    // Fenced to the acked attempt's lease like the failure transitions below (§3.4.1): the two arrays
    // pair each id with the lease its claim stamped.
    private static final String MARK_DONE_SQL =
            "UPDATE tandem_outbox o SET status = 2, locked_by = NULL, locked_until = NULL"
                    + "  FROM unnest(?::bigint[], ?::timestamptz[]) AS acked(id, lease)"
                    + " WHERE o.id = acked.id AND o.locked_until = acked.lease";

    // The failure transitions are all fenced to the attempt that failed (§3.4.2): the row must still carry
    // the lease that attempt's claim stamped. Each claim stamps locked_until from the DB's now(), and
    // every way out of IN_FLIGHT clears it, so the value identifies one claim; attempts would not, an
    // operator replay resets it. Once the lease expired the row may have been reclaimed, claimed again
    // and delivered by another worker, and a late outcome of the superseded attempt must not reverse
    // that (back to PENDING: a republish behind the aggregate's later events; to FAILED: a blocked
    // chain; to DISCARDED: a delivered event reported as given up). Such an outcome updates nothing.
    //
    // next_attempt_at is anchored on the DB clock (like locked_until above), not on the relay's: the
    // claim compares it with the DB's now(), so anchoring it locally would shift a row's due time by
    // the relay-to-DB clock offset (§3.2/§3.6). The caller supplies only the relative backoff.
    private static final String MARK_FOR_RETRY_SQL =
            "UPDATE tandem_outbox"
                    + "   SET status = 0, attempts = attempts + 1, last_error = ?,"
                    + "       next_attempt_at = now() + (? * interval '1 millisecond'),"
                    + "       locked_by = NULL, locked_until = NULL"
                    + " WHERE id = ? AND locked_until = ?";

    private static final String MARK_FAILED_SQL =
            "UPDATE tandem_outbox"
                    + "   SET status = 3, attempts = attempts + 1, last_error = ?,"
                    + "       locked_by = NULL, locked_until = NULL"
                    + " WHERE id = ? AND locked_until = ?";

    // The claim's head gate skips a DISCARDED row, so the aggregate goes on with its next one.
    private static final String MARK_DISCARDED_SQL =
            "UPDATE tandem_outbox"
                    + "   SET status = 4, attempts = attempts + 1, last_error = ?, discard_reason = ?,"
                    + "       locked_by = NULL, locked_until = NULL"
                    + " WHERE id = ? AND locked_until = ?";

    // Failover (§3.5): reset expired IN_FLIGHT leases; each reclaim counts as an attempt and
    // quarantines to FAILED at maxAttempts so a crash-poison row cannot loop forever.
    private static final String RECLAIM_SQL =
            "UPDATE tandem_outbox"
                    + "   SET attempts = attempts + 1, last_error = ?,"
                    + "       status = CASE WHEN attempts + 1 >= ? THEN 3 ELSE 0 END,"
                    + "       locked_by = NULL, locked_until = NULL"
                    + " WHERE status = 1 AND locked_until < now()";

    // Backlog = PENDING only: an IN_FLIGHT row is work in progress, and if its relay dies the lease
    // reclaim returns it to PENDING, so it re-enters this reading on its own (HLD §7, §3.5).
    //
    // The age is measured on the database's clock, the one that stamped created_at: measured on this
    // host's, any skew between the two would read as backlog age (§3.2). clock_timestamp(), not now():
    // now() is fixed when the transaction starts, so a read held up by a busy database would report the
    // backlog as young as it was when the read began.
    private static final String LAG_SQL =
            "SELECT count(*) AS pending, EXTRACT(EPOCH FROM clock_timestamp() - min(created_at)) AS oldest_age_seconds"
                    + "  FROM tandem_outbox WHERE status = 0";

    // Live, not accumulated: a FAILED row can later move to DISCARDED (admin-only), and the next
    // reading must reflect that — a running total of failure events would never go back down.
    private static final String FAILED_COUNT_SQL = "SELECT count(*) FROM tandem_outbox WHERE status = 3";

    // PENDING rows a FAILED row of the same aggregate stands in front of: the complement of the claim's
    // head gate, narrowed to the one status that never resolves on its own. Ordered by id
    // for the same reason the claim is (§3.3), not by seq.
    //
    // Driven from the FAILED rows rather than from the backlog: grouping them first (there are normally
    // none, and few when there are) leaves one index range scan per affected aggregate on
    // idx_tandem_outbox_aggregate, so the cost tracks the number of blocked rows instead of the size of
    // the outbox. Written the other way round — scanning every PENDING row and asking whether a failure
    // precedes it — it would be a probe per backlog row, on a query that runs on every metrics tick.
    //
    // The two predicates on the last lines overlap by design, and neither can be killed on its own: a row
    // after a FAILED head can never be claimed, so it is necessarily still PENDING, which makes each one
    // redundant while the other holds. `o.id > first_failed_id` is the one that earns its place on cost
    // (it is what the index range scan keys on); `status = 0` states the intent and guards the invariant
    // in case an admin-side transition ever breaks it. Together they pin the query against the wrong
    // implementation that actually threatens it — counting the whole aggregate rather than its tail.
    private static final String BLOCKED_COUNT_SQL =
            "SELECT count(*) FROM tandem_outbox o"
                    + " JOIN (SELECT aggregate_id, min(id) AS first_failed_id FROM tandem_outbox"
                    + "        WHERE status = 3 GROUP BY aggregate_id) f"
                    + "   ON f.aggregate_id = o.aggregate_id AND o.id > f.first_failed_id"
                    + " WHERE o.status = 0";

    // The ordering-violation discriminator (HLD §8), read by primary key and only after the relay has
    // already seen a seq go backwards, never part of the claim's projection, which is what keeps this
    // column off the hot path and a pre-column relay working against a migrated database (§1.4).
    private static final String REPLAYS_SQL = "SELECT replays FROM tandem_outbox WHERE id = ?";

    // SKIP LOCKED for the same reason the claim above uses it: more than one relay instance runs
    // cleanup (it is not bucket-scoped, LLD-jdbc §3.7), so two passes routinely select overlapping id
    // windows. Without a locking clause each pass takes its row locks in whatever order the executor
    // reaches them, and two passes deadlock — measured at ~1.4% of passes with two instances
    // (docs/benchmark-results/2026-08-30-endurance). With SKIP LOCKED a pass simply steps over rows
    // another pass already holds; they come back on the next pass, which is what retention means.
    private static final String CLEANUP_SQL =
            "DELETE FROM tandem_outbox"
                    + " WHERE id IN (SELECT id FROM tandem_outbox"
                    + "               WHERE status IN (2, 4) AND created_at < ?"
                    + "               ORDER BY id"
                    + "               FOR UPDATE SKIP LOCKED"
                    + "               LIMIT ?)";

    static final String LEASE_EXPIRED_ERROR = "lease expired (worker crash or stall) before ack";

    private final DataSource dataSource;
    private final int maxAttempts;

    /**
     * @param dataSource  used for every operation; each call opens and closes its own short-lived connection
     * @param maxAttempts retriable failures (including lease-reclaims) allowed before a row is quarantined to {@code FAILED}
     * @throws IllegalArgumentException if {@code maxAttempts <= 0}
     */
    public JdbcOutboxStore(DataSource dataSource, int maxAttempts) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be positive");
        }
        this.maxAttempts = maxAttempts;
    }

    /** The head-of-chain claim (§3.3): a run of one row per aggregate. */
    @Override
    public List<OutboxRecord> claimBatch(Set<Integer> buckets, String workerId, Duration lease, int batchSize) {
        return claimRuns(buckets, workerId, lease, batchSize, 1);
    }

    /**
     * The head-of-chain claim where each head also brings up to {@code maxRun - 1} rows that follow it in its
     * aggregate's chain (see {@code CLAIM_SQL}), all leased to {@code workerId} with the same lease. At most
     * {@code batchSize} rows in all, every head first. The rows come back in no particular order; within an aggregate
     * their {@code id} order is the order they must be sent in.
     *
     * @param maxRun the longest run, head included; 1 claims the heads alone
     */
    List<OutboxRecord> claimRuns(Set<Integer> buckets, String workerId, Duration lease, int batchSize, int maxRun) {
        return claimRuns(buckets, workerId, lease, batchSize, maxRun, ONE_GROUP);
    }

    /**
     * As above, for a caller that decides how many places the rows put off have before the others.
     *
     * @param putOffShare the most rows put off to claim while other rows could take their place, at most
     *                    {@code batchSize}; they also take every place the others leave free. {@link #ONE_GROUP} takes
     *                    every row in id order instead, whether it was put off or not
     */
    List<OutboxRecord> claimRuns(Set<Integer> buckets, String workerId, Duration lease, int batchSize, int maxRun,
                                 int putOffShare) {
        Objects.requireNonNull(buckets, "buckets");
        Objects.requireNonNull(workerId, "workerId");
        if (buckets.isEmpty() || batchSize <= 0) {
            return List.of();
        }
        Jdbc.SqlOperation<List<OutboxRecord>> claim =
                conn -> claimOn(conn, buckets, workerId, lease, batchSize, maxRun, putOffShare);
        return putOffShare == ONE_GROUP
                ? Jdbc.runCommitted(dataSource, "claimBatch failed", claim)
                : Jdbc.runInTransaction(dataSource, "claimBatch failed", claim);   // two statements: NO_JIT_SQL
    }

    /**
     * The relay worker's cycle on the database: the acknowledged rows marked {@code DONE}, then
     * {@link #claimRuns}, as two statements of one transaction, so a cycle that frees an aggregate's next row claims
     * it and commits once. Two statements, not one: under READ COMMITTED each statement takes a new snapshot that sees
     * the transaction's own earlier writes, so the claim finds the successor of a row the first statement just marked
     * DONE, which a data-modifying CTE's claim, reading the snapshot taken before its update, would not. The mark DONE
     * keeps its lease fence. If either statement fails the whole transaction rolls back: nothing is marked and
     * nothing is claimed, and the caller keeps its acked rows for the next cycle. With nothing acknowledged it is the
     * claim alone, in a transaction of its own.
     */
    List<OutboxRecord> markDoneAndClaim(Collection<OutboxRecord> done, Set<Integer> buckets, String workerId,
                                        Duration lease, int batchSize, int maxRun, int putOffShare) {
        if (done.isEmpty()) {
            return claimRuns(buckets, workerId, lease, batchSize, maxRun, putOffShare);
        }
        Object[] ids = done.stream().map(OutboxRecord::id).toArray();
        Object[] leases = done.stream().map(JdbcOutboxStore::leaseOf).toArray();
        return Jdbc.runInTransaction(dataSource, "markDoneAndClaim failed", conn -> {
            Jdbc.exec(conn, MARK_DONE_SQL, ps -> {
                ps.setArray(1, conn.createArrayOf("bigint", ids));
                ps.setArray(2, conn.createArrayOf("timestamptz", leases));
                ps.executeUpdate();
            });
            return claimOn(conn, buckets, workerId, lease, batchSize, maxRun, putOffShare);
        });
    }

    /** Whether any row of the outbox is put off, by this relay or another one: the claim then needs its two groups. */
    boolean anyRowPutOff() {
        return Jdbc.runCommitted(dataSource, "anyRowPutOff failed", conn ->
                Jdbc.withStatement(conn, ANY_ROW_PUT_OFF_SQL, ps -> Jdbc.withResultSet(ps, ResultSet::next)));
    }

    private static List<OutboxRecord> claimOn(java.sql.Connection conn, Set<Integer> buckets, String workerId,
                                              Duration lease, int batchSize, int maxRun, int putOffShare)
            throws java.sql.SQLException {
        return putOffShare == ONE_GROUP
                ? claimOneGroup(conn, buckets, workerId, lease, batchSize, maxRun)
                : claimTwoGroups(conn, buckets, workerId, lease, batchSize, maxRun, putOffShare);
    }

    private static List<OutboxRecord> claimOneGroup(java.sql.Connection conn, Set<Integer> buckets, String workerId,
                                                    Duration lease, int batchSize, int maxRun)
            throws java.sql.SQLException {
        return Jdbc.withStatement(conn, CLAIM_SQL, ps -> {
            Array owned = conn.createArrayOf("integer", buckets.toArray());
            ps.setArray(1, owned);
            ps.setArray(2, owned);
            ps.setArray(3, owned);
            ps.setInt(4, batchSize);
            ps.setInt(5, maxRun - 1);
            ps.setInt(6, batchSize);
            ps.setString(7, workerId);
            ps.setLong(8, lease.toMillis());
            return claimed(ps);
        });
    }

    private static List<OutboxRecord> claimTwoGroups(java.sql.Connection conn, Set<Integer> buckets, String workerId,
                                                     Duration lease, int batchSize, int maxRun, int putOffShare)
            throws java.sql.SQLException {
        Jdbc.exec(conn, NO_JIT_SQL, ps -> ps.execute());
        return Jdbc.withStatement(conn, CLAIM_TWO_GROUPS_SQL, ps -> {
            int i = 1;
            Array owned = conn.createArrayOf("integer", buckets.toArray());
            ps.setArray(i++, owned);        // again
            ps.setInt(i++, putOffShare);
            ps.setInt(i++, batchSize);      // room
            int window = Math.max(SMALLEST_WINDOW, WINDOW_PER_ROW * batchSize);
            ps.setArray(i++, owned);        // near_rows
            ps.setInt(i++, window);
            ps.setArray(i++, owned);        // far, and its two lists by bucket
            ps.setArray(i++, owned);
            ps.setArray(i++, owned);
            ps.setInt(i++, window);
            ps.setInt(i++, maxRun - 1);     // fresh_runs
            ps.setArray(i++, owned);        // more
            ps.setInt(i++, batchSize);
            ps.setString(i++, workerId);
            ps.setLong(i, lease.toMillis());
            return claimed(ps);
        });
    }

    private static List<OutboxRecord> claimed(PreparedStatement ps) throws java.sql.SQLException {
        return Jdbc.withResultSet(ps, rs -> {
            List<OutboxRecord> claimed = new ArrayList<>();
            while (rs.next()) {
                claimed.add(OutboxRowMapper.map(rs));
            }
            return claimed;
        });
    }

    /**
     * A claimed row to hand back unsent, and how long it waits before it can be claimed again.
     *
     * @param destination the stopped destination it is for, which the table does not record
     */
    record PutOff(OutboxRecord claimed, Duration delay, String destination) {
    }

    /** A row put off, and the due time it was given, in microseconds since the epoch: the database's precision. */
    record Waiting(long id, long dueMicros) {
    }

    /** What {@link #putOff} wrote, and the database's time when it did, which has no meaning if it wrote nothing. */
    record PutOffRows(List<Waiting> rows, long nowMicros) {
    }

    /**
     * Returns claimed rows that were not sent, because their destination has stopped answering, to PENDING with a due
     * time in the future (LLD-jdbc §3.4). No attempt is counted, and the write is fenced to each row's lease.
     *
     * @return the rows put off; fewer than given when a lease was reclaimed first
     */
    PutOffRows putOff(Collection<PutOff> rows) {
        Object[] ids = rows.stream().map(row -> row.claimed().id()).toArray();
        Object[] leases = rows.stream().map(row -> leaseOf(row.claimed())).toArray();
        Object[] delays = rows.stream().map(row -> row.delay().toMillis()).toArray();
        return Jdbc.runCommitted(dataSource, "putOff failed", conn ->
                Jdbc.withStatement(conn, PUT_OFF_SQL, ps -> {
                    ps.setArray(1, conn.createArrayOf("bigint", ids));
                    ps.setArray(2, conn.createArrayOf("timestamptz", leases));
                    ps.setArray(3, conn.createArrayOf("bigint", delays));
                    return Jdbc.withResultSet(ps, rs -> {
                        List<Waiting> written = new ArrayList<>();
                        long nowMicros = 0;
                        while (rs.next()) {
                            written.add(new Waiting(rs.getLong(1), microsOf(rs.getObject(2, OffsetDateTime.class))));
                            nowMicros = microsOf(rs.getObject(3, OffsetDateTime.class));
                        }
                        return new PutOffRows(written, nowMicros);
                    });
                }));
    }

    /**
     * Makes rows put off claimable at once, because their destination answers again (LLD-jdbc §3.6). Only those that
     * still wait as they were put off, and that no other transaction holds.
     *
     * @return the rows woken
     */
    int wake(Collection<Waiting> rows) {
        Object[] ids = rows.stream().map(Waiting::id).toArray();
        Object[] dues = rows.stream().map(row -> timeOf(row.dueMicros())).toArray();
        return Jdbc.runCommitted(dataSource, "wake failed", conn ->
                Jdbc.withStatement(conn, WAKE_SQL, ps -> {
                    ps.setArray(1, conn.createArrayOf("bigint", ids));
                    ps.setArray(2, conn.createArrayOf("timestamptz", dues));
                    return ps.executeUpdate();
                }));
    }

    private static long microsOf(OffsetDateTime time) {
        return ChronoUnit.MICROS.between(Instant.EPOCH, time.toInstant());
    }

    private static OffsetDateTime timeOf(long micros) {
        return OffsetDateTime.ofInstant(Instant.EPOCH.plus(micros, ChronoUnit.MICROS), ZoneOffset.UTC);
    }

    @Override
    public void markDone(OutboxRecord claimed) {
        markDoneBatch(List.of(claimed));
    }

    /**
     * Mark several acked rows {@code DONE} in one statement (§3.4.1). The rows may span different
     * aggregates (mark-DONE is order-independent), so batching is safe and cuts DB round-trips.
     */
    @Override
    public void markDoneBatch(Collection<OutboxRecord> claimed) {
        if (claimed.isEmpty()) {
            return;
        }
        Object[] ids = claimed.stream().map(OutboxRecord::id).toArray();
        Object[] leases = claimed.stream().map(JdbcOutboxStore::leaseOf).toArray();
        Jdbc.execCommitted(dataSource, "markDoneBatch failed", conn ->
                Jdbc.exec(conn, MARK_DONE_SQL, ps -> {
                    ps.setArray(1, conn.createArrayOf("bigint", ids));
                    ps.setArray(2, conn.createArrayOf("timestamptz", leases));
                    ps.executeUpdate();
                }));
    }

    @Override
    public void markForRetry(OutboxRecord claimed, String error, Duration retryDelay) {
        Jdbc.execCommitted(dataSource, "markForRetry failed for id " + claimed.id(), conn ->
                Jdbc.exec(conn, MARK_FOR_RETRY_SQL, ps -> {
                    ps.setString(1, Jdbc.storable(error));
                    if (retryDelay == null) {
                        ps.setNull(2, Types.BIGINT);          // now() + NULL = NULL → due immediately
                    } else {
                        ps.setLong(2, retryDelay.toMillis());
                    }
                    ps.setLong(3, claimed.id());
                    ps.setObject(4, leaseOf(claimed), Types.TIMESTAMP_WITH_TIMEZONE);
                    ps.executeUpdate();
                }));
    }

    @Override
    public void markFailed(OutboxRecord claimed, String error) {
        Jdbc.execCommitted(dataSource, "markFailed failed for id " + claimed.id(), conn ->
                Jdbc.exec(conn, MARK_FAILED_SQL, ps -> {
                    ps.setString(1, Jdbc.storable(error));
                    ps.setLong(2, claimed.id());
                    ps.setObject(3, leaseOf(claimed), Types.TIMESTAMP_WITH_TIMEZONE);
                    ps.executeUpdate();
                }));
    }

    @Override
    public boolean markDiscarded(OutboxRecord claimed, String reason, String error) {
        return Jdbc.runCommitted(dataSource, "markDiscarded failed for id " + claimed.id(), conn ->
                Jdbc.withStatement(conn, MARK_DISCARDED_SQL, ps -> {
                    ps.setString(1, Jdbc.storable(error));
                    ps.setString(2, Jdbc.storable(reason));
                    ps.setLong(3, claimed.id());
                    ps.setObject(4, leaseOf(claimed), Types.TIMESTAMP_WITH_TIMEZONE);
                    return ps.executeUpdate() == 1;
                }));
    }

    /** Release the rows in one statement, each fenced to its own lease (§3.4.2). */
    @Override
    public int release(Collection<OutboxRecord> claimed) {
        if (claimed.isEmpty()) {
            return 0;
        }
        Object[] ids = claimed.stream().map(OutboxRecord::id).toArray();
        Object[] leases = claimed.stream().map(JdbcOutboxStore::leaseOf).toArray();
        return Jdbc.runCommitted(dataSource, "release failed", conn ->
                Jdbc.withStatement(conn, RELEASE_UNSENT_SQL, ps -> {
                    ps.setArray(1, conn.createArrayOf("bigint", ids));
                    ps.setArray(2, conn.createArrayOf("timestamptz", leases));
                    return ps.executeUpdate();
                }));
    }

    /** The claim's lease, which fences its outcome; null for a record no claim returned, which then matches no row. */
    private static OffsetDateTime leaseOf(OutboxRecord claimed) {
        Instant lockedUntil = claimed.lockedUntil();
        return lockedUntil == null ? null : OffsetDateTime.ofInstant(lockedUntil, ZoneOffset.UTC);
    }

    @Override
    public int reclaimExpiredLeases() {
        return Jdbc.runCommitted(dataSource, "reclaimExpiredLeases failed", conn ->
                Jdbc.withStatement(conn, RECLAIM_SQL, ps -> {
                    ps.setString(1, LEASE_EXPIRED_ERROR);
                    ps.setInt(2, maxAttempts);
                    return ps.executeUpdate();
                }));
    }

    /**
     * Both gauges in one statement, so the count and the oldest row always describe the same instant
     * (§4). Named columns, never {@code SELECT *} (§1.4).
     *
     * <p>{@code oldestSince} is placed on this host's clock: the age the database measured, taken back
     * from this host's now. A caller measuring {@link LagSnapshot#ageSecondsAt} against its own clock
     * then reads the database's age, whatever the skew between the two hosts.
     */
    @Override
    public Optional<LagSnapshot> lag() {
        return Jdbc.runCommitted(dataSource, "lag failed", conn ->
                Jdbc.withStatement(conn, LAG_SQL, ps -> Jdbc.withResultSet(ps, rs -> {
                    rs.next();   // an aggregate without GROUP BY always returns exactly one row
                    long pending = rs.getLong(1);
                    BigDecimal ageSeconds = rs.getBigDecimal(2);   // NULL when nothing is pending
                    Optional<Instant> oldestSince = Optional.ofNullable(ageSeconds).map(age -> Instant.now()
                            .minusNanos(age.movePointRight(9).longValue()));
                    return Optional.of(new LagSnapshot(pending, oldestSince));
                })));
    }

    @Override
    public OptionalLong failedCount() {
        return Jdbc.runCommitted(dataSource, "failedCount failed", conn ->
                Jdbc.withStatement(conn, FAILED_COUNT_SQL, ps -> Jdbc.withResultSet(ps, rs -> {
                    rs.next();   // an aggregate without GROUP BY always returns exactly one row
                    return OptionalLong.of(rs.getLong(1));
                })));
    }

    @Override
    public OptionalLong blockedCount() {
        return Jdbc.runCommitted(dataSource, "blockedCount failed", conn ->
                Jdbc.withStatement(conn, BLOCKED_COUNT_SQL, ps -> Jdbc.withResultSet(ps, rs -> {
                    rs.next();   // an aggregate without GROUP BY always returns exactly one row
                    return OptionalLong.of(rs.getLong(1));
                })));
    }

    @Override
    public OptionalInt replaysOf(long id) {
        return Jdbc.runCommitted(dataSource, "replaysOf failed for id " + id, conn ->
                Jdbc.withStatement(conn, REPLAYS_SQL, ps -> {
                    ps.setLong(1, id);
                    // Empty when the row is gone — cleanup can delete a DONE row between the ack and this
                    // lookup, and an absent row cannot be shown not to have been replayed.
                    return Jdbc.withResultSet(ps, rs -> rs.next() ? OptionalInt.of(rs.getInt(1)) : OptionalInt.empty());
                }));
    }

    @Override
    public int cleanup(Instant doneBefore, int batchSize) {
        Objects.requireNonNull(doneBefore, "doneBefore");
        if (batchSize <= 0) {
            return 0;
        }
        return Jdbc.runCommitted(dataSource, "cleanup failed", conn ->
                Jdbc.withStatement(conn, CLEANUP_SQL, ps -> {
                    ps.setObject(1, OffsetDateTime.ofInstant(doneBefore, ZoneOffset.UTC));
                    ps.setInt(2, batchSize);
                    return ps.executeUpdate();
                }));
    }
}
