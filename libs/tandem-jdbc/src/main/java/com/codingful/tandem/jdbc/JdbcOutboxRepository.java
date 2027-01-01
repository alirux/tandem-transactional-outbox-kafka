package com.codingful.tandem.jdbc;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.DuplicateSeqException;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.core.port.OutboxRepository;
import com.codingful.tandem.core.port.TracePropagator;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Write-side JDBC adapter (LLD-jdbc §2): inserts rows into {@code tandem_outbox} <b>using the
 * connection the {@link DataSource} hands back</b> and never opening or committing its own
 * transaction — so with a transaction-aware {@code DataSource} the insert joins the caller's
 * {@code @Transactional}, atomically with the business state change.
 *
 * <p>It depends only on {@code java.sql} (JDK): <b>no Kafka, no JSON library</b> (the {@code payload}
 * is the bytes the client already serialized; only {@code headers} is encoded, via {@link MiniJson}) —
 * the minimal client footprint (§1.3).
 *
 * <p><b>Optional write-side lock:</b> a message built with {@link OutboxMessage.Builder#lockedWrite()}
 * makes {@link #insert}/{@link #insertAll} take a transaction-scoped {@code pg_advisory_xact_lock} on
 * the aggregate, on the same connection, before the row's INSERT (HLD-seq §4.2). Within one
 * {@link #insertAll} batch this adapter takes every such lock the batch needs in <b>sorted aggregate id
 * order</b> before inserting anything, which is the stated deadlock guard for a transaction that locks
 * several aggregates. It cannot enforce that ordering across separate {@link #insert} calls in one
 * caller transaction — a caller doing that is responsible for the same ordering itself.
 *
 * <p><b>Optional post-commit wakeup:</b> built with {@link Wakeup#PG_NOTIFY}, the insert is
 * followed by one {@code pg_notify} carrying the bucket numbers just written, on the same connection
 * and so inside the caller's transaction — the database delivers it on commit and discards it on
 * rollback, so a signal can never announce a row that does not exist (dispatch-latency §3.4). It costs
 * one round trip per {@code insert}/{@code insertAll} call, whatever the number of rows, and nothing at
 * all with the default {@link Wakeup#NONE}.
 *
 * <p><b>Text constraint:</b> every text field (aggregate id and type, event type, content type, header names
 * and values) must be valid Unicode. One holding an unpaired surrogate is refused with an
 * {@link IllegalArgumentException} before anything is written.
 *
 * <p><b>Payload constraint:</b> the {@code payload} column is PostgreSQL {@code jsonb}, so this
 * adapter requires {@link OutboxMessage#payload()} to be valid UTF-8 JSON. A payload that is not UTF-8 is
 * refused with an {@link IllegalArgumentException} before anything is written. A non-JSON payload is
 * rejected by Postgres at insert time and surfaces as an {@link OutboxInsertException} (SQLSTATE
 * {@code 22P02}, {@code invalid_text_representation}). Callers that must carry opaque (non-JSON)
 * bytes JSON-encode them (e.g. a base64 string) before insert: a {@code bytea} column is not
 * supported, since the payload is bound and read back as JSON text. Note also that {@code jsonb} stores the
 * <b>parsed</b> value, not the original text: the payload read back (and published to Kafka) is
 * semantically identical but not byte-identical — key order, whitespace and number formatting are
 * normalized — so consumers must not verify signatures/hashes computed over the original bytes.
 */
public final class JdbcOutboxRepository implements OutboxRepository {

    private static final Logger LOG = System.getLogger(JdbcOutboxRepository.class.getName());

    // Read off the driver's message for the TRACE line only, and only these two shapes: a batch entry's
    // index and a constraint name are structure, never data, whereas the rest of the text may quote the
    // bound values. Matched against PostgreSQL's wording; another driver's simply yields neither.
    private static final Pattern BATCH_ENTRY = Pattern.compile("^Batch entry (\\d+) ");
    private static final Pattern CONSTRAINT = Pattern.compile("constraint \"([^\"]+)\"");

    /**
     * Carries {@code seq} for an application-assigned number and an
     * {@link OutboxMessage.Builder#unsequenced()} row alike, the latter as SQL {@code NULL}.
     */
    private static final String INSERT_SQL =
            "INSERT INTO tandem_outbox (aggregate_id, aggregate_type, type, bucket, seq, payload, headers, correlation_id) "
                    + "VALUES (?, ?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS jsonb), ?)";

    /**
     * The wakeup signal (dispatch-latency §3.4), emitted once per insert call rather than once per row:
     * a single statement over the array of distinct buckets written, so a fifty-row {@code insertAll}
     * costs the same one round trip as a single {@code insert}. PostgreSQL collapses same-channel,
     * same-payload notifications within a transaction, so a caller inserting into one bucket across
     * several calls still wakes the relay once.
     */
    private static final String NOTIFY_SQL = "SELECT pg_notify(?, bucket::text) FROM unnest(?) AS bucket";

    /** PostgreSQL {@code unique_violation} SQLSTATE (LLD-jdbc §2 → DuplicateSeqException). */
    private static final String SQLSTATE_UNIQUE_VIOLATION = "23505";

    /**
     * Blocks until granted, serialising concurrent writers to the same aggregate (HLD-seq
     * §4.2); {@code hashtext} folds the id into the 32-bit key the single-argument form takes.
     * PostgreSQL releases it automatically at commit or rollback of the caller's transaction — there
     * is no corresponding unlock statement.
     */
    private static final String LOCK_AGGREGATE_SQL = "SELECT pg_advisory_xact_lock(hashtext(?))";

    /**
     * Width of the {@code correlation_id} column in characters (code points), which the value is truncated
     * to at insert (LLD-jdbc §2).
     * The correlation id normally originates <b>outside</b> this application — an inbound HTTP header, a
     * consumed message — so it is untrusted input; an unbounded value would otherwise fail the insert (and
     * with it the caller's business transaction) or bloat the index it exists to serve. The header copy in
     * {@code headers} is left at full length: it is what reaches Kafka, and it is not indexed.
     */
    public static final int MAX_CORRELATION_ID_LENGTH = 255;

    private final DataSource dataSource;
    private final int bucketCount;
    private final TracePropagator tracePropagator;
    private final Wakeup wakeup;

    /**
     * <p>This constructor does <b>no</b> I/O: the {@code dataSource} may be a transaction-aware proxy
     * that only yields a connection inside a caller transaction (that is the point — {@link #insert}
     * joins the caller's {@code @Transactional}), so it cannot be queried at construction time. The
     * bucket-count guard (LLD-bucket-count-guard) is therefore an explicit assembly step run against a
     * plain {@code DataSource} — {@link BucketCountGuard} — not something this constructor performs.
     *
     * <p>Trace capture and the post-commit wakeup are off; {@link #builder(DataSource, int)} turns them
     * on.
     *
     * @param dataSource  the write-side connection source; the insert joins whatever transaction the
     *                     returned {@link Connection} is already part of
     * @param bucketCount must match the relay's {@link RelayConfig#bucketCount()} — baked into every
     *                     row inserted, never change after first deployment
     * @throws IllegalArgumentException if {@code bucketCount <= 0} or above
     *                                  {@link RelayConfig#MAX_BUCKET_COUNT} (the {@code SMALLINT} column bound)
     * @throws NullPointerException     if {@code dataSource} is {@code null}
     */
    public JdbcOutboxRepository(DataSource dataSource, int bucketCount) {
        this(builder(dataSource, bucketCount));
    }

    private JdbcOutboxRepository(Builder builder) {
        this.dataSource = builder.dataSource;
        this.bucketCount = builder.bucketCount;
        this.tracePropagator = builder.tracePropagator;
        this.wakeup = builder.wakeup;
    }

    /**
     * A repository with optional collaborators the two-argument constructor leaves at their defaults.
     *
     * @param dataSource  the write-side connection source; see {@link #JdbcOutboxRepository(DataSource, int)}
     * @param bucketCount must match the relay's {@link RelayConfig#bucketCount()}; see
     *                    {@link #JdbcOutboxRepository(DataSource, int)}
     * @return a builder holding the two-argument constructor's defaults
     * @throws IllegalArgumentException if {@code bucketCount <= 0} or above
     *                                  {@link RelayConfig#MAX_BUCKET_COUNT} (the {@code SMALLINT} column bound)
     * @throws NullPointerException     if {@code dataSource} is {@code null}
     */
    public static Builder builder(DataSource dataSource, int bucketCount) {
        return new Builder(dataSource, bucketCount);
    }

    @Override
    public void insert(OutboxMessage message) {
        Objects.requireNonNull(message, "message");
        requireUnicodeText(message);
        requirePublishable(message);
        String payload = textPayload(message);
        Jdbc.exec(dataSource, conn -> {
            if (message.lockedWrite()) {
                lockAggregate(conn, message.aggregateId().value());
            }
            Jdbc.exec(conn, INSERT_SQL, ps -> {
                bind(ps, message, payload);
                ps.executeUpdate();
            });
            signalWakeup(conn, message);
        }, e -> {
            traceFailure(e, List.of(message));
            return translate(e, message);
        });
    }

    @Override
    public void insertAll(Collection<OutboxMessage> messages) {
        Objects.requireNonNull(messages, "messages");
        if (messages.isEmpty()) {
            return;
        }
        List<OutboxMessage> batch = List.copyOf(messages);
        List<String> payloads = new ArrayList<>(batch.size());
        for (OutboxMessage message : batch) {   // all of them, before any row is written
            requireUnicodeText(message);
            requirePublishable(message);
            payloads.add(textPayload(message));
        }
        // The batch being executed when a statement fails, null outside one; read by the exception
        // mapper, hence a holder the lambdas close over rather than a plain local.
        AtomicReference<List<OutboxMessage>> executing = new AtomicReference<>();
        Jdbc.exec(dataSource, conn -> {
            lockAggregatesInOrder(conn, batch);
            insertBatch(conn, batch, payloads, executing);
            signalWakeup(conn, bucketsOf(batch));
        }, e -> {
            traceFailure(e, executing.get());
            return translateBatch(e, executing.get());
        });
    }

    /**
     * Refuses, before anything reaches the database, a message the relay could never publish: a
     * {@code dataschema} header that is not a URI makes building its CloudEvents envelope fail, for good,
     * leaving the row FAILED and its aggregate blocked behind it. Checked here rather than when the
     * message is built, because the relay rebuilds every row it reads through the same builder, and a
     * row already stored that way must still be read (§3.3). The value stays out of the message: it is a
     * header value (HLD-logging).
     */
    static void requirePublishable(OutboxMessage message) {
        String dataSchema = message.headers().get(TandemHeaders.DATA_SCHEMA);
        if (dataSchema == null) {
            return;
        }
        try {
            new URI(dataSchema);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("The " + TandemHeaders.DATA_SCHEMA + " header is not a URI ("
                    + e.getReason() + " at index " + e.getIndex() + ") aggregateId:" + message.aggregateId().value());
        }
    }

    /**
     * Refuses a text field holding an unpaired surrogate, which has no UTF-8 form: the bucket and the driver
     * would each encode it as {@code ?}, so the row would hold another value than the caller's, and two
     * aggregates could become one. The value is left out of the message, except in the aggregate id that
     * identifies it. Captured trace headers are not checked: they must never fail the caller's transaction.
     */
    private static void requireUnicodeText(OutboxMessage message) {
        requireUnicodeText("aggregateId", message.aggregateId().value(), message);
        requireUnicodeText("aggregateType", message.aggregateType(), message);
        requireUnicodeText("type", message.type(), message);
        requireUnicodeText("contentType", message.contentType(), message);
        message.headers().forEach((name, value) -> {
            requireUnicodeText("header name", name, message);
            requireUnicodeText("header value", value, message);
        });
    }

    private static void requireUnicodeText(String field, String text, OutboxMessage message) {
        if (text != null && hasUnpairedSurrogate(text)) {
            throw new IllegalArgumentException("A text field holds an unpaired surrogate field:" + field
                    + ", aggregateId:" + message.aggregateId().value());
        }
    }

    private static boolean hasUnpairedSurrogate(String text) {
        for (int i = 0; i < text.length(); i++) {
            if (Character.isSurrogate(text.charAt(i))) {
                if (i + 1 == text.length() || !Character.isSurrogatePair(text.charAt(i), text.charAt(i + 1))) {
                    return true;
                }
                i++;   // the second half of the pair
            }
        }
        return false;
    }

    /**
     * The payload as the text the row stores, refusing one that is not UTF-8: decoding it leniently would
     * replace each byte it cannot read with U+FFFD, and the row would hold valid JSON that is not what the
     * caller wrote. Whether the text is JSON is left to the database. The payload stays out of the message
     * (HLD-logging).
     */
    private static String textPayload(OutboxMessage message) {
        String text = new String(message.payload(), StandardCharsets.UTF_8);
        if (text.indexOf('\uFFFD') < 0) {
            return text;   // nothing was replaced
        }
        try {   // replaced here, or a U+FFFD the caller wrote
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(message.payload()));   // reports by default
            return text;
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(
                    "The payload is not UTF-8 text aggregateId:" + message.aggregateId().value());
        }
    }

    private void insertBatch(Connection conn, List<OutboxMessage> batch, List<String> payloads,
                             AtomicReference<List<OutboxMessage>> executing) throws SQLException {
        executing.set(batch);
        Jdbc.exec(conn, INSERT_SQL, ps -> {
            for (int i = 0; i < batch.size(); i++) {
                bind(ps, batch.get(i), payloads.get(i));
                ps.addBatch();
            }
            ps.executeBatch();
        });
        executing.set(null);
    }

    /**
     * Takes every {@link OutboxMessage#lockedWrite()} lock the batch needs, in <b>sorted aggregate id
     * order</b>, before any row in the batch is inserted — the ordering that avoids a deadlock between
     * two transactions locking the same two aggregates in different order (HLD-seq §5).
     */
    private static void lockAggregatesInOrder(Connection conn, Collection<OutboxMessage> messages) throws SQLException {
        for (String aggregateId : lockOrder(messages)) {
            lockAggregate(conn, aggregateId);
        }
    }

    /**
     * The aggregates a batch locks, each once, in the order it locks them: ascending by UTF-16 code units, the
     * order every writer in any language follows (HLD-write-side-sdks §4.6).
     */
    static SortedSet<String> lockOrder(Collection<OutboxMessage> messages) {
        SortedSet<String> aggregateIds = new TreeSet<>();
        for (OutboxMessage message : messages) {
            if (message.lockedWrite()) {
                aggregateIds.add(message.aggregateId().value());
            }
        }
        return aggregateIds;
    }

    /**
     * Tells the relay that {@code buckets} have work, in the caller's own transaction so the signal
     * lives or dies with the rows it announces (dispatch-latency §3.4). Nothing here can affect
     * delivery: a relay that is not listening, or a pooler that swallowed the subscription, only means
     * the rows are found by the next poll instead.
     *
     * <p>What it <i>can</i> do is fail, and then it fails the caller's transaction like any other
     * statement in it (the documented case being a full cluster-wide notification queue). Swallowing
     * the exception would not avoid that: a statement that errored has already poisoned the
     * transaction, so there is nothing left to save.
     */
    private void signalWakeup(Connection conn, OutboxMessage message) throws SQLException {
        if (wakeup != Wakeup.NONE) {
            signalWakeup(conn, Set.of(bucketOf(message)));
        }
    }

    private void signalWakeup(Connection conn, Set<Integer> buckets) throws SQLException {
        if (wakeup == Wakeup.NONE || buckets.isEmpty()) {
            return;
        }
        Jdbc.exec(conn, NOTIFY_SQL, ps -> {
            ps.setString(1, Wakeup.CHANNEL);
            ps.setArray(2, conn.createArrayOf("integer", buckets.toArray()));
            ps.execute();
        });
    }

    /** Distinct buckets a batch writes into — what the single notify statement is bound to. */
    private Set<Integer> bucketsOf(Collection<OutboxMessage> messages) {
        if (wakeup == Wakeup.NONE) {
            return Set.of();   // the hash is cheap, but there is no reason to run it per row for nothing
        }
        Set<Integer> buckets = new LinkedHashSet<>();
        for (OutboxMessage message : messages) {
            buckets.add(bucketOf(message));
        }
        return buckets;
    }

    /** The bucket a message lands in — the same hash {@link #bind} writes into the row. */
    private int bucketOf(OutboxMessage message) {
        return BucketHash.bucketFor(message.aggregateId().value(), bucketCount);
    }

    private static void lockAggregate(Connection conn, String aggregateId) throws SQLException {
        Jdbc.exec(conn, LOCK_AGGREGATE_SQL, ps -> {
            ps.setString(1, aggregateId);
            ps.execute();
        });
    }

    private void bind(PreparedStatement ps, OutboxMessage message, String payload) throws SQLException {
        int index = 1;
        ps.setString(index++, message.aggregateId().value());
        ps.setString(index++, message.aggregateType());
        if (message.type() == null) {
            ps.setNull(index++, Types.VARCHAR);
        } else {
            ps.setString(index++, message.type());
        }
        ps.setInt(index++, BucketHash.bucketFor(message.aggregateId().value(), bucketCount));
        if (message.hasSeq()) {
            ps.setLong(index++, message.seq());
        } else {
            ps.setNull(index++, Types.BIGINT);
        }
        ps.setString(index++, payload);
        Map<String, String> headers = effectiveHeaders(message);
        ps.setString(index++, MiniJson.writeObject(headers));
        String correlationId = truncate(headers.get(TandemHeaders.CORRELATION_ID));
        if (correlationId == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, correlationId);
        }
    }

    /**
     * Bounds an untrusted, externally-originated correlation id to the column width; {@code null} stays
     * null. Also applied to a searched value ({@link JdbcOutboxQuery}), which an operator copies in full
     * from the inbound request and must match the truncated one stored. Counted in code points, the unit
     * the column counts (HLD-write-side-sdks §4.1), so the cut never falls inside a character.
     */
    static String truncate(String correlationId) {
        return correlationId == null || correlationId.codePointCount(0, correlationId.length()) <= MAX_CORRELATION_ID_LENGTH
                ? correlationId
                : correlationId.substring(0, correlationId.offsetByCodePoints(0, MAX_CORRELATION_ID_LENGTH));
    }

    /**
     * The headers actually stored: the message headers with {@code contentType} folded into
     * {@code headers["content-type"]} (the typed field is the single source of truth — it overrides
     * any {@code content-type} already in the map, and an empty one counts as not set), plus any
     * trace/correlation context captured from {@link #tracePropagator} for a key not already present:
     * an explicit header the caller set is never overwritten by captured context (LLD-jdbc §2,
     * HLD-tracing.md §5).
     *
     * <p>Also the source of the {@code correlation_id} column: whatever ends up under
     * {@code headers["correlation-id"]} here is copied into it, so the column can never disagree with
     * the header that actually reaches Kafka.
     */
    private Map<String, String> effectiveHeaders(OutboxMessage message) {
        Map<String, String> headers = new LinkedHashMap<>(message.headers());
        if (message.contentType() != null && !message.contentType().isEmpty()) {
            headers.put(TandemHeaders.CONTENT_TYPE, message.contentType());
        }
        if (tracePropagator.isEnabled()) {
            for (Map.Entry<String, String> captured : tracePropagator.capture().entrySet()) {
                headers.putIfAbsent(captured.getKey(), captured.getValue());
            }
        }
        return headers;
    }

    /**
     * A failed batch names an event only when it can be sure which one failed: a driver reports a failed
     * batch as a whole (PostgreSQL marks every statement {@code EXECUTE_FAILED} wherever the failure
     * was), so the event bound last is not necessarily the one at fault. Sure means the batch held that
     * one event, or the batch itself repeats an {@code (aggregate_id, seq)}. Otherwise the failure names
     * the batch; the TRACE line {@link #traceFailure} writes maps the driver's batch entry to its event.
     */
    private static OutboxInsertException translateBatch(SQLException e, List<OutboxMessage> batch) {
        if (batch != null && batch.size() == 1) {
            return translate(e, batch.get(0));
        }
        boolean duplicate = SQLSTATE_UNIQUE_VIOLATION.equals(e.getSQLState());
        if (duplicate && batch != null) {
            OutboxMessage repeated = repeatedWithin(batch);
            if (repeated != null) {
                return translate(e, repeated);
            }
        }
        String where = batch == null
                ? "the outbox batch"
                : "one of the " + batch.size() + " events of an outbox batch";
        return duplicate
                ? new DuplicateSeqException("duplicate (aggregate_id, seq) in " + where + sqlStateOf(e), withheld(e))
                : new OutboxInsertException("failed to insert " + where + sqlStateOf(e), withheld(e));
    }

    /** The first event repeating the {@code (aggregate_id, seq)} of an earlier one in the same batch. */
    private static OutboxMessage repeatedWithin(List<OutboxMessage> batch) {
        Set<String> seen = new HashSet<>();
        for (OutboxMessage message : batch) {
            if (message.hasSeq() && !seen.add(message.aggregateId().value() + '\u0000' + message.seq())) {
                return message;
            }
        }
        return null;
    }

    private static OutboxInsertException translate(SQLException e, OutboxMessage message) {
        String aggregate = message == null ? "?" : message.aggregateId().toString();
        // An unsequenced row renders as "none" rather than a number: there is nothing to point at.
        String seq = message == null ? "?" : seqOf(message);
        if (SQLSTATE_UNIQUE_VIOLATION.equals(e.getSQLState())) {
            return new DuplicateSeqException(
                    "duplicate (aggregate_id, seq) = (" + aggregate + ", " + seq + ')' + sqlStateOf(e), withheld(e));
        }
        return new OutboxInsertException("failed to insert outbox row for (aggregate_id, seq) = ("
                + aggregate + ", " + seq + ')' + sqlStateOf(e), withheld(e));
    }

    private static String seqOf(OutboxMessage message) {
        return message.hasSeq() ? Long.toString(message.seq()) : "none";
    }

    private static String sqlStateOf(SQLException e) {
        return "; SQLState " + e.getSQLState();
    }

    /**
     * The driver's exception without its text, which is all an application gets as the cause. A driver
     * quotes bound values in it (PostgreSQL prints a failed batch entry's whole statement, and a JSON
     * error's context quotes the payload), so attached as it is, every application that logs the failure
     * would log event bodies (HLD-logging). The SQLState and vendor code say what failed, and the stack
     * trace where.
     */
    private static SQLException withheld(SQLException e) {
        SQLException withheld = new SQLException(
                "driver message withheld: it can contain bound values", e.getSQLState(), e.getErrorCode());
        withheld.setStackTrace(e.getStackTrace());
        return withheld;
    }

    /**
     * One {@code TRACE} line for the failure and one per event it may concern, carrying what locates the
     * event and nothing it holds: the driver's batch entry index, which the exception cannot name with
     * certainty, is mapped here to the event's identifiers by its position (LLD-jdbc §2).
     */
    private static void traceFailure(SQLException e, List<OutboxMessage> events) {
        if (!LOG.isLoggable(Level.TRACE)) {
            return;
        }
        for (String line : failureTrace(e, events)) {
            LOG.log(Level.TRACE, line);
        }
    }

    /** The lines {@link #traceFailure} writes, built without a logger so their content can be pinned. */
    static List<String> failureTrace(SQLException e, List<OutboxMessage> events) {
        String message = e.getMessage() == null ? "" : e.getMessage();
        Matcher entry = BATCH_ENTRY.matcher(message);
        Matcher constraint = CONSTRAINT.matcher(message);
        List<String> lines = new ArrayList<>();
        lines.add("Outbox insert failed sqlState:" + e.getSQLState() + ", vendorCode:" + e.getErrorCode()
                + ", events:" + (events == null ? "?" : events.size())
                + ", batchEntry:" + (entry.find() ? entry.group(1) : "?")
                + ", constraint:" + (constraint.find() ? constraint.group(1) : "?"));
        if (events != null) {
            for (int i = 0; i < events.size(); i++) {
                OutboxMessage event = events.get(i);
                lines.add("Outbox insert failed for event batchEntry:" + i
                        + ", aggregateId:" + event.aggregateId().value()
                        + ", seq:" + seqOf(event)
                        + ", payloadBytes:" + event.payload().length
                        + ", headerNames:" + event.headers().keySet());
            }
        }
        return lines;
    }

    /** Builds a {@link JdbcOutboxRepository} with optional collaborators (HLD-api-stability §4.3). */
    public static final class Builder {
        private final DataSource dataSource;
        private final int bucketCount;
        private TracePropagator tracePropagator = TracePropagator.NOOP;
        private Wakeup wakeup = Wakeup.NONE;

        private Builder(DataSource dataSource, int bucketCount) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
            this.bucketCount = RelayConfig.boundedBucketCount(bucketCount);
        }

        /**
         * Captures trace and correlation headers at insert time when {@link TracePropagator#isEnabled()}
         * (HLD-tracing.md §5). Default {@link TracePropagator#NOOP}.
         */
        public Builder tracePropagator(TracePropagator tracePropagator) {
            this.tracePropagator = Objects.requireNonNull(tracePropagator, "tracePropagator");
            return this;
        }

        /**
         * Whether each insert also signals the relay that the buckets it wrote have work
         * ({@link Wakeup#PG_NOTIFY}). Default {@link Wakeup#NONE}: discovery is the relay's poll loop.
         * The relay must listen for the same mechanism, or the signal is never consumed.
         */
        public Builder wakeup(Wakeup wakeup) {
            this.wakeup = Objects.requireNonNull(wakeup, "wakeup");
            return this;
        }

        public JdbcOutboxRepository build() {
            return new JdbcOutboxRepository(this);
        }
    }
}
