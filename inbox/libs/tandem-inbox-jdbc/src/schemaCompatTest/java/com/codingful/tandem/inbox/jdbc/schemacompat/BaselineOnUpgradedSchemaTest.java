package com.codingful.tandem.inbox.jdbc.schemacompat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import com.codingful.tandem.inbox.core.MarkSummary;
import com.codingful.tandem.inbox.core.Operation;
import com.codingful.tandem.inbox.core.OperationKind;
import com.codingful.tandem.inbox.core.Position;
import com.codingful.tandem.inbox.jdbc.JdbcMarkAdminStore;
import com.codingful.tandem.inbox.jdbc.JdbcMarkStore;
import com.codingful.tandem.inbox.jdbc.JdbcTransactions;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import javax.sql.DataSource;
import liquibase.Scope;
import liquibase.analytics.configuration.AnalyticsArgs;
import liquibase.command.CommandScope;
import liquibase.command.core.UpdateCommandStep;
import liquibase.command.core.helpers.DbUrlConnectionArgumentsCommandStep;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.resource.DirectoryResourceAccessor;
import liquibase.resource.ResourceAccessor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The schema compatibility scenario on PostgreSQL (LLD-release §3.1), compiled and run against the baseline
 * release of {@code tandem-inbox-jdbc}: does the current changelog apply to a database the baseline populated, and
 * does the baseline still work once it has.
 *
 * <p>The setup starts PostgreSQL, applies the changelog the baseline jar ships (phase 1) and has the baseline
 * write marks and operations (phase 2). Every test method is one step of phase 3 (the upgrade) or phase 4 (the
 * baseline on the upgraded schema), run in order. {@code schemaCompatTest} tells the two apart: a declared break
 * accepts the failure of a step, never one of the setup, which JUnit reports against the class.
 *
 * <p>Only API the baseline has may appear here. Each step that writes uses a consumer name of its own, except the
 * steps on the rows written before the upgrade.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class BaselineOnUpgradedSchemaTest {

    /** The changelog's path inside the {@code tandem-inbox-jdbc} jar, the one applications point Liquibase at. */
    private static final String CHANGELOG = "tandem/inbox/schema/postgres/changelog/db.changelog-master.xml";

    /** Where the task hands over the module's processed resources, which hold the current changelog. */
    private static final String CURRENT_RESOURCES_PROPERTY = "tandem.inbox.schema-compat.current-resources";

    /**
     * The image of {@code TandemInboxTestContainer}, restated because no project of the build is on this source
     * set's classpath.
     */
    private static final String POSTGRES_IMAGE =
            System.getProperty("tandem.inbox.test.postgres.image", "postgres:16-alpine");

    /** Every column the baseline knows, so a column added since does not count as a difference. */
    private static final String MARK_ROWS = "SELECT (consumer, source, stream, aggregate_id, mark, recent_ids,"
            + " skipped_ids, last_partition, last_offset, updated_at)::text FROM tandem_inbox_mark"
            + " ORDER BY consumer, source, stream, aggregate_id";
    private static final String OPERATION_ROWS = "SELECT (id, kind, consumer, source, stream, aggregate_id, event_id,"
            + " mark_before, mark_after, marks_changed, operator, reason, performed_at)::text"
            + " FROM tandem_inbox_operation ORDER BY id";
    private static final String CHANGESETS =
            "SELECT (filename, id, author, md5sum)::text FROM databasechangelog ORDER BY orderexecuted";

    private static final int WINDOW = 3;
    private static final int LIMIT = 100;
    /** Ids and offsets beyond 32 bits and values as long as the API accepts: a narrower column refuses them. */
    private static final long BASE = 5_000_000_000L;
    private static final int PARTITION = 70_000;
    private static final String SOURCE = longest("orders-service");
    private static final String STREAM = longest("orders");
    private static final String OTHER_STREAM = "returns";
    private static final Audit AUDIT = new Audit(longest("operator"), "r".repeat(Audit.MAX_REASON));

    private static final String BEFORE = longest("before-the-upgrade");
    /** A second consumer of the same events, so the same aggregates, positions and ids are there twice. */
    private static final String BESIDE = "beside";
    private static final String REMOVED = "removed-before-the-upgrade";

    private static final MarkKey APPLIED = key(STREAM, longest("applied"));
    private static final MarkKey UNPOSITIONED = key(STREAM, "unpositioned");
    private static final MarkKey SKIPPED_AHEAD = key(STREAM, "skipped-ahead");
    private static final MarkKey ONLY_SKIPPED = key(STREAM, "only-skipped");
    private static final MarkKey RESET = key(STREAM, "reset");
    private static final List<MarkKey> WRITTEN_BEFORE =
            List.of(APPLIED, UNPOSITIONED, SKIPPED_AHEAD, ONLY_SKIPPED, RESET);

    private PostgreSQLContainer<?> postgres;
    private DataSource dataSource;
    private JdbcTransactions transactions;
    private JdbcMarkStore store;
    private JdbcMarkAdminStore admin;
    private List<Mark> marksBefore;
    private List<Operation> operationsBefore;
    private boolean upgraded;

    @BeforeAll
    void startPostgresWithTheBaselineSchemaAndRows() throws Exception {
        postgres = new PostgreSQLContainer<>(
                DockerImageName.parse(POSTGRES_IMAGE).asCompatibleSubstituteFor("postgres"));
        postgres.start();
        PGSimpleDataSource source = new PGSimpleDataSource();
        source.setUrl(postgres.getJdbcUrl());
        source.setUser(postgres.getUsername());
        source.setPassword(postgres.getPassword());
        dataSource = source;
        transactions = new JdbcTransactions(dataSource);
        store = new JdbcMarkStore(transactions);
        admin = new JdbcMarkAdminStore(transactions);

        // Phase 1: the changelog the baseline jar ships, at the path applications reference it by.
        update(new ClassLoaderResourceAccessor(getClass().getClassLoader()));

        // Phase 2: one aggregate per shape a mark can have, and one operation per kind and shape.
        for (String consumer : List.of(BEFORE, BESIDE)) {
            for (long id = BASE; id <= BASE + WINDOW; id++) {
                assertApplied(consumer, APPLIED, id);
            }
        }
        assertThat(inTransaction(() -> store.advance(BEFORE, event(UNPOSITIONED, 1, null), WINDOW)).advanced()).isTrue();
        assertApplied(BEFORE, SKIPPED_AHEAD, 1);
        skip(BEFORE, SKIPPED_AHEAD, 3);
        skip(BEFORE, ONLY_SKIPPED, 2);
        assertApplied(BEFORE, RESET, 1);
        assertApplied(BEFORE, RESET, 2);
        assertThat(reset(MarkSelector.aggregate(BEFORE, RESET), 1)).isEqualTo(1);
        // A bulk operation and a delete leave NULL in the columns that name one aggregate.
        assertThat(reset(MarkSelector.source(BEFORE, SOURCE), BASE + WINDOW)).isZero();
        assertApplied(REMOVED, APPLIED, 1);
        assertThat(delete(REMOVED)).isEqualTo(1);

        marksBefore = marks(BEFORE);
        operationsBefore = operations(BEFORE);
        assertThat(operationsBefore).hasSize(4);
    }

    @AfterAll
    void stopPostgres() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    @Order(1)
    void GIVEN_a_database_the_baseline_populated_WHEN_the_current_changelog_is_applied_THEN_it_upgrades_it_and_keeps_every_row()
            throws Exception {
        List<String> markRows = rows(MARK_ROWS);
        List<String> operationRows = rows(OPERATION_ROWS);
        List<String> changesets = rows(CHANGESETS);

        update(new DirectoryResourceAccessor(currentResources()));
        upgraded = true;

        assertThat(rows(CHANGESETS)).startsWith(changesets.toArray(String[]::new));
        assertThat(rows(MARK_ROWS)).isEqualTo(markRows);
        assertThat(rows(OPERATION_ROWS)).isEqualTo(operationRows);
    }

    @Test
    @Order(2)
    void GIVEN_the_upgraded_schema_WHEN_the_baseline_starts_THEN_it_accepts_its_version() {
        requireUpgrade();

        assertThatCode(() -> run(new JdbcMarkStore(transactions)::checkSchema)).doesNotThrowAnyException();
        assertThat(inTransaction(() -> new JdbcMarkAdminStore(transactions).count(BEFORE)))
                .isEqualTo(WRITTEN_BEFORE.size());
    }

    @Test
    @Order(3)
    void GIVEN_marks_written_before_the_upgrade_WHEN_the_baseline_reads_them_THEN_they_are_as_it_wrote_them() {
        requireUpgrade();

        assertThat(marks(BEFORE)).isEqualTo(marksBefore);
        assertThat(operations(BEFORE)).isEqualTo(operationsBefore);
        assertThat(operations(REMOVED)).singleElement().satisfies(operation -> {
            assertThat(operation.kind()).isEqualTo(OperationKind.DELETE);
            assertThat(operation.source()).isNull();
            assertThat(operation.marksChanged()).isEqualTo(1);
        });
    }

    @Test
    @Order(4)
    void GIVEN_marks_written_before_the_upgrade_WHEN_events_arrive_THEN_new_ones_are_applied_and_known_ones_refused() {
        requireUpgrade();

        assertRefused(BEFORE, APPLIED, BASE + WINDOW);
        assertApplied(BEFORE, APPLIED, BASE + WINDOW + 1);
        Mark applied = mark(BEFORE, APPLIED);
        assertThat(applied.mark()).isEqualTo(BASE + WINDOW + 1);
        assertThat(applied.recentIds()).containsExactly(BASE + WINDOW + 1, BASE + WINDOW, BASE + WINDOW - 1);
        assertThat(applied.position()).isEqualTo(position(BASE + WINDOW + 1));

        assertApplied(BEFORE, UNPOSITIONED, 2);
        assertRefused(BEFORE, SKIPPED_AHEAD, 3);
        assertApplied(BEFORE, SKIPPED_AHEAD, 2);
        assertRefused(BEFORE, ONLY_SKIPPED, 2);
        assertApplied(BEFORE, ONLY_SKIPPED, 1);
        assertRefused(BEFORE, RESET, 1);
        assertApplied(BEFORE, RESET, 2);
        assertThat(mark(BESIDE, APPLIED).mark()).isEqualTo(BASE + WINDOW);
    }

    @Test
    @Order(5)
    void GIVEN_marks_written_before_the_upgrade_WHEN_an_operator_acts_on_them_THEN_each_operation_changes_them_and_is_recorded() {
        requireUpgrade();

        skip(BEFORE, UNPOSITIONED, 5);
        assertThat(mark(BEFORE, UNPOSITIONED).skippedIds()).containsExactly(5L);
        assertThat(reset(MarkSelector.aggregate(BEFORE, APPLIED), BASE + 1)).isEqualTo(1);
        assertThat(mark(BEFORE, APPLIED).mark()).isEqualTo(BASE + 1);
        assertApplied(BEFORE, APPLIED, BASE + 2);
        assertThat(delete(BEFORE)).isEqualTo(WRITTEN_BEFORE.size());

        List<Operation> operations = operations(BEFORE);
        assertThat(operations).extracting(Operation::kind)
                .startsWith(OperationKind.DELETE, OperationKind.RESET, OperationKind.SKIP);
        assertThat(operations.subList(3, operations.size())).isEqualTo(operationsBefore);
        assertThat(count(BEFORE)).isZero();
        assertThat(count(BESIDE)).isEqualTo(1);
    }

    @Test
    @Order(6)
    void GIVEN_the_upgraded_schema_WHEN_an_aggregate_sends_its_first_events_THEN_each_is_applied_once() {
        requireUpgrade();
        String consumer = "first-events";

        assertApplied(consumer, APPLIED, BASE);
        assertRefused(consumer, APPLIED, BASE);
        assertThat(inTransaction(() -> store.advance(consumer, event(UNPOSITIONED, 1, null), WINDOW)).advanced()).isTrue();

        Mark applied = mark(consumer, APPLIED);
        assertThat(applied.mark()).isEqualTo(BASE);
        assertThat(applied.recentIds()).containsExactly(BASE);
        assertThat(applied.skippedIds()).isEmpty();
        assertThat(applied.position()).isEqualTo(position(BASE));
        assertThat(mark(consumer, UNPOSITIONED).position()).isNull();
    }

    @Test
    @Order(7)
    void GIVEN_the_upgraded_schema_WHEN_an_operator_skips_an_event_THEN_it_is_refused_and_the_others_are_applied() {
        requireUpgrade();
        String consumer = "skips";
        assertApplied(consumer, SKIPPED_AHEAD, BASE);

        Mark ahead = skip(consumer, SKIPPED_AHEAD, BASE + 2);
        Mark only = skip(consumer, ONLY_SKIPPED, BASE);

        assertThat(ahead.mark()).isEqualTo(BASE);
        assertThat(ahead.skippedIds()).containsExactly(BASE + 2);
        assertThat(ahead.recentIds()).containsExactly(BASE + 2, BASE);
        assertThat(only.mark()).isZero();
        assertThat(only.skippedIds()).containsExactly(BASE);
        assertThat(only.position()).isNull();
        assertRefused(consumer, SKIPPED_AHEAD, BASE + 2);
        assertApplied(consumer, SKIPPED_AHEAD, BASE + 1);
        assertRefused(consumer, ONLY_SKIPPED, BASE);
    }

    @Test
    @Order(8)
    void GIVEN_the_upgraded_schema_WHEN_an_operator_resets_marks_THEN_only_the_selected_ones_above_the_target_go_back() {
        requireUpgrade();
        String consumer = "resets";
        MarkKey elsewhere = key(OTHER_STREAM, "applied");
        for (MarkKey key : List.of(APPLIED, RESET, elsewhere)) {
            assertApplied(consumer, key, 1);
            assertApplied(consumer, key, 5);
        }
        // Its mark is below every target: only the id skipped ahead of it puts it in the selection.
        assertApplied(consumer, SKIPPED_AHEAD, 1);
        skip(consumer, SKIPPED_AHEAD, 5);

        assertReset(MarkSelector.aggregate(consumer, APPLIED), 3, 1);
        assertReset(MarkSelector.stream(consumer, SOURCE, STREAM), 3, 2);
        assertReset(MarkSelector.source(consumer, SOURCE), 3, 1);

        for (MarkKey key : List.of(APPLIED, RESET, elsewhere)) {
            Mark mark = mark(consumer, key);
            assertThat(mark.mark()).isEqualTo(3);
            assertThat(mark.recentIds()).containsExactly(1L);
            assertThat(mark.position()).isNull();
            assertApplied(consumer, key, 5);
        }
        Mark skipped = mark(consumer, SKIPPED_AHEAD);
        assertThat(skipped.mark()).isEqualTo(1);
        assertThat(skipped.skippedIds()).isEmpty();
        assertThat(skipped.position()).isEqualTo(position(1));
        assertApplied(consumer, SKIPPED_AHEAD, 5);
    }

    @Test
    @Order(9)
    void GIVEN_the_upgraded_schema_WHEN_the_operations_are_read_THEN_they_come_newest_first_by_page_as_recorded() {
        requireUpgrade();
        String consumer = "operations";
        assertApplied(consumer, APPLIED, BASE);
        skip(consumer, APPLIED, BASE + 1);
        reset(MarkSelector.stream(consumer, SOURCE, STREAM), BASE - 1);
        delete(consumer);

        List<Operation> operations = operations(consumer);
        assertThat(operations).hasSize(3).allSatisfy(operation -> {
            assertThat(operation.consumer()).isEqualTo(consumer);
            assertThat(operation.operator()).isEqualTo(AUDIT.operator());
            assertThat(operation.reason()).isEqualTo(AUDIT.reason());
            assertThat(operation.marksChanged()).isEqualTo(1);
        });
        Operation delete = operations.get(0);
        Operation reset = operations.get(1);
        Operation skip = operations.get(2);
        assertThat(delete.kind()).isEqualTo(OperationKind.DELETE);
        assertThat(delete.stream()).isNull();
        assertThat(reset.kind()).isEqualTo(OperationKind.RESET);
        assertThat(reset.stream()).isEqualTo(STREAM);
        assertThat(reset.aggregateId()).isNull();
        assertThat(reset.eventId()).isEqualTo(BASE);
        assertThat(reset.markBefore()).isNull();
        assertThat(reset.markAfter()).isEqualTo(BASE - 1);
        assertThat(skip.kind()).isEqualTo(OperationKind.SKIP);
        assertThat(skip.source()).isEqualTo(SOURCE);
        assertThat(skip.aggregateId()).isEqualTo(APPLIED.aggregateId());
        assertThat(skip.eventId()).isEqualTo(BASE + 1);
        assertThat(skip.markBefore()).isEqualTo(BASE);
        assertThat(skip.markAfter()).isEqualTo(BASE);
        assertThat(inTransaction(() -> admin.operations(consumer, delete.id(), 1))).containsExactly(reset);
    }

    @Test
    @Order(10)
    void GIVEN_the_upgraded_schema_WHEN_the_progress_is_read_THEN_it_counts_the_marks_and_tells_an_event_from_a_skip() {
        requireUpgrade();
        String consumer = "progress";
        MarkKey elsewhere = key(OTHER_STREAM, "applied");
        assertApplied(consumer, APPLIED, BASE);
        assertApplied(consumer, SKIPPED_AHEAD, BASE + 1);
        assertApplied(consumer, elsewhere, 1);
        // The latest write of this mark is a skip, which is not an event applied.
        skip(consumer, SKIPPED_AHEAD, BASE + 2);
        Mark applied = mark(consumer, APPLIED);
        Mark skipped = mark(consumer, SKIPPED_AHEAD);
        Mark other = mark(consumer, elsewhere);

        assertThat(inTransaction(() -> admin.lastWrite(MarkSelector.aggregate(consumer, APPLIED))))
                .contains(applied.updatedAt());
        assertThat(inTransaction(() -> admin.lastWrite(MarkSelector.stream(consumer, SOURCE, OTHER_STREAM))))
                .contains(other.updatedAt());
        assertThat(inTransaction(() -> admin.lastWrite(MarkSelector.source(consumer, SOURCE))))
                .contains(skipped.updatedAt());
        assertThat(inTransaction(() -> admin.lastWrite(consumer))).contains(skipped.updatedAt());

        MarkSummary summary = inTransaction(() -> admin.summary(consumer));
        assertThat(summary.marks()).isEqualTo(3);
        assertThat(summary.writtenRecently()).isEqualTo(3);
        assertThat(summary.lastWrite()).isEqualTo(skipped.updatedAt());
        assertThat(summary.streams()).extracting(MarkSummary.StreamMarks::stream).containsExactly(STREAM, OTHER_STREAM);
        assertThat(summary.streams().get(0).partitions()).containsExactly(
                new MarkSummary.PartitionOffset(PARTITION, position(BASE + 1).offset(), applied.updatedAt()));

        assertThat(inTransaction(() -> admin.lastWrite("unknown"))).isEmpty();
        assertThat(inTransaction(() -> admin.summary("unknown")).marks()).isZero();
    }

    // ---------------------------------------------------------------------------------------------------
    // Calls through the baseline adapter, each in a transaction of its own.
    // ---------------------------------------------------------------------------------------------------

    private void assertApplied(String consumer, MarkKey key, long id) {
        assertThat(advance(consumer, key, id).advanced()).as("event %d of %s applied", id, key).isTrue();
    }

    private void assertRefused(String consumer, MarkKey key, long id) {
        Mark before = mark(consumer, key);
        Advance advance = advance(consumer, key, id);
        assertThat(advance.advanced()).as("event %d of %s applied", id, key).isFalse();
        assertThat(advance.found()).isEqualTo(before);
        assertThat(mark(consumer, key)).isEqualTo(before);
    }

    /** The dry run announces what the reset then changes. */
    private void assertReset(MarkSelector selector, long mark, long changed) {
        assertThat(inTransaction(() -> admin.countAbove(selector, mark))).isEqualTo(changed);
        assertThat(reset(selector, mark)).isEqualTo(changed);
        assertThat(inTransaction(() -> admin.countAbove(selector, mark))).isZero();
    }

    private Advance advance(String consumer, MarkKey key, long id) {
        return inTransaction(() -> store.advance(consumer, event(key, id, position(id)), WINDOW));
    }

    private Mark skip(String consumer, MarkKey key, long id) {
        return inTransaction(() -> admin.skip(consumer, key, id, WINDOW, AUDIT));
    }

    private long reset(MarkSelector selector, long mark) {
        return inTransaction(() -> admin.reset(selector, mark, AUDIT));
    }

    private long delete(String consumer) {
        return inTransaction(() -> admin.delete(consumer, AUDIT));
    }

    private long count(String consumer) {
        return inTransaction(() -> admin.count(consumer));
    }

    private List<Operation> operations(String consumer) {
        return inTransaction(() -> admin.operations(consumer, Long.MAX_VALUE, LIMIT));
    }

    private List<Mark> marks(String consumer) {
        return WRITTEN_BEFORE.stream().map(key -> mark(consumer, key)).toList();
    }

    private Mark mark(String consumer, MarkKey key) {
        Mark mark = inTransaction(() -> store.find(consumer, key)).orElseThrow();
        assertThat(inTransaction(() -> admin.find(consumer, key))).contains(mark);
        return mark;
    }

    private void run(Runnable work) {
        inTransaction(() -> {
            work.run();
            return null;
        });
    }

    private <T> T inTransaction(Supplier<T> work) {
        try {
            return transactions.call(connection -> work.get());
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static InboxEvent event(MarkKey key, long id, Position position) {
        return InboxEvent.of(key.source(), id, key.aggregateId(), key.stream(), position);
    }

    private static Position position(long id) {
        return new Position(PARTITION, BASE + id);
    }

    private static MarkKey key(String stream, String aggregateId) {
        return new MarkKey(SOURCE, stream, aggregateId);
    }

    /** {@code name} filled up to the 255 characters the API accepts. */
    private static String longest(String name) {
        return name + "-".repeat(255 - name.length());
    }

    // ---------------------------------------------------------------------------------------------------
    // The database.
    // ---------------------------------------------------------------------------------------------------

    private List<String> rows(String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            List<String> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getString(1));
            }
            assertThat(rows).isNotEmpty();
            return rows;
        }
    }

    /** Applies the changelog at {@link #CHANGELOG}, as {@code resources} hold it, then closes them. */
    private void update(ResourceAccessor resources) throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            Database database = DatabaseFactory.getInstance()
                    .findCorrectDatabaseImplementation(new JdbcConnection(connection));
            Map<String, Object> scope = Map.of(Scope.Attr.resourceAccessor.name(), resources,
                    AnalyticsArgs.ENABLED.getKey(), false);
            Scope.child(scope, () -> {
                new CommandScope(UpdateCommandStep.COMMAND_NAME)
                        .addArgumentValue(DbUrlConnectionArgumentsCommandStep.DATABASE_ARG, database)
                        .addArgumentValue(UpdateCommandStep.CHANGELOG_FILE_ARG, CHANGELOG)
                        .execute();
            });
        } finally {
            resources.close();
        }
    }

    private static Path currentResources() {
        String directory = System.getProperty(CURRENT_RESOURCES_PROPERTY);
        assertThat(directory).as("system property %s", CURRENT_RESOURCES_PROPERTY).isNotBlank();
        return Path.of(directory);
    }

    private void requireUpgrade() {
        Assumptions.assumeTrue(upgraded, "the current changelog did not apply to the baseline's database");
    }
}
