package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What the MySQL baseline guarantees by itself, before any statement of the stores (LLD-mysql §6). */
@Tag("integration")
@Tag("mysql")
class MySqlBaselineIT {

    private static final int LONGEST = 255;
    private static final String CHANGELOG = "tandem/inbox/schema/mysql/changelog/";
    private static final Pattern INCLUDE = Pattern.compile("<include file=\"([^\"]+)\"");

    @BeforeEach
    void emptyTheTables() throws SQLException {
        MySqlTestDatabase.emptyTheTables();
    }

    @Test
    void GIVEN_an_empty_database_WHEN_the_baseline_is_applied_THEN_the_schema_is_at_the_version_the_library_needs()
            throws SQLException {
        try (Connection connection = MySqlTestDatabase.connect()) {
            assertThat(schemaVersion(connection)).isEqualTo(Schema.REQUIRED_VERSION);
        }
    }

    /** What Flyway does with the files an application copies into its migrations. */
    @Test
    void GIVEN_an_empty_database_WHEN_the_files_of_the_changelog_run_as_plain_sql_THEN_the_schema_is_at_the_version_the_library_needs()
            throws Exception {
        List<String> files = INCLUDE.matcher(MySqlTestDatabase.resource(CHANGELOG + "db.changelog-master.xml"))
                .results().map(include -> include.group(1)).toList();
        assertThat(files).isNotEmpty();

        DataSource database = MySqlTestDatabase.database("plain_changelog", false);
        for (String file : files) {
            MySqlTestDatabase.run("plain_changelog", CHANGELOG + file);
        }

        try (Connection connection = database.getConnection()) {
            assertThat(schemaVersion(connection)).isEqualTo(Schema.REQUIRED_VERSION);
        }
    }

    @Test
    void GIVEN_aggregates_that_differ_by_case_accent_or_trailing_space_WHEN_each_gets_a_mark_THEN_none_is_taken_for_another()
            throws SQLException {
        List<String> aggregates = List.of("cafe", "Cafe", "caf\u00e9", "cafe ");
        for (String aggregate : aggregates) {
            insertMark("c", "s", "t", aggregate);
            insertMark(aggregate, "s", "t", "a");
        }

        assertThat(column("SELECT aggregate_id FROM tandem_inbox_mark WHERE consumer = 'c'"))
                .containsExactlyInAnyOrderElementsOf(aggregates);
        assertThat(column("SELECT consumer FROM tandem_inbox_mark WHERE aggregate_id = 'a'"))
                .containsExactlyInAnyOrderElementsOf(aggregates);
    }

    @Test
    void GIVEN_sources_that_differ_by_case_or_accent_WHEN_each_gets_a_mark_THEN_none_is_taken_for_another()
            throws SQLException {
        List<String> sources = List.of("/qualita", "/Qualita", "/qualit\u00e0", "/\u20ac");
        for (String source : sources) {
            insertMark("c", source, "t", "a");
        }

        assertThat(column("SELECT source FROM tandem_inbox_mark")).containsExactlyInAnyOrderElementsOf(sources);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/\u0142\u00f3d\u017a", "/\u043c\u043e\u0441\u043a\u0432\u0430", "/\uD83D\uDE00"})
    void GIVEN_a_source_the_column_cannot_hold_WHEN_its_mark_is_written_THEN_the_database_refuses_it(String source)
            throws SQLException {
        assertThatThrownBy(() -> insertMark("c", source, "t", "a")).isInstanceOf(SQLException.class);
        assertThat(column("SELECT source FROM tandem_inbox_mark")).isEmpty();
    }

    @Test
    void GIVEN_the_longest_key_of_the_widest_characters_WHEN_its_mark_is_written_THEN_it_is_kept_whole()
            throws SQLException {
        String wide = "\uD83D\uDE00".repeat(LONGEST);
        String narrow = "s".repeat(LONGEST);
        insertMark(wide, narrow, narrow, wide);

        assertThat(column("SELECT consumer FROM tandem_inbox_mark")).containsExactly(wide);
        assertThat(column("SELECT aggregate_id FROM tandem_inbox_mark")).containsExactly(wide);
    }

    @Test
    void GIVEN_a_session_in_another_time_zone_WHEN_an_operation_is_recorded_THEN_its_time_is_in_utc()
            throws SQLException {
        try (Connection connection = MySqlTestDatabase.connect(); Statement statement = connection.createStatement()) {
            statement.execute("SET time_zone = '+09:00'");
            statement.executeUpdate("INSERT INTO tandem_inbox_operation (kind, consumer, marks_changed, operator, reason)"
                    + " VALUES ('DELETE', 'c', 0, 'alice', 'test')");
            try (ResultSet rs = statement.executeQuery("SELECT performed_at FROM tandem_inbox_operation")) {
                rs.next();
                Instant performedAt = rs.getObject(1, LocalDateTime.class).toInstant(ZoneOffset.UTC);
                assertThat(performedAt).isCloseTo(Instant.now(), within(5, ChronoUnit.MINUTES));
            }
        }
    }

    private static int schemaVersion(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT value FROM tandem_inbox_meta WHERE `key` = 'schema_version'")) {
            assertThat(rs.next()).isTrue();
            return rs.getInt(1);
        }
    }

    private static void insertMark(String consumer, String source, String stream, String aggregate) throws SQLException {
        try (Connection connection = MySqlTestDatabase.connect();
             PreparedStatement statement = connection.prepareStatement("INSERT INTO tandem_inbox_mark"
                     + " (consumer, source, stream, aggregate_id, mark, recent_ids, updated_at, write_token)"
                     + " VALUES (?, ?, ?, ?, 1, JSON_ARRAY(1), UTC_TIMESTAMP(6), ?)")) {
            statement.setString(1, consumer);
            statement.setString(2, source);
            statement.setString(3, stream);
            statement.setString(4, aggregate);
            statement.setBytes(5, new byte[16]);
            statement.executeUpdate();
        }
    }

    private static List<String> column(String query) throws SQLException {
        List<String> values = new ArrayList<>();
        try (Connection connection = MySqlTestDatabase.connect(); Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(query)) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }
}
