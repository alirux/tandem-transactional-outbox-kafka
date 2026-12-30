package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.inbox.core.Advance;
import com.codingful.tandem.inbox.core.Audit;
import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.core.MarkKey;
import com.codingful.tandem.inbox.core.MarkSelector;
import java.sql.Connection;
import java.util.List;
import java.util.Optional;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** One mark per aggregate whatever its names contain, or a refusal: never the mark of another (LLD-mysql §3). */
@Tag("integration")
class MySqlKeysIT {

    private static final String NOT_STRICT = "sessionVariables=sql_mode=''";
    private static final Audit AUDIT = new Audit("test", "MySqlKeysIT");

    @BeforeEach
    void emptyTheTables() throws Exception {
        MySqlTestDatabase.emptyTheTables();
    }

    @Test
    void GIVEN_names_that_differ_by_case_accent_or_trailing_space_WHEN_the_same_event_id_arrives_for_each_THEN_each_is_applied()
            throws Exception {
        try (Connection connection = MySqlTestDatabase.connect()) {
            for (String name : List.of("cafe", "Cafe", "caf\u00e9", "cafe ")) {
                assertThat(advance(connection, "c", "s", "t", name).advanced()).as("aggregate '%s'", name).isTrue();
                assertThat(advance(connection, name, "s", "t", "a").advanced()).as("consumer '%s'", name).isTrue();
            }
        }
    }

    @Test
    void GIVEN_western_letters_in_the_source_and_the_stream_WHEN_an_event_is_applied_THEN_its_mark_is_found()
            throws Exception {
        MarkKey key = new MarkKey("/qualit\u00e0", "\u20ac-orders", "a");
        try (Connection connection = MySqlTestDatabase.connect()) {
            assertThat(advance(connection, "c", key.source(), key.stream(), "a").advanced()).isTrue();
            assertThat(advance(connection, "c", key.source(), key.stream(), "a").advanced()).isFalse();
            assertThat(find(connection, key)).isPresent();
            assertThat(find(connection, new MarkKey("/qualita", key.stream(), "a"))).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/\u0142\u00f3d\u017a", "/\u043c\u043e\u0441\u043a\u0432\u0430", "/\uD83D\uDE00", "/\u0081", "orders "})
    void GIVEN_a_name_the_database_would_change_WHEN_it_is_used_THEN_it_is_refused_naming_the_field(String name)
            throws Exception {
        for (String mode : new String[] {"useAffectedRows=false", NOT_STRICT}) {
            try (Connection connection = MySqlTestDatabase.connect(mode)) {
                assertThatThrownBy(() -> advance(connection, "c", name, "t", "a"))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("source");
                assertThatThrownBy(() -> advance(connection, "c", "s", name, "a"))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("stream");
                assertThatThrownBy(() -> find(connection, new MarkKey(name, "t", "a")))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith("source");
                assertThat(find(connection, new MarkKey("s", "t", "a"))).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/\u0142\u00f3d\u017a", "orders "})
    void GIVEN_a_name_the_database_would_change_WHEN_an_operation_uses_it_THEN_it_is_refused_and_not_recorded(String name)
            throws Exception {
        MarkSelector source = MarkSelector.source("c", name);
        MarkSelector stream = MarkSelector.stream("c", "s", name);
        try (Connection connection = MySqlTestDatabase.connect(NOT_STRICT)) {
            JdbcMarkAdminStore admin = new JdbcMarkAdminStore(new FixedConnection(connection), new MySqlEngine());
            assertRefused("source", () -> admin.find("c", new MarkKey(name, "t", "a")));
            assertRefused("stream", () -> admin.skip("c", new MarkKey("s", name, "a"), 1, 8, AUDIT));
            assertRefused("source", () -> admin.reset(source, 1, AUDIT));
            assertRefused("stream", () -> admin.reset(stream, 1, AUDIT));
            assertRefused("stream", () -> admin.reset(
                    MarkSelector.aggregate("c", new MarkKey("s", name, "a")), 1, AUDIT));
            assertRefused("source", () -> admin.countAbove(source, 1));
            assertRefused("stream", () -> admin.lastWrite(stream));

            assertThat(admin.operations("c", Long.MAX_VALUE, 10)).isEmpty();
            assertThat(admin.count("c")).isZero();
        }
    }

    private static void assertRefused(String field, ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith(field);
    }

    private static Advance advance(Connection connection, String consumer, String source, String stream,
            String aggregate) {
        return new JdbcMarkStore(new FixedConnection(connection), new MySqlEngine())
                .advance(consumer, InboxEvent.of(source, 1, aggregate, stream, null), 8);
    }

    private static Optional<Mark> find(Connection connection, MarkKey key) {
        return new JdbcMarkStore(new FixedConnection(connection), new MySqlEngine()).find("c", key);
    }
}
