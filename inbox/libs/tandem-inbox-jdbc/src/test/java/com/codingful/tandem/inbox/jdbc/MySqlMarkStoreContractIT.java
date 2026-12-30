package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import com.codingful.tandem.inbox.core.InboxEvent;
import com.codingful.tandem.inbox.core.Mark;
import com.codingful.tandem.inbox.test.MarkStoreContract;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.TimeZone;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The store contract of {@code tandem-inbox-test} on MySQL, under the driver settings an application may choose:
 * they change the count of an upsert, the protocol and the session's time zone, never an outcome (LLD-mysql §8).
 */
@Tag("integration")
class MySqlMarkStoreContractIT {

    private static final String DEFAULTS = "useAffectedRows=false";
    private static final String AFFECTED_ROWS = "useAffectedRows=true";
    private static final String SERVER_STATEMENTS = "useServerPrepStmts=true";
    private static final String OTHER_TIME_ZONE = "connectionTimeZone=Asia/Tokyo&forceConnectionTimeZoneToSession=true";

    @ParameterizedTest
    @ValueSource(strings = {DEFAULTS, AFFECTED_ROWS, SERVER_STATEMENTS, OTHER_TIME_ZONE})
    void theStoreHonoursTheContract(String driverSettings) {
        JdbcTransactions tx = new JdbcTransactions(MySqlTestDatabase.dataSource(driverSettings));
        MarkStoreContract.of(new JdbcMarkStore(tx, new MySqlEngine()), new JdbcContractTransactions(tx)).verify();
    }

    /**
     * By default the driver takes the session to be in the zone of the JVM, which it is not here: the server's is UTC.
     * The JVM's zone is set explicitly, since a build machine in UTC would hide an error.
     */
    @ParameterizedTest
    @CsvSource({
        "UTC,                 " + DEFAULTS,
        "America/Los_Angeles, " + DEFAULTS,
        "America/Los_Angeles, " + SERVER_STATEMENTS,
        "UTC,                 " + OTHER_TIME_ZONE,
        "America/Los_Angeles, " + OTHER_TIME_ZONE})
    void GIVEN_an_application_and_a_session_in_any_zones_WHEN_an_event_is_applied_THEN_its_mark_tells_the_real_time(
            String applicationZone, String driverSettings) throws Exception {
        MySqlTestDatabase.emptyTheTables();
        TimeZone original = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone(ZoneId.of(applicationZone)));
        try {
            JdbcTransactions tx = new JdbcTransactions(MySqlTestDatabase.dataSource(driverSettings));
            JdbcMarkStore store = new JdbcMarkStore(tx, new MySqlEngine());
            InboxEvent event = InboxEvent.of("s", 1, "a", "t", null);
            tx.run(connection -> store.advance("c", event, 8));

            Mark mark = tx.call(connection -> store.find("c", event.key())).orElseThrow();
            assertThat(mark.updatedAt()).isCloseTo(Instant.now(), within(5, ChronoUnit.MINUTES));
        } finally {
            TimeZone.setDefault(original);
        }
    }
}
