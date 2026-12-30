package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Which engine a store runs on, from what the driver says of the database (LLD-mysql §2). */
class DetectedEngineTest {

    @ParameterizedTest
    @CsvSource({"MySQL, 8.4.0, 8, 4", "MySQL, 8.4.13-log, 8, 4", "MySQL, 8.5.0, 8, 5", "MySQL, 9.5.0, 9, 5", "MySQL, 10.0.1, 10, 0"})
    void GIVEN_a_supported_or_newer_mysql_WHEN_it_is_recognised_THEN_the_marks_use_its_statements(
            String product, String version, int major, int minor) {
        assertThat(DetectedEngine.of(product, version, major, minor)).isInstanceOf(MySqlEngine.class);
    }

    @ParameterizedTest
    @CsvSource({
        "MySQL,   8.0.46,                   8,  0,  MySQL 8.0.46",
        "MySQL,   8.3.0,                    8,  3,  MySQL 8.3.0",
        "MySQL,   5.7.44,                   5,  7,  MySQL 5.7.44",
        "MySQL,   5.5.5-10.11.8-MariaDB,    5,  5,  MariaDB 5.5.5-10.11.8-MariaDB",
        "MySQL,   11.8.2-MariaDB-ubu2404,   11, 8,  MariaDB 11.8.2-MariaDB-ubu2404",
        "MariaDB, 11.8.2-MariaDB,           11, 8,  MariaDB 11.8.2-MariaDB"})
    void GIVEN_a_database_the_marks_do_not_run_on_WHEN_it_is_recognised_THEN_it_is_refused_naming_what_was_found(
            String product, String version, int major, int minor, String found) {
        assertThatThrownBy(() -> DetectedEngine.of(product, version, major, minor))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining(found).hasMessageContaining("MySQL 8.4");
    }

    @ParameterizedTest
    @CsvSource({"PostgreSQL, 16.4, 16, 4", "EnterpriseDB, 8.0, 8, 0", ", , 0, 0"})
    void GIVEN_any_other_product_WHEN_it_is_recognised_THEN_the_marks_use_the_statements_of_postgresql(
            String product, String version, int major, int minor) {
        assertThat(DetectedEngine.of(product, version, major, minor)).isInstanceOf(PostgresEngine.class);
    }

    @Test
    void GIVEN_a_mysql_newer_than_the_supported_one_WHEN_it_is_recognised_THEN_one_warning_names_its_version() {
        assertThat(warnings(() -> DetectedEngine.of("MySQL", "9.5.0", 9, 5)))
                .containsExactly("MySQL version not verified, 8.4 is the supported one version:9.5.0");
        assertThat(warnings(() -> DetectedEngine.of("MySQL", "8.5.0", 8, 5)))
                .containsExactly("MySQL version not verified, 8.4 is the supported one version:8.5.0");
        assertThat(warnings(() -> DetectedEngine.of("MySQL", "8.4.13", 8, 4))).isEmpty();
    }

    private static List<String> warnings(Runnable work) {
        List<String> messages = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger("com.codingful.tandem.inbox.jdbc");
        logger.addHandler(handler);
        try {
            work.run();
        } finally {
            logger.removeHandler(handler);
        }
        return messages;
    }
}
