package com.codingful.tandem.inbox.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.inbox.core.Advance;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link AbstractConditionalWriteConcurrencyIT} on MySQL, at the isolation level recommended and at the default one
 * (LLD-mysql §4, §7), with what a handler sees after a wait.
 */
@ParameterizedClass
@ValueSource(ints = {Connection.TRANSACTION_READ_COMMITTED, Connection.TRANSACTION_REPEATABLE_READ})
@Tag("mysql")
class MySqlConditionalWriteIT extends AbstractConditionalWriteConcurrencyIT {

    MySqlConditionalWriteIT(int isolation) {
        super(new MySqlDatabase(isolation));
    }

    /** The first use of the store is the case that a schema check before the write would break. */
    @Test
    void GIVEN_a_consumer_that_waited_for_another_WHEN_its_handler_reads_THEN_it_sees_the_effects_of_the_other()
            throws Exception {
        database.createTheEffectTable();
        try (Connection a = database.begin(); Connection b = database.begin()) {
            assertThat(advance(a, 5).advanced()).isTrue();
            try (Statement statement = a.createStatement()) {
                statement.executeUpdate("INSERT INTO effect (aggregate_id, id) VALUES ('order-1', 5)");
            }
            Future<Advance> second = whileBlocked(b, () -> advance(b, 6));
            a.commit();
            assertThat(second.get(10, TimeUnit.SECONDS).advanced()).isTrue();

            try (Statement statement = b.createStatement();
                 ResultSet rs = statement.executeQuery("SELECT id FROM effect")) {
                assertThat(rs.next()).as("the effect of event 5 is visible").isTrue();
                assertThat(rs.getLong(1)).isEqualTo(5);
            }
        }
    }
}
