package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.sql.SQLException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** Renders {@code schema/write-side/database-rejections.json} (LLD-write-side-vectors §4.7). */
class DatabaseRejectionVectorsIT extends AbstractPostgresIT {

    private final VectorFile file =
            VectorFile.of("database-rejections.json", DatabaseRejectionVectorsIT.class, "integrationTest");

    @Test
    void GIVEN_valid_messages_whose_rows_the_database_refuses_WHEN_they_are_written_in_order_THEN_the_one_refused_and_the_reason_match_the_vectors()
            throws SQLException {
        // The same number on another aggregate, and no number twice, are both accepted.
        add("duplicate-seq",
                VectorMessage.order().seq(1),
                VectorMessage.order().aggregateId("order-8").seq(1),
                VectorMessage.order(),
                VectorMessage.order(),
                VectorMessage.order().seq(1));
        add("payload-not-json", VectorMessage.order().payload("not json"));
        add("payload-nul-escape", VectorMessage.order().payload("{\"note\": \"a\\u0000b\"}"));
        add("payload-number-out-of-range", VectorMessage.order().payload("{\"total\": 1e200000}"));

        file.assertMatches();
    }

    private void add(String name, VectorMessage... messages) throws SQLException {
        try (WriteTransaction transaction = new WriteTransaction(DATA_SOURCE)) {
            JdbcOutboxRepository writer = transaction.writer(256);
            for (int i = 0; i < messages.length; i++) {
                VectorMessage message = messages[i];
                OutboxInsertException refused =
                        catchThrowableOfType(OutboxInsertException.class, () -> writer.insert(message.build()));
                if (refused != null) {
                    file.add(name, object(
                            "messages", Arrays.stream(messages).map(VectorMessage::json).toList(),
                            "failing", i,
                            "sqlstate", ((SQLException) refused.getCause()).getSQLState()));
                    return;
                }
            }
        }
        throw new AssertionError("The database accepted every message of " + name);
    }
}
