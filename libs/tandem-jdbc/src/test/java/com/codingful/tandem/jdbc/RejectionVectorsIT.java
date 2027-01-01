package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;

/**
 * Renders {@code schema/write-side/rejections.json} (LLD-write-side-vectors §4.3). Every case is
 * {@link VectorMessage#order()} with one field made invalid, and that message is accepted as it is, so what is
 * refused is the field the case names.
 */
class RejectionVectorsIT extends AbstractPostgresIT {

    /** The whole closed set of HLD-write-side-sdks §4.1. */
    private static final String EVERY_WHITESPACE = "\t\n\u000B\f\r\u001C\u001D\u001E\u001F \u1680"
            + "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2008\u2009\u200A\u2028\u2029\u205F\u3000";

    private final VectorFile file = VectorFile.of("rejections.json", RejectionVectorsIT.class, "integrationTest");

    @Test
    void GIVEN_messages_with_one_invalid_field_WHEN_they_are_written_THEN_every_one_is_refused_where_the_vectors_say()
            throws SQLException {
        try (WriteTransaction transaction = new WriteTransaction(DATA_SOURCE)) {
            transaction.writer(256).insert(VectorMessage.order().build());
        }

        add("aggregate-id-empty", "aggregate_id", VectorMessage.order().aggregateId(""));
        add("aggregate-id-space", "aggregate_id", VectorMessage.order().aggregateId(" "));
        add("aggregate-id-every-whitespace", "aggregate_id", VectorMessage.order().aggregateId(EVERY_WHITESPACE));
        add("aggregate-id-u-001c", "aggregate_id", VectorMessage.order().aggregateId("\u001C"));
        add("aggregate-id-u-001d", "aggregate_id", VectorMessage.order().aggregateId("\u001D"));
        add("aggregate-id-u-001e", "aggregate_id", VectorMessage.order().aggregateId("\u001E"));
        add("aggregate-id-u-001f", "aggregate_id", VectorMessage.order().aggregateId("\u001F"));
        add("aggregate-id-256-code-points", "aggregate_id", VectorMessage.order().aggregateId("a".repeat(256)));
        // 255 letters as a reader counts them, the last one followed by a combining accent.
        add("aggregate-id-256-code-points-with-a-combining-mark", "aggregate_id",
                VectorMessage.order().aggregateId("e".repeat(255) + "\u0301"));
        add("aggregate-id-nul", "aggregate_id", VectorMessage.order().aggregateId("order\0-7"));

        add("aggregate-type-empty", "aggregate_type", VectorMessage.order().aggregateType(""));
        add("aggregate-type-space", "aggregate_type", VectorMessage.order().aggregateType(" "));
        add("aggregate-type-every-whitespace", "aggregate_type",
                VectorMessage.order().aggregateType(EVERY_WHITESPACE));
        add("aggregate-type-u-001c", "aggregate_type", VectorMessage.order().aggregateType("\u001C"));
        add("aggregate-type-u-001d", "aggregate_type", VectorMessage.order().aggregateType("\u001D"));
        add("aggregate-type-u-001e", "aggregate_type", VectorMessage.order().aggregateType("\u001E"));
        add("aggregate-type-u-001f", "aggregate_type", VectorMessage.order().aggregateType("\u001F"));
        add("aggregate-type-256-code-points", "aggregate_type",
                VectorMessage.order().aggregateType("a".repeat(256)));
        add("aggregate-type-nul", "aggregate_type", VectorMessage.order().aggregateType("Order\0"));

        add("type-256-code-points", "type", VectorMessage.order().type("a".repeat(256)));
        add("type-nul", "type", VectorMessage.order().type("Order\0Placed"));

        add("content-type-nul", "content_type", VectorMessage.order().contentType("application/\0json"));

        add("seq-no-mode", "seq", VectorMessage.order().noSeqMode());
        add("seq-two-modes", "seq", VectorMessage.order().bothSeqModes(3));

        add("payload-missing", "payload", VectorMessage.order().payload(null));
        add("payload-empty", "payload", VectorMessage.order().payload(""));

        add("dataschema-space", "dataschema",
                VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, "http://example.com/a b"));
        add("dataschema-scheme-alone", "dataschema",
                VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, "mailto:"));

        add("header-name-nul", "headers", VectorMessage.order().header("x-\0tenant", "acme"));
        add("header-value-nul", "headers", VectorMessage.order().header("x-tenant", "ac\0me"));

        file.assertMatches();
    }

    private void add(String name, String field, VectorMessage message) throws SQLException {
        file.add(name, object("field", field, "message", message.json(), "java", refusedAt(name, message)));
    }

    private static String refusedAt(String name, VectorMessage message) throws SQLException {
        OutboxMessage built;
        try {
            built = message.build();
        } catch (IllegalArgumentException | IllegalStateException | NullPointerException refused) {
            return "build";
        }
        try (WriteTransaction transaction = new WriteTransaction(DATA_SOURCE)) {
            Throwable refused = catchThrowable(() -> transaction.writer(256).insert(built));
            if (refused instanceof OutboxInsertException) {
                // SQLSTATE class 22, data exception: the value was refused, not the connection lost.
                assertThat(((SQLException) refused.getCause()).getSQLState()).as(name).startsWith("22");
            } else {
                assertThat(refused).as(name).isInstanceOf(IllegalArgumentException.class);
            }
        }
        return "insert";
    }
}
