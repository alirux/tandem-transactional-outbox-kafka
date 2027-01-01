package com.codingful.tandem.jdbc;

import static com.codingful.tandem.test.reference.VectorFile.object;
import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.test.reference.VectorFile;
import com.codingful.tandem.test.reference.VectorMessage;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Renders {@code schema/write-side/rows.json} (LLD-write-side-vectors §4.6). */
class RowVectorsIT extends AbstractPostgresIT {

    private static final String TWO_CODE_UNITS = "😀";

    private final VectorFile file = VectorFile.of("rows.json", RowVectorsIT.class, "integrationTest");

    @Test
    void GIVEN_valid_messages_WHEN_they_are_written_THEN_the_stored_rows_match_the_vectors() throws SQLException {
        add("unsequenced-minimal", VectorMessage.order());
        add("unsequenced-with-type", VectorMessage.order().type("OrderPlaced"));
        add("sequenced-with-type", VectorMessage.order().type("OrderPlaced").seq(3));
        add("sequenced-without-type", VectorMessage.order().seq(3));
        add("seq-zero", VectorMessage.order().seq(0));
        add("seq-largest", VectorMessage.order().seq(Long.MAX_VALUE));
        add("seq-negative", VectorMessage.order().seq(-1));
        add("seq-smallest", VectorMessage.order().seq(Long.MIN_VALUE));
        add("locked-write", VectorMessage.order().lockedWrite());
        add("bucket-count-not-a-power-of-two", 100, VectorMessage.order());

        add("content-type-alone", VectorMessage.order().contentType("application/json"));
        add("content-type-overrides-header", VectorMessage.order().contentType("application/json")
                .header(TandemHeaders.CONTENT_TYPE, "text/plain").header("x-tenant", "acme"));
        add("content-type-empty", VectorMessage.order().contentType(""));
        add("content-type-empty-overrides-nothing",
                VectorMessage.order().contentType("").header(TandemHeaders.CONTENT_TYPE, "text/plain"));
        add("content-type-header-kept", VectorMessage.order().header(TandemHeaders.CONTENT_TYPE, "text/plain"));

        add("header-name-empty", VectorMessage.order().header("", "acme"));
        add("header-value-empty", VectorMessage.order().header("x-tenant", ""));
        add("header-escaped-characters", VectorMessage.order().header("x-\"quoted\"", "a\\b\t\n<é&😀>"));
        // The relay publishes the last one only, which is no concern of the writer.
        add("header-named-like-the-event-id", VectorMessage.order().header("ce_id", "evt-1"));
        add("header-named-like-the-event-seq-in-another-case", VectorMessage.order().header("ce_Seq", "7"));
        add("header-with-the-event-prefix-only", VectorMessage.order().header("ce_tenant", "acme"));
        add("dataschema-valid", VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, "urn:example:order:v1"));
        add("dataschema-empty", VectorMessage.order().header(TandemHeaders.DATA_SCHEMA, ""));

        add("aggregate-id-u-0085", VectorMessage.order().aggregateId("\u0085"));
        add("aggregate-id-u-00a0", VectorMessage.order().aggregateId("\u00A0"));
        add("aggregate-id-u-2007", VectorMessage.order().aggregateId("\u2007"));
        add("aggregate-id-u-202f", VectorMessage.order().aggregateId("\u202F"));
        add("aggregate-type-u-00a0", VectorMessage.order().aggregateType("\u00A0"));
        add("aggregate-type-u-0085", VectorMessage.order().aggregateType("\u0085"));
        add("aggregate-type-u-2007", VectorMessage.order().aggregateType("\u2007"));
        add("aggregate-type-u-202f", VectorMessage.order().aggregateType("\u202F"));
        add("aggregate-id-byte-order-mark", VectorMessage.order().aggregateId("\uFEFF"));
        // Stored as given: neither trimmed nor normalized.
        add("surrounding-spaces-kept", VectorMessage.order().aggregateId(" order-7 ").aggregateType(" Order "));
        add("decomposed-character-kept", VectorMessage.order().aggregateId("cafe\u0301").aggregateType("Cafe\u0301"));
        add("type-blank", VectorMessage.order().type(" "));
        add("aggregate-id-255-code-points", VectorMessage.order().aggregateId(TWO_CODE_UNITS.repeat(255)));
        add("aggregate-type-255-code-points", VectorMessage.order().aggregateType(TWO_CODE_UNITS.repeat(255)));
        add("type-255-code-points", VectorMessage.order().type(TWO_CODE_UNITS.repeat(255)));

        add("correlation-id-untruncated", VectorMessage.order().header(TandemHeaders.CORRELATION_ID, "req-81f2"));
        add("correlation-id-empty", VectorMessage.order().header(TandemHeaders.CORRELATION_ID, ""));
        add("header-names-in-another-case", VectorMessage.order().contentType("application/json")
                .header("Content-Type", "text/plain").header("Correlation-Id", "req-81f2"));
        add("correlation-id-255-code-points",
                VectorMessage.order().header(TandemHeaders.CORRELATION_ID, "c".repeat(255)));
        add("correlation-id-truncated",
                VectorMessage.order().header(TandemHeaders.CORRELATION_ID, "c".repeat(255) + "-tail"));
        add("correlation-id-truncated-after-a-character-above-u-ffff",
                VectorMessage.order().header(TandemHeaders.CORRELATION_ID, "c".repeat(254) + TWO_CODE_UNITS + "-tail"));

        add("payload-normalized", VectorMessage.order()
                .payload("{ \"total\":1.50, \"id\":\"città 注文 😀\", \"lines\":[1,true,null] }"));
        add("payload-array", VectorMessage.order().payload("[1, 2]"));

        file.assertMatches();
    }

    private void add(String name, VectorMessage message) throws SQLException {
        add(name, 256, message);
    }

    private void add(String name, int bucketCount, VectorMessage message) throws SQLException {
        try (WriteTransaction transaction = new WriteTransaction(DATA_SOURCE)) {
            transaction.writer(bucketCount).insert(message.build());
            file.add(name, object("bucket_count", bucketCount, "message", message.json(), "row", row(transaction)));
        }
    }

    private static Map<String, Object> row(WriteTransaction transaction) throws SQLException {
        try (Statement statement = transaction.connection().createStatement();
             ResultSet row = statement.executeQuery("SELECT aggregate_id, aggregate_type, bucket, seq, type, headers::text AS headers,"
                     + " correlation_id, payload::text AS payload FROM tandem_outbox")) {
            assertThat(row.next()).isTrue();
            return object(
                    "aggregate_id", row.getString("aggregate_id"),
                    "aggregate_type", row.getString("aggregate_type"),
                    "bucket", row.getInt("bucket"),
                    "seq", row.getObject("seq", Long.class),
                    "type", row.getString("type"),
                    "headers", MiniJson.parseObject(row.getString("headers")),
                    "correlation_id", row.getString("correlation_id"),
                    "payload", row.getString("payload"));
        }
    }
}
