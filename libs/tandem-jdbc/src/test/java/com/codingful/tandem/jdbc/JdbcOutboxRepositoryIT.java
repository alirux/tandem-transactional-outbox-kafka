package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.codingful.tandem.core.BucketHash;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.exception.DuplicateSeqException;
import com.codingful.tandem.core.exception.OutboxInsertException;
import com.codingful.tandem.core.port.TracePropagator;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JdbcOutboxRepositoryIT extends AbstractPostgresIT {

    private static final int BUCKETS = 256;

    /** {@code {"note":"secret\\xFF"}} in ISO-8859-1: JSON in shape, but its {@code 0xFF} is no UTF-8 byte. */
    private static final byte[] NOT_UTF_8 = "{\"note\":\"secret\u00FF\"}".getBytes(StandardCharsets.ISO_8859_1);

    /** A real, non-NOOP propagator standing in for tandem-spring-producer/tandem-tracing-otel. */
    private static final TracePropagator STUB_PROPAGATOR = new TracePropagator() {
        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public Map<String, String> capture() {
            return Map.of(
                    TandemHeaders.TRACEPARENT, "00-stub-trace-01",
                    TandemHeaders.CORRELATION_ID, "captured-corr");
        }
    };

    private final JdbcOutboxRepository repository = new JdbcOutboxRepository(DATA_SOURCE, BUCKETS);
    private final JdbcOutboxRepository tracingRepository =
            JdbcOutboxRepository.builder(DATA_SOURCE, BUCKETS).tracePropagator(STUB_PROPAGATOR).build();

    @Test
    void GIVEN_a_message_WHEN_inserted_THEN_the_row_holds_the_mapped_columns_and_the_java_computed_bucket() {
        String aggregateId = "order-1";
        repository.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").type("com.acme.order.placed").seq(7)
                .payload("{\"amount\":42}".getBytes(StandardCharsets.UTF_8))
                .contentType("application/json").header("correlation-id", "corr-1").build());

        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT aggregate_type, type, bucket, seq, status, attempts,"
                             + " payload = '{\"amount\":42}'::jsonb AS payload_match,"
                             + " headers->>'content-type' AS content_type,"
                             + " headers->>'correlation-id' AS correlation_id"
                             + " FROM tandem_outbox WHERE aggregate_id = ?")) {
            ps.setString(1, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("aggregate_type")).isEqualTo("Order");
                assertThat(rs.getString("type")).isEqualTo("com.acme.order.placed");
                assertThat(rs.getInt("bucket")).isEqualTo(BucketHash.bucketFor(aggregateId, BUCKETS));
                assertThat(rs.getLong("seq")).isEqualTo(7);
                assertThat(rs.getInt("status")).isZero();   // PENDING
                assertThat(rs.getInt("attempts")).isZero();
                assertThat(rs.getBoolean("payload_match")).isTrue();
                assertThat(rs.getString("content_type")).isEqualTo("application/json");
                assertThat(rs.getString("correlation_id")).isEqualTo("corr-1");
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void GIVEN_a_content_type_field_and_a_header_WHEN_inserted_THEN_the_typed_field_wins() {
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-2").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.CONTENT_TYPE, "text/plain")   // should be overridden
                .contentType("application/json").build());

        assertThat(contentTypeOf("order-2")).isEqualTo("application/json");
    }

    @Test
    void GIVEN_an_existing_aggregate_id_and_seq_WHEN_inserted_again_THEN_the_unique_violation_surfaces_as_a_duplicate() {
        OutboxMessage message = OutboxMessage.builder()
                .aggregateId("order-3").aggregateType("Order").seq(1).payload("{}".getBytes()).build();
        repository.insert(message);

        assertThatThrownBy(() -> repository.insert(message)).isInstanceOf(DuplicateSeqException.class);
    }

    @Test
    void GIVEN_several_messages_WHEN_inserted_in_one_batch_THEN_all_rows_are_persisted() {
        repository.insertAll(List.of(
                OutboxMessage.builder().aggregateId("order-4").aggregateType("Order").seq(1).payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-4").aggregateType("Order").seq(2).payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-5").aggregateType("Order").seq(1).payload("{}".getBytes()).build()));

        assertThat(rowCount()).isEqualTo(3);
    }

    @Test
    void GIVEN_no_messages_WHEN_inserted_in_a_batch_THEN_it_returns_without_touching_the_database() {
        repository.insertAll(List.of());   // would open a connection/statement if it reached the database

        assertThat(rowCount()).isZero();
    }

    @Test
    void GIVEN_tracing_enabled_and_no_explicit_trace_headers_WHEN_inserted_THEN_the_captured_headers_are_stored() {
        tracingRepository.insert(OutboxMessage.builder()
                .aggregateId("order-trace-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build());

        assertThat(headerOf("order-trace-1", TandemHeaders.TRACEPARENT)).isEqualTo("00-stub-trace-01");
        assertThat(headerOf("order-trace-1", TandemHeaders.CORRELATION_ID)).isEqualTo("captured-corr");
    }

    @Test
    void GIVEN_tracing_enabled_and_an_explicit_correlation_id_header_WHEN_inserted_THEN_the_explicit_value_wins() {
        tracingRepository.insert(OutboxMessage.builder()
                .aggregateId("order-trace-2").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.CORRELATION_ID, "explicit-corr").build());

        assertThat(headerOf("order-trace-2", TandemHeaders.CORRELATION_ID)).isEqualTo("explicit-corr");
        assertThat(headerOf("order-trace-2", TandemHeaders.TRACEPARENT)).isEqualTo("00-stub-trace-01");
    }

    @Test
    void GIVEN_a_correlation_id_header_WHEN_inserted_THEN_it_is_also_stored_in_its_own_searchable_column() {
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-corr-1").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.CORRELATION_ID, "corr-abc").build());

        // The column exists to be searched/indexed; the header stays the source of truth for Kafka.
        assertThat(correlationIdColumnOf("order-corr-1")).isEqualTo("corr-abc");
        assertThat(headerOf("order-corr-1", TandemHeaders.CORRELATION_ID)).isEqualTo("corr-abc");
    }

    @Test
    void GIVEN_tracing_enabled_and_no_explicit_correlation_id_WHEN_inserted_THEN_the_captured_one_reaches_the_column() {
        tracingRepository.insert(OutboxMessage.builder()
                .aggregateId("order-corr-2").aggregateType("Order").seq(1).payload("{}".getBytes()).build());

        assertThat(correlationIdColumnOf("order-corr-2")).isEqualTo("captured-corr");
    }

    @Test
    void GIVEN_no_correlation_id_at_all_WHEN_inserted_THEN_the_column_is_null() {
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-corr-3").aggregateType("Order").seq(1).payload("{}".getBytes()).build());

        assertThat(correlationIdColumnOf("order-corr-3")).isNull();
    }

    @Test
    void GIVEN_an_oversized_externally_supplied_correlation_id_WHEN_inserted_THEN_the_column_is_truncated_and_the_insert_still_succeeds() {
        // The correlation id typically arrives from outside the application, so it is untrusted input:
        // an unbounded value must not fail the caller's business transaction on a column-width error.
        String oversized = "x".repeat(JdbcOutboxRepository.MAX_CORRELATION_ID_LENGTH + 50);
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-corr-4").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.CORRELATION_ID, oversized).build());

        assertThat(correlationIdColumnOf("order-corr-4"))
                .hasSize(JdbcOutboxRepository.MAX_CORRELATION_ID_LENGTH)
                .isEqualTo(oversized.substring(0, JdbcOutboxRepository.MAX_CORRELATION_ID_LENGTH));
        // The header keeps the full value — it is not indexed, and it is what reaches Kafka.
        assertThat(headerOf("order-corr-4", TandemHeaders.CORRELATION_ID)).isEqualTo(oversized);
    }

    @Test
    void GIVEN_an_oversized_correlation_id_of_characters_outside_the_basic_plane_WHEN_inserted_THEN_the_column_keeps_whole_characters() {
        // The column bounds characters, so the copy keeps 255 of these; cut at 255 UTF-16 units it would
        // end halfway through one, which the driver cannot encode.
        String outsideTheBmp = Character.toString(0x1F600);
        String oversized = outsideTheBmp.repeat(JdbcOutboxRepository.MAX_CORRELATION_ID_LENGTH + 45);
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-corr-5").aggregateType("Order").seq(1).payload("{}".getBytes())
                .header(TandemHeaders.CORRELATION_ID, oversized).build());

        assertThat(correlationIdColumnOf("order-corr-5"))
                .isEqualTo(outsideTheBmp.repeat(JdbcOutboxRepository.MAX_CORRELATION_ID_LENGTH));
    }

    private static String correlationIdColumnOf(String aggregateId) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT correlation_id FROM tandem_outbox WHERE aggregate_id = ?")) {
            ps.setString(1, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String contentTypeOf(String aggregateId) {
        return headerOf(aggregateId, TandemHeaders.CONTENT_TYPE);
    }

    private static String headerOf(String aggregateId, String headerName) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT headers->>? FROM tandem_outbox WHERE aggregate_id = ?")) {
            ps.setString(1, headerName);
            ps.setString(2, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String noteOf(String aggregateId) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT payload->>'note' FROM tandem_outbox WHERE aggregate_id = ?")) {
            ps.setString(1, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long rowCount() {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM tandem_outbox");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
    @Test
    void GIVEN_several_events_of_an_aggregate_that_publishes_no_sequence_number_WHEN_inserted_THEN_none_collides_with_another() {
        // The uniqueness constraint is on (aggregate_id, seq); these rows have no seq, so PostgreSQL's
        // NULLS DISTINCT leaves them outside it entirely. A second row proves it is genuinely inert.
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-none-1").aggregateType("Order").unsequenced().payload("{}".getBytes()).build());
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-none-1").aggregateType("Order").unsequenced().payload("{}".getBytes()).build());

        assertThat(rawSeqsOf("order-none-1")).containsExactly(null, null);
    }

    @Test
    void GIVEN_a_batch_of_numbered_and_unnumbered_events_WHEN_inserted_together_THEN_each_row_stores_its_own_number_or_none() {
        repository.insertAll(List.of(
                OutboxMessage.builder().aggregateId("order-src-1").aggregateType("Order").seq(7).payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-src-2").aggregateType("Order").unsequenced().payload("{}".getBytes()).build()));

        assertThat(rawSeqsOf("order-src-1")).containsExactly(7L);
        assertThat(rawSeqsOf("order-src-2")).containsExactly((Long) null);
    }

    @Test
    void GIVEN_a_batch_mixing_numbered_and_unnumbered_events_WHEN_inserted_THEN_the_rows_keep_the_collection_order() {
        repository.insertAll(List.of(
                OutboxMessage.builder().aggregateId("order-mixed-1").aggregateType("Order").seq(1).payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-mixed-2").aggregateType("Order").unsequenced().payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-mixed-3").aggregateType("Order").seq(1).payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-mixed-4").aggregateType("Order").unsequenced().payload("{}".getBytes()).build(),
                OutboxMessage.builder().aggregateId("order-mixed-5").aggregateType("Order").unsequenced().payload("{}".getBytes()).build()));

        assertThat(aggregateIdsInRowOrder())
                .containsExactly("order-mixed-1", "order-mixed-2", "order-mixed-3", "order-mixed-4", "order-mixed-5");
    }

    @Test
    void GIVEN_an_event_with_no_number_WHEN_the_insert_fails_THEN_the_failure_says_so_rather_than_showing_zero() {
        OutboxMessage notJson = OutboxMessage.builder()
                .aggregateId("order-none-2").aggregateType("Order").unsequenced()
                .payload("not json".getBytes()).build();

        assertThatThrownBy(() -> repository.insert(notJson))
                .isInstanceOf(OutboxInsertException.class)
                .hasMessageContaining("(order-none-2, none)");
    }

    @Test
    void GIVEN_a_relative_schema_reference_WHEN_inserted_THEN_it_is_accepted_as_it_always_was() {
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-relative-schema").aggregateType("Order").seq(1)
                .header(TandemHeaders.DATA_SCHEMA, "schemas/order/v2.json")
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build());

        assertThat(rowCount()).isEqualTo(1);
    }

    @Test
    void GIVEN_a_schema_reference_that_is_not_a_uri_WHEN_inserted_THEN_it_is_refused_and_nothing_is_written() {
        String notAUri = "order schema v2";
        OutboxMessage unpublishable = OutboxMessage.builder()
                .aggregateId("order-schema").aggregateType("Order").seq(1)
                .header(TandemHeaders.DATA_SCHEMA, notAUri)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        OutboxMessage valid = OutboxMessage.builder()
                .aggregateId("order-valid").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> repository.insert(unpublishable))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(TandemHeaders.DATA_SCHEMA)
                .hasMessageNotContaining(notAUri);
        assertThatThrownBy(() -> repository.insertAll(List.of(valid, unpublishable)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(rowCount()).isZero();
    }

    @Test
    void GIVEN_a_text_holding_half_a_character_WHEN_inserted_THEN_it_is_refused_instead_of_being_stored_altered() {
        String half = "secret\uD83D";   // the first half of a surrogate pair, without the second
        Map<String, OutboxMessage.Builder> broken = Map.of(
                "aggregateId", order().aggregateId("order-\uD83D"),   // identifies the event, so the failure shows it
                "aggregateType", order().aggregateType(half),
                "type", order().type(half),
                "contentType", order().contentType(half),
                "header name", order().header(half, "acme"),
                "header value", order().header("x-tenant", half));

        broken.forEach((field, message) -> {
            assertThatThrownBy(() -> repository.insert(message.build())).as(field)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(field)
                    .hasMessageNotContaining("secret");
            assertThatThrownBy(() -> repository.insertAll(List.of(order().build(), message.build()))).as(field)
                    .isInstanceOf(IllegalArgumentException.class);
        });
        assertThat(rowCount()).isZero();
    }

    @Test
    void GIVEN_an_empty_content_type_WHEN_inserted_THEN_it_counts_as_not_set_and_a_header_keeps_its_value() {
        repository.insert(order().aggregateId("order-1").contentType("").build());
        repository.insert(order().aggregateId("order-2").contentType("")
                .header(TandemHeaders.CONTENT_TYPE, "text/plain").build());

        assertThat(contentTypeOf("order-1")).isNull();
        assertThat(contentTypeOf("order-2")).isEqualTo("text/plain");
    }

    @Test
    void GIVEN_a_payload_holding_a_replacement_character_or_an_emoji_WHEN_inserted_THEN_it_is_stored_as_written() {
        String note = "unreadable \uFFFD, smile \uD83D\uDE00";
        byte[] payload = ("{\"note\": \"" + note + "\"}").getBytes(StandardCharsets.UTF_8);

        repository.insert(order().aggregateId("order-" + note).payload(payload).build());

        assertThat(noteOf("order-" + note)).isEqualTo(note);
    }

    @Test
    void GIVEN_a_payload_that_is_not_utf_8_text_WHEN_inserted_THEN_it_is_refused_instead_of_being_stored_altered() {
        OutboxMessage unreadable = OutboxMessage.builder()
                .aggregateId("order-unreadable").aggregateType("Order").unsequenced().payload(NOT_UTF_8).build();
        OutboxMessage valid = OutboxMessage.builder()
                .aggregateId("order-valid").aggregateType("Order").unsequenced().payload("{}".getBytes()).build();

        assertThatThrownBy(() -> repository.insert(unreadable))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(unreadable.aggregateId().value())
                .hasMessageNotContaining("secret");
        assertThatThrownBy(() -> repository.insertAll(List.of(valid, unreadable)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(unreadable.aggregateId().value());
        assertThat(rowCount()).isZero();
    }

    @Test
    void GIVEN_a_batch_whose_first_event_repeats_a_stored_number_WHEN_inserted_THEN_the_failure_never_blames_another_event() {
        OutboxMessage duplicate = OutboxMessage.builder()
                .aggregateId("duplicate-first").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        OutboxMessage valid = OutboxMessage.builder()
                .aggregateId("valid-last").aggregateType("Order").seq(2)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        repository.insert(duplicate);

        // The driver reports the batch as a whole, so the failure names the batch rather than an event.
        assertThatThrownBy(() -> repository.insertAll(List.of(duplicate, valid)))
                .isInstanceOf(DuplicateSeqException.class)
                .hasMessageContaining("2 events")
                .hasMessageNotContaining(valid.aggregateId().value());
    }

    @Test
    void GIVEN_a_batch_with_an_event_the_database_rejects_WHEN_inserted_THEN_the_failure_names_the_batch_not_an_event() {
        OutboxMessage valid = OutboxMessage.builder()
                .aggregateId("valid-first").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        OutboxMessage notJson = OutboxMessage.builder()
                .aggregateId("not-json-last").aggregateType("Order").seq(1)
                .payload("not json".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> repository.insertAll(List.of(valid, notJson)))
                .isExactlyInstanceOf(OutboxInsertException.class)
                .hasMessageNotContaining(valid.aggregateId().value())
                .hasMessageNotContaining(notJson.aggregateId().value());
    }

    @Test
    void GIVEN_a_batch_that_repeats_a_number_of_its_own_WHEN_inserted_THEN_the_failure_names_the_repeating_event() {
        OutboxMessage first = OutboxMessage.builder()
                .aggregateId("repeated-within").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        OutboxMessage other = OutboxMessage.builder()
                .aggregateId("unrelated").aggregateType("Order").seq(1)
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();
        OutboxMessage unnumbered = OutboxMessage.builder()
                .aggregateId("unnumbered").aggregateType("Order").unsequenced()
                .payload("{}".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> repository.insertAll(List.of(first, unnumbered, other, unnumbered, first)))
                .isInstanceOf(DuplicateSeqException.class)
                .hasMessageContaining(first.aggregateId().value())
                .hasMessageNotContaining(other.aggregateId().value());
    }

    @Test
    void GIVEN_a_batch_of_one_event_repeating_a_number_already_used_WHEN_inserted_THEN_the_failure_names_that_event() {
        repository.insert(OutboxMessage.builder()
                .aggregateId("order-batch-fail").aggregateType("Order").seq(1).payload("{}".getBytes()).build());

        assertThatThrownBy(() -> repository.insertAll(List.of(
                OutboxMessage.builder().aggregateId("order-batch-fail").aggregateType("Order").seq(1).payload("{}".getBytes()).build())))
                .isInstanceOf(DuplicateSeqException.class)
                .hasMessageContaining("order-batch-fail");
    }

    /** Reads {@code seq} without collapsing SQL {@code NULL} onto {@code 0}, unlike {@link #seqsOf}. */
    private static List<Long> rawSeqsOf(String aggregateId) {
        return columnOf(aggregateId, "seq", rs -> {
            long value = rs.getLong(1);
            return rs.wasNull() ? null : value;
        });
    }

    private interface ColumnReader<T> {
        T read(ResultSet rs) throws SQLException;
    }

    private static <T> List<T> columnOf(String aggregateId, String column, ColumnReader<T> reader) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT " + column + " FROM tandem_outbox WHERE aggregate_id = ? ORDER BY id")) {
            ps.setString(1, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                List<T> values = new ArrayList<>();
                while (rs.next()) {
                    values.add(reader.read(rs));
                }
                return values;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<Long> seqsOf(String aggregateId) {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT seq FROM tandem_outbox WHERE aggregate_id = ? ORDER BY id")) {
            ps.setString(1, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                List<Long> seqs = new ArrayList<>();
                while (rs.next()) {
                    seqs.add(rs.getLong(1));
                }
                return seqs;
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<String> aggregateIdsInRowOrder() {
        try (Connection conn = DATA_SOURCE.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT aggregate_id FROM tandem_outbox ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            List<String> ids = new ArrayList<>();
            while (rs.next()) {
                ids.add(rs.getString(1));
            }
            return ids;
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static OutboxMessage.Builder order() {
        return OutboxMessage.builder().aggregateId("order-7").aggregateType("Order").unsequenced()
                .payload("{}".getBytes(StandardCharsets.UTF_8));
    }
}
