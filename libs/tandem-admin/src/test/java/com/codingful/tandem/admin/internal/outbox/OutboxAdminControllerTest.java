package com.codingful.tandem.admin.internal.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.codingful.tandem.admin.AdminMockMvc;
import com.codingful.tandem.admin.OpenApiConformance;
import com.codingful.tandem.admin.internal.TandemAdminExceptionHandler;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRowDetail;
import com.codingful.tandem.core.OutboxRowView;
import com.codingful.tandem.core.OutboxSearchCriteria;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.core.port.OutboxQuery;
import com.codingful.tandem.test.InMemoryOutbox;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Real Spring MVC dispatch (MockMvc, standalone — no full ApplicationContext needed) over
 * {@link OutboxAdminController} + the module-wide {@link TandemAdminExceptionHandler} and this
 * feature's own {@link OutboxExceptionHandler}: HTTP status, JSON shape, and the RFC 9457
 * problem+json error path (HLD-admin-api §3).
 *
 * <p><b>Tests that POST a JSON body are tagged {@code boot3-only}.</b> In Spring Framework 7 (Boot
 * 4), {@code MockHttpServletRequestBuilder}'s fluent setters ({@code content}, {@code contentType},
 * {@code header}, …) moved onto a new generic supertype, {@code AbstractMockHttpServletRequestBuilder<B>}
 * — {@code MockHttpServletRequestBuilder} no longer declares them directly. A test class compiled
 * once against the Boot 3.x baseline (this module's dual-generation gate, LLD-spring-config §1.2)
 * therefore throws {@code NoSuchMethodError} at the first chained builder call when its *compiled*
 * bytecode is re-run against the Boot 4.x/Spring 7 classpath — the very first chained method after
 * the bare static factory ({@code post(uri)}), regardless of which one. Every request that needs
 * only the static factory (every {@code GET} here, and the two body-less {@code POST} replay calls)
 * is unaffected; only the tests that chain {@code .contentType(...).content(...)} to send a JSON
 * body are excluded from {@code bootFourTest}. This is a test-support-only binary-compatibility gap
 * in {@code MockMvc} itself, not a {@code tandem-admin} production-code compatibility gap.
 */
class OutboxAdminControllerTest {

    private InMemoryOutbox outbox;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        outbox = new InMemoryOutbox();
        OutboxAdminService service =
                new OutboxAdminService(outbox, outbox, outbox, outbox, Clock.systemUTC());
        mockMvc = AdminMockMvc.create(new OutboxAdminController(service), new OutboxExceptionHandler());
    }

    private void insert(String aggregateId, String payload) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(1).payload(payload.getBytes()).build());
    }

    @Test
    void GIVEN_an_empty_outbox_WHEN_summary_is_requested_THEN_it_reports_zero_counts_and_no_lag() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.counts.PENDING").value(0))
                .andExpect(jsonPath("$.lagCount").value(0))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_pending_rows_WHEN_messages_are_searched_THEN_the_list_view_carries_no_payload() throws Exception {
        insert("order-1", "{\"secret\":true}");

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].aggregateId").value("order-1"))
                .andExpect(jsonPath("$.items[0].payload").doesNotExist())
                .andExpect(jsonPath("$.nextCursor").doesNotExist())
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_status_query_param_WHEN_messages_are_searched_THEN_only_matching_rows_are_returned() throws Exception {
        insert("order-1", "{}");
        insert("order-2", "{}");

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?status=PENDING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(2))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_correlation_id_query_param_WHEN_messages_are_searched_THEN_every_row_of_that_business_operation_is_returned() throws Exception {
        // The incident-time lookup: one correlation id spans many rows across aggregates (HLD-tracing §2).
        insertWithCorrelationId("order-1", "incident-corr");
        insertWithCorrelationId("shipment-9", "incident-corr");
        insertWithCorrelationId("order-2", "unrelated-corr");

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?correlationId=incident-corr"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(2))
                .andExpect(jsonPath("$.items[0].correlationId").value("incident-corr"))
                .andExpect(jsonPath("$.items[1].aggregateId").value("shipment-9"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_row_written_without_a_correlation_id_WHEN_it_is_searched_THEN_the_field_is_absent() throws Exception {
        insert("order-1", "{}");

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].correlationId").doesNotExist())
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    private void insertWithCorrelationId(String aggregateId, String correlationId) {
        outbox.insert(OutboxMessage.builder()
                .aggregateId(aggregateId).aggregateType("Order").seq(1).payload("{}".getBytes())
                .header("correlation-id", correlationId).build());
    }

    @Test
    void GIVEN_an_existing_id_WHEN_the_message_is_fetched_THEN_the_full_detail_including_payload_is_returned() throws Exception {
        insert("order-1", "{\"amount\":42}");
        long id = outbox.all().get(0).id();

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.aggregateId").value("order-1"))
                .andExpect(jsonPath("$.payload.amount").value(42))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_an_event_whose_payload_is_a_json_array_WHEN_an_operator_reads_it_THEN_the_response_keeps_to_the_contract() throws Exception {
        insert("order-1", "[1,2]");
        long id = outbox.all().get(0).id();

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.payload").value("[1,2]"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_missing_id_WHEN_the_message_is_fetched_THEN_a_problem_json_404_is_returned() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/messages/{id}", 999_999))
                .andExpect(status().isNotFound())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/not-found"))
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_an_invalid_status_filter_WHEN_messages_are_searched_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?status=NOT_A_STATUS"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_an_invalid_cursor_WHEN_messages_are_searched_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?cursor=not-a-number"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_non_numeric_path_id_WHEN_the_message_is_fetched_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/messages/{id}", "not-a-number"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_valid_cursor_WHEN_messages_are_searched_THEN_only_rows_after_it_are_returned() throws Exception {
        insert("order-1", "{}");
        insert("order-2", "{}");
        long first = outbox.all().get(0).id();

        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?cursor=" + first))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].aggregateId").value("order-2"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_failed_message_WHEN_replayed_THEN_it_is_reset_to_pending() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_discarded_message_WHEN_replayed_THEN_it_is_reset_to_pending_without_its_discard_reason() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");
        outbox.discard(id, "no longer needed");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.discardReason").doesNotExist())
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")   // POSTs a JSON body, as the class javadoc explains
    void GIVEN_a_discarded_message_WHEN_bulk_replay_is_requested_THEN_it_is_taken_only_when_its_status_is_listed() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");
        outbox.discard(id, "no longer needed");

        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"aggregateId\":\"order-1\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.matched").value(0))
                .andExpect(OpenApiConformance.conformsToOpenApi());
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"aggregateId\":\"order-1\",\"statuses\":[\"DISCARDED\"]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.replayed").value(1))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_pending_message_WHEN_replayed_THEN_a_problem_json_409_is_returned() throws Exception {
        insert("order-1", "{}");   // still PENDING
        long id = outbox.all().get(0).id();

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", id))
                .andExpect(status().isConflict())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/message-not-replayable"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_missing_message_WHEN_replayed_THEN_a_problem_json_404_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", 999_999))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/not-found"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_an_id_that_is_not_a_number_WHEN_a_message_is_replayed_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", "abc"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")   // chains .principal(...) after the bare static factory — same builder note
    void GIVEN_an_authenticated_caller_WHEN_a_message_is_replayed_THEN_the_request_still_succeeds() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/replay", id).principal(() -> "alice"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")   // POSTs a JSON body — see the class javadoc's Boot4/Spring7 MockMvc builder note
    void GIVEN_a_failed_message_WHEN_discarded_with_acknowledgement_THEN_it_is_discarded() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/discard", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"acknowledgeOrderingBreak\":true,\"reason\":\"no longer needed\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISCARDED"))
                .andExpect(jsonPath("$.discardReason").value("no longer needed"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_the_ordering_break_is_not_acknowledged_WHEN_discarded_THEN_a_problem_json_400_is_returned() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/discard", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"acknowledgeOrderingBreak\":false}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/ordering-break-not-acknowledged"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_pending_message_WHEN_discarded_THEN_a_problem_json_409_is_returned() throws Exception {
        insert("order-1", "{}");   // still PENDING, not discardable
        long id = outbox.all().get(0).id();

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/discard", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"acknowledgeOrderingBreak\":true}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/message-not-discardable"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_missing_message_WHEN_discarded_THEN_a_problem_json_404_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/discard", 999_999)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"acknowledgeOrderingBreak\":true}"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/not-found"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_selector_less_request_WHEN_bulk_replay_is_requested_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/replay-no-selector"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_body_that_is_not_json_WHEN_bulk_replay_is_requested_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"aggregateId\":"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_selector_of_the_wrong_type_WHEN_bulk_replay_is_requested_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"fromId\":\"not-a-number\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_body_that_is_not_declared_as_json_WHEN_bulk_replay_is_requested_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("{\"aggregateId\":\"order-1\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_no_body_WHEN_a_message_is_discarded_THEN_a_problem_json_400_is_returned() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/messages/{id}/discard", id))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_matching_selector_WHEN_bulk_replay_is_requested_THEN_the_matched_and_replayed_counts_are_returned() throws Exception {
        insert("order-1", "{}");
        long id = outbox.all().get(0).id();
        outbox.forceFailed(id, "boom");

        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"aggregateId\":\"order-1\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.matched").value(1))
                .andExpect(jsonPath("$.replayed").value(1))
                .andExpect(jsonPath("$.dryRun").value(false))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    @Tag("boot3-only")
    void GIVEN_a_null_status_selector_WHEN_bulk_replay_is_requested_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(post("/tandem/admin/v1/outbox/replay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"statuses\":[\"DONE\",null]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_an_unexpected_failure_WHEN_summary_is_requested_THEN_a_problem_json_500_is_returned() throws Exception {
        OutboxAdminService brokenService =
                new OutboxAdminService(new BrokenOutboxQuery(), outbox, outbox, outbox, Clock.systemUTC());
        MockMvc brokenMockMvc = AdminMockMvc.create(
                new OutboxAdminController(brokenService), new OutboxExceptionHandler());

        brokenMockMvc.perform(get("/tandem/admin/v1/outbox/summary"))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/internal-error"))
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    @Test
    void GIVEN_a_stored_status_this_version_cannot_read_WHEN_summary_is_requested_THEN_it_is_a_500_not_the_callers_400() throws Exception {
        String rowDetail = "unknown status code:9";
        OutboxAdminService service = new OutboxAdminService(
                new UnreadableStatusQuery(rowDetail), outbox, outbox, outbox, Clock.systemUTC());
        MockMvc newerRelayMockMvc = AdminMockMvc.create(
                new OutboxAdminController(service), new OutboxExceptionHandler());

        String body = newerRelayMockMvc.perform(get("/tandem/admin/v1/outbox/summary"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/internal-error"))
                .andExpect(OpenApiConformance.conformsToOpenApi())
                .andReturn().getResponse().getContentAsString();
        assertThat(body).doesNotContain(rowDetail);
    }

    @Test
    void GIVEN_an_aggregate_id_longer_than_its_column_WHEN_messages_are_searched_THEN_a_problem_json_400_is_returned() throws Exception {
        mockMvc.perform(get("/tandem/admin/v1/outbox/messages?aggregateId=" + "a".repeat(256)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("https://tandem.codingful.com/problems/invalid-parameter"))
                .andExpect(OpenApiConformance.conformsToOpenApi());
    }

    /**
     * Fails the way a read of a row written by a newer relay does: the stored value is outside what this
     * version knows, which the core reports with an {@code IllegalArgumentException}.
     */
    private record UnreadableStatusQuery(String detail) implements OutboxQuery {
        @Override
        public Map<OutboxStatus, Long> statusCounts() {
            throw new IllegalArgumentException(detail);
        }

        @Override
        public List<OutboxRowView> search(OutboxSearchCriteria criteria) {
            throw new IllegalArgumentException(detail);
        }

        @Override
        public Optional<OutboxRowDetail> findById(long id) {
            throw new IllegalArgumentException(detail);
        }
    }

    /** Always fails — exercises the generic 500 handler, a path no valid input reaches. */
    private static final class BrokenOutboxQuery implements OutboxQuery {
        @Override
        public Map<OutboxStatus, Long> statusCounts() {
            throw new IllegalStateException("simulated database failure");
        }

        @Override
        public List<OutboxRowView> search(OutboxSearchCriteria criteria) {
            throw new IllegalStateException("simulated database failure");
        }

        @Override
        public Optional<OutboxRowDetail> findById(long id) {
            throw new IllegalStateException("simulated database failure");
        }
    }
}
