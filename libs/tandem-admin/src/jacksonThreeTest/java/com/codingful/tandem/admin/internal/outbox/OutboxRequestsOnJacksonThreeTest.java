package com.codingful.tandem.admin.internal.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.codingful.tandem.admin.internal.TandemAdminExceptionHandler;
import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxStatus;
import com.codingful.tandem.test.InMemoryOutbox;
import java.time.Clock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * The reading half of the stock-Boot-4 gate. Jackson 3 refuses an absent value for a primitive, which
 * Jackson 2 read as {@code false}, so a request that leaves a flag out must be read the same way by both.
 */
class OutboxRequestsOnJacksonThreeTest {

    private static final String AGGREGATE_ID = "order-1";

    private InMemoryOutbox outbox;
    private MockMvc mockMvc;
    private long failedId;

    @BeforeEach
    void setUp() {
        outbox = new InMemoryOutbox();
        OutboxAdminService service = new OutboxAdminService(outbox, outbox, outbox, outbox, Clock.systemUTC());
        mockMvc = MockMvcBuilders.standaloneSetup(new OutboxAdminController(service))
                .setControllerAdvice(new OutboxExceptionHandler(), new TandemAdminExceptionHandler())
                .build();
        outbox.insert(OutboxMessage.builder()
                .aggregateId(AGGREGATE_ID).aggregateType("Order").seq(1).payload("{}".getBytes()).build());
        failedId = outbox.all().get(0).id();
        outbox.forceFailed(failedId, "boom");
    }

    @Test
    void GIVEN_a_failed_message_WHEN_a_bulk_replay_does_not_say_whether_it_is_a_dry_run_THEN_the_message_is_replayed()
            throws Exception {
        MockHttpServletResponse response = send("/outbox/replay", "{\"aggregateId\":\"" + AGGREGATE_ID + "\"}");

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains("\"replayed\":1").contains("\"dryRun\":false");
        assertThat(statusOfTheMessage()).isEqualTo(OutboxStatus.PENDING);
    }

    @Test
    void GIVEN_a_failed_message_WHEN_a_bulk_replay_is_a_dry_run_THEN_it_is_counted_and_left_as_it_was()
            throws Exception {
        MockHttpServletResponse response =
                send("/outbox/replay", "{\"aggregateId\":\"" + AGGREGATE_ID + "\",\"dryRun\":true}");

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getContentAsString()).contains("\"matched\":1").contains("\"replayed\":0");
        assertThat(statusOfTheMessage()).isEqualTo(OutboxStatus.FAILED);
    }

    @Test
    void GIVEN_a_failed_message_WHEN_it_is_discarded_without_a_word_on_the_ordering_break_THEN_the_acknowledgement_is_asked_for()
            throws Exception {
        MockHttpServletResponse response = send("/outbox/messages/" + failedId + "/discard", "{\"reason\":\"poison\"}");

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getContentAsString()).contains("/problems/ordering-break-not-acknowledged");
        assertThat(statusOfTheMessage()).isEqualTo(OutboxStatus.FAILED);
    }

    private MockHttpServletResponse send(String operation, String body) throws Exception {
        return mockMvc.perform(post("/tandem/admin/v1" + operation)
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andReturn().getResponse();
    }

    private OutboxStatus statusOfTheMessage() {
        return outbox.all().get(0).status();
    }
}
