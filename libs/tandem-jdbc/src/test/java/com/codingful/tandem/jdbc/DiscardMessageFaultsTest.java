package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The handler an application gets by listing the aggregate types whose order it may give up. */
class DiscardMessageFaultsTest {

    private static final String LISTED = "ActivityNote";
    private static final OutboxDispatchException TOO_LARGE = OutboxDispatchException.messageFault("too large");

    private final FailureHandler handler = FailureHandler.discardMessageFaults(List.of(LISTED, "AuditEntry"));

    private static FailedDelivery failure(String aggregateType, Throwable error) {
        return FailedDelivery.builder().error(error)
                .record(OutboxRecord.builder().id(1).createdAt(Instant.EPOCH).attempts(9)
                        .message(OutboxMessage.builder().aggregateId("a-1").aggregateType(aggregateType).seq(1)
                                .payload("{}".getBytes()).build())
                        .build())
                .build();
    }

    @Test
    void GIVEN_a_message_that_cannot_be_delivered_WHEN_its_type_is_listed_THEN_it_is_discarded() {
        assertThat(handler.onFailure(failure(LISTED, TOO_LARGE)).isDiscard()).isTrue();
        assertThat(handler.onFailure(failure("AuditEntry", TOO_LARGE)).isDiscard()).isTrue();
    }

    @Test
    void GIVEN_a_message_that_cannot_be_delivered_WHEN_its_type_is_not_listed_THEN_it_blocks() {
        assertThat(handler.onFailure(failure("Order", TOO_LARGE)).isDiscard()).isFalse();
        assertThat(handler.onFailure(failure("activitynote", TOO_LARGE)).isDiscard())
                .as("A name in another case is another type").isFalse();
    }

    @Test
    void GIVEN_a_failure_that_is_not_the_messages_fault_WHEN_its_type_is_listed_THEN_it_blocks() {
        assertThat(handler.onFailure(failure(LISTED, new OutboxDispatchException("not authorized", false))).isDiscard())
                .isFalse();
        assertThat(handler.onFailure(failure(LISTED, new OutboxDispatchException("attempts exhausted", true))).isDiscard())
                .isFalse();
    }

    @Test
    void GIVEN_no_listed_type_WHEN_a_message_cannot_be_delivered_THEN_it_blocks() {
        FailureHandler discardsNothing = FailureHandler.discardMessageFaults(List.of());

        assertThat(discardsNothing.onFailure(failure(LISTED, TOO_LARGE)).isDiscard()).isFalse();
    }

    @Test
    void GIVEN_a_list_changed_after_the_handler_was_built_WHEN_a_message_cannot_be_delivered_THEN_the_first_list_decides() {
        List<String> types = new ArrayList<>(List.of(LISTED));
        FailureHandler built = FailureHandler.discardMessageFaults(types);
        types.clear();

        assertThat(built.onFailure(failure(LISTED, TOO_LARGE)).isDiscard()).isTrue();
    }

    @Test
    void GIVEN_a_blank_or_missing_type_WHEN_the_handler_is_built_THEN_it_is_refused() {
        assertThatIllegalArgumentException().isThrownBy(() -> FailureHandler.discardMessageFaults(List.of(LISTED, " ")));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> FailureHandler.discardMessageFaults(Arrays.asList(LISTED, null)));
    }

    @Test
    void GIVEN_an_error_quoting_the_payload_WHEN_discarded_THEN_the_reason_names_only_its_type() {
        String quoted = "card-4111111111111111";
        Throwable brokers = new UnsupportedOperationException(quoted);

        String withCause = handler.onFailure(failure(LISTED, OutboxDispatchException.messageFault(quoted, brokers)))
                .reason().orElseThrow();
        String withoutCause = handler.onFailure(failure(LISTED, OutboxDispatchException.messageFault(quoted)))
                .reason().orElseThrow();

        assertThat(withCause).doesNotContain(quoted).endsWith(": " + UnsupportedOperationException.class.getName());
        assertThat(withoutCause).doesNotContain(quoted).endsWith(": " + OutboxDispatchException.class.getName());
    }
}
