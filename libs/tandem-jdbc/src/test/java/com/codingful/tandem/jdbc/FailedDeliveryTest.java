package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import com.codingful.tandem.core.OutboxMessage;
import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.exception.OutboxDispatchException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class FailedDeliveryTest {

    private static final String SECRET_PAYLOAD = "card-4111111111111111";
    private static final String SECRET_HEADER = "bearer-abcdef";
    private static final String SECRET_ERROR = "refused value card-4111111111111111";

    private static OutboxRecord recordWithAttempts(int attempts) {
        return OutboxRecord.builder().id(7).attempts(attempts).createdAt(Instant.EPOCH)
                .message(OutboxMessage.builder().aggregateId("order-1").aggregateType("Order").seq(1)
                        .payload(SECRET_PAYLOAD.getBytes(StandardCharsets.UTF_8))
                        .header("authorization", SECRET_HEADER).build())
                .build();
    }

    private static FailedDelivery failure(int attemptsBefore, Throwable error) {
        return FailedDelivery.builder().record(recordWithAttempts(attemptsBefore)).error(error).build();
    }

    @Test
    void GIVEN_a_row_attempted_before_WHEN_it_fails_for_good_THEN_the_last_attempt_is_counted_too() {
        assertThat(failure(9, new IllegalStateException()).attempts()).isEqualTo(10);
    }

    @Test
    void GIVEN_each_verdict_of_a_dispatcher_WHEN_the_failure_is_described_THEN_it_says_whether_it_is_final_and_whose_fault_it_is() {
        FailedDelivery exhausted = failure(0, new OutboxDispatchException("broker down", true));
        FailedDelivery refused = failure(0, new OutboxDispatchException("not authorized", false));
        FailedDelivery undeliverable = failure(0, OutboxDispatchException.messageFault("too large"));
        FailedDelivery unknown = failure(0, new IllegalStateException("no verdict"));

        assertThat(exhausted.isPermanent()).isFalse();
        assertThat(exhausted.isMessageFault()).isFalse();
        assertThat(refused.isPermanent()).isTrue();
        assertThat(refused.isMessageFault()).isFalse();
        assertThat(undeliverable.isPermanent()).isTrue();
        assertThat(undeliverable.isMessageFault()).isTrue();
        assertThat(unknown.isPermanent()).isFalse();
        assertThat(unknown.isMessageFault()).isFalse();
    }

    @Test
    void GIVEN_a_missing_row_or_error_WHEN_a_failure_is_built_THEN_it_is_refused() {
        assertThatNullPointerException().isThrownBy(
                () -> FailedDelivery.builder().error(new IllegalStateException()).build()).withMessage("record");
        assertThatNullPointerException().isThrownBy(
                () -> FailedDelivery.builder().record(recordWithAttempts(0)).build()).withMessage("error");
    }

    @Test
    void GIVEN_sensitive_payload_headers_and_error_WHEN_printed_THEN_none_of_them_appears() {
        FailedDelivery failure = failure(2, OutboxDispatchException.messageFault(SECRET_ERROR));

        assertThat(failure.toString())
                .doesNotContain(SECRET_PAYLOAD, SECRET_HEADER, SECRET_ERROR)
                .contains(failure.record().toString(), "attempts=3", "permanent=true", "messageFault=true",
                        OutboxDispatchException.class.getName());
    }
}
