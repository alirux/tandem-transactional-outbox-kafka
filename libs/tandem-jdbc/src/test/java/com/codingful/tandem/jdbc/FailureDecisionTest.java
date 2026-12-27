package com.codingful.tandem.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import org.junit.jupiter.api.Test;

class FailureDecisionTest {

    private static final String REASON = "Too large for the topic";
    private static final DiscardAction COPY = () -> {
    };

    @Test
    void GIVEN_each_answer_WHEN_read_THEN_it_tells_its_kind_its_reason_and_its_action() {
        FailureDecision block = FailureDecision.block();
        FailureDecision discard = FailureDecision.discard(REASON);
        FailureDecision discardAfter = FailureDecision.discardAfter(REASON, COPY);

        assertThat(block.isDiscard()).isFalse();
        assertThat(block.reason()).isEmpty();
        assertThat(block.action()).isEmpty();
        assertThat(discard.isDiscard()).isTrue();
        assertThat(discard.reason()).contains(REASON);
        assertThat(discard.action()).isEmpty();
        assertThat(discardAfter.isDiscard()).isTrue();
        assertThat(discardAfter.reason()).contains(REASON);
        assertThat(discardAfter.action()).containsSame(COPY);
    }

    @Test
    void GIVEN_a_missing_or_blank_reason_or_a_missing_action_WHEN_a_discard_is_answered_THEN_it_is_refused() {
        assertThatNullPointerException().isThrownBy(() -> FailureDecision.discard(null));
        assertThatIllegalArgumentException().isThrownBy(() -> FailureDecision.discard(" "));
        assertThatNullPointerException().isThrownBy(() -> FailureDecision.discardAfter(null, COPY));
        assertThatIllegalArgumentException().isThrownBy(() -> FailureDecision.discardAfter("", COPY));
        assertThatNullPointerException().isThrownBy(() -> FailureDecision.discardAfter(REASON, null));
    }

    @Test
    void GIVEN_a_sensitive_reason_WHEN_printed_THEN_it_does_not_appear() {
        assertThat(FailureDecision.discardAfter(REASON, COPY).toString())
                .doesNotContain(REASON).contains("discard=true", "action=true");
        assertThat(FailureDecision.discard(REASON).toString())
                .doesNotContain(REASON).contains("discard=true", "action=false");
        assertThat(FailureDecision.block().toString()).contains("discard=false", "action=false");
    }
}
