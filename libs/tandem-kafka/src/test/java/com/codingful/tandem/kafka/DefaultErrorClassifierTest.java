package com.codingful.tandem.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.codingful.tandem.core.exception.OutboxDispatchException;
import java.util.stream.Stream;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class DefaultErrorClassifierTest {

    private final ErrorClassifier classifier = new DefaultErrorClassifier();

    @Test
    void GIVEN_a_transient_timeout_WHEN_classified_THEN_it_is_retriable() {
        assertThat(classifier.classify(new TimeoutException("broker slow")).isRetriable()).isTrue();
    }

    @Test
    void GIVEN_an_unknown_error_WHEN_classified_THEN_it_defaults_to_retriable() {
        assertThat(classifier.classify(new RuntimeException("who knows")).isRetriable()).isTrue();
    }

    @Test
    void GIVEN_a_record_too_large_WHEN_classified_THEN_it_is_permanent() {
        assertThat(classifier.classify(new RecordTooLargeException("too big")).isRetriable()).isFalse();
    }

    @Test
    void GIVEN_a_record_too_large_WHEN_classified_THEN_the_message_is_at_fault_and_the_verdict_keeps_its_cause() {
        RecordTooLargeException cause = new RecordTooLargeException("too big");
        OutboxDispatchException result = classifier.classify(cause);

        assertThat(result.isMessageFault()).isTrue();
        assertThat(result).hasCause(cause);
        assertThat(result.getMessage()).contains("permanent").contains("RecordTooLargeException");
    }

    @ParameterizedTest
    @MethodSource("failuresOfTheBrokerOrTheConfiguration")
    void GIVEN_a_failure_of_the_broker_or_the_configuration_WHEN_classified_THEN_the_message_is_not_at_fault(
            Exception failure) {
        assertThat(classifier.classify(failure).isMessageFault()).isFalse();
    }

    static Stream<Exception> failuresOfTheBrokerOrTheConfiguration() {
        return Stream.of(new SerializationException("not serializable"), new TopicAuthorizationException("denied"),
                new SaslAuthenticationException("authentication failed"), new InvalidTopicException("bad/topic"),
                new UnsupportedVersionException("unsupported version"), new TimeoutException("broker slow"),
                new RuntimeException("who knows"));
    }

    @Test
    void GIVEN_an_authorization_error_WHEN_classified_THEN_it_is_permanent() {
        assertThat(classifier.classify(new TopicAuthorizationException("denied")).isRetriable()).isFalse();
    }

    @Test
    void GIVEN_an_authentication_failure_WHEN_classified_THEN_it_is_permanent() {
        assertThat(classifier.classify(new SaslAuthenticationException("authentication failed")).isRetriable()).isFalse();
    }

    @Test
    void GIVEN_an_unsupported_version_WHEN_classified_THEN_it_is_permanent() {
        assertThat(classifier.classify(new UnsupportedVersionException("unsupported version")).isRetriable()).isFalse();
    }

    @Test
    void GIVEN_an_invalid_topic_WHEN_classified_THEN_it_is_permanent() {
        assertThat(classifier.classify(new InvalidTopicException("bad/topic")).isRetriable()).isFalse();
    }

    @Test
    void GIVEN_a_cause_WHEN_classified_THEN_the_verdict_carries_the_cause_and_a_message() {
        TimeoutException cause = new TimeoutException("broker slow");
        OutboxDispatchException result = classifier.classify(cause);

        assertThat(result).hasCause(cause);
        assertThat(result.getMessage()).contains("retriable").contains("TimeoutException");
    }
}
